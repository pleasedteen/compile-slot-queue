/**
 * 端到端集成测试（一条命令：npm test -> tsc + 本文件）。
 *
 * 自己拉起真实的队列服务子进程和多个 worker 子进程，通过 HTTP 驱动，
 * 覆盖：
 *   场景 1  额度让行：队首两次让行上限 + 许可用尽后额度留给队首；
 *           并在中途重启队列服务，校验排队顺序与 yieldCount 持久化、重启后续租；
 *   场景 2  租约超时接手：旧租约过期 -> cancel -> SIGTERM(被忽略) -> SIGKILL
 *           -> 结束确认 -> 配额回收 -> 新 worker 进程以 epoch2 重跑成功；
 *   场景 3  单独重启队列服务：有效租约的编译继续，恢复后提交同一次执行结果；
 *           已完成任务再次重启后结果仍在、不重派，新任务正常；
 *   场景 4  租约 fencing：错误令牌 403、过期租约提交结果 409；CLI 提交/查询/结果。
 *   场景 5  并发目标隔离与替换/恢复：常用队列(默认 4100)+两个演示并发各跑让行；
 *           新队列复用同一地址与状态路径(新 queueId)时 CLI/worker 报“目标不符”并
 *           拒绝提交/领取/取控制；原队列(同 queueId)恢复后同一条 epoch 租约续租交结果。
 *
 * 全程采样 /api/stats，断言 heldQuota 永远不超过 capacity。
 * 五个场景实测约 54s（要求整套 < 80s，元断言强制），全局看门狗 100s；
 * 结束打印可读汇总并以退出码表示成败。可用 ONLY_SCENARIO=1..5 单跑某个场景。
 */
import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { mkdtempSync, mkdirSync, rmSync, readFileSync, renameSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import net from 'node:net';

const ROOT = join(__dirname, '..', '..');
const SERVER_JS = join(ROOT, 'dist', 'src', 'server.js');
const WORKER_JS = join(ROOT, 'dist', 'src', 'worker.js');
const CLI_JS = join(ROOT, 'dist', 'src', 'cli.js');

// ---------------------------------------------------------------- 报告

let passed = 0;
let failed = 0;
const failureDetails: string[] = [];
const suiteStart = Date.now();

function check(name: string, cond: boolean, detail?: string): void {
  if (cond) {
    passed += 1;
    console.log(`  [PASS] ${name}`);
  } else {
    failed += 1;
    failureDetails.push(`${name}${detail ? ` -- ${detail}` : ''}`);
    console.log(`  [FAIL] ${name}${detail ? `  >>> ${detail}` : ''}`);
  }
}

function section(title: string): void {
  console.log('');
  console.log('========================================================================');
  console.log(`▶ ${title}`);
  console.log('========================================================================');
}

function step(msg: string): void {
  const t = ((Date.now() - suiteStart) / 1000).toFixed(1);
  console.log(`  · [${t}s] ${msg}`);
}

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const errText = (e: unknown) => (e instanceof Error ? e.stack ?? e.message : String(e));

// ---------------------------------------------------------------- 进程辅助

interface Proc {
  name: string;
  child: ChildProcess;
  logs: string[];
}

const ALL_PROCS: Proc[] = [];

function spawnNode(script: string, args: string[], extraEnv: Record<string, string>, name: string): Proc {
  const child = spawn(process.execPath, [script, ...args], {
    cwd: ROOT,
    env: { ...process.env, NODE_NO_WARNINGS: '1', ...extraEnv },
    stdio: ['ignore', 'pipe', 'pipe'],
    detached: true, // 独立进程组，清理时可整组结束（含 mock 编译子进程）
  });
  const proc: Proc = { name, child, logs: [] };
  const capture = (chunk: Buffer) => {
    proc.logs.push(chunk.toString('utf8'));
    const joined = proc.logs.join('');
    if (joined.length > 600_000) proc.logs[0] = joined.slice(-400_000);
  };
  child.stdout?.on('data', capture);
  child.stderr?.on('data', capture);
  child.on('exit', (code, signal) => {
    proc.logs.push(`\n[proc ${name}] exited code=${code} signal=${signal}\n`);
  });
  ALL_PROCS.push(proc);
  return proc;
}

function getLog(p: Proc): string {
  return p.logs.join('');
}

function killGroup(p: Proc, signal: NodeJS.Signals = 'SIGKILL'): void {
  if (p.child.pid === undefined || p.child.exitCode !== null) return;
  try {
    process.kill(-p.child.pid, signal);
  } catch {
    try {
      p.child.kill(signal);
    } catch {
      /* already gone */
    }
  }
}

function waitProcExit(p: Proc, timeoutMs: number): Promise<void> {
  return new Promise((resolve) => {
    if (p.child.exitCode !== null) {
      resolve();
      return;
    }
    const timer = setTimeout(() => {
      p.child.removeListener('exit', onExit);
      resolve();
    }, timeoutMs);
    const onExit = () => {
      clearTimeout(timer);
      resolve();
    };
    p.child.once('exit', onExit);
  });
}

async function stopProc(p: Proc, signal: NodeJS.Signals = 'SIGTERM'): Promise<void> {
  if (p.child.exitCode !== null) return;
  killGroup(p, signal);
  await waitProcExit(p, 4000);
  if (p.child.exitCode === null) killGroup(p, 'SIGKILL');
  await waitProcExit(p, 2000);
}

function dumpLogs(label: string, procs: Proc[]): void {
  for (const p of procs) {
    const tail = getLog(p).slice(-3500);
    console.log(`\n  ----- 日志 ${label}: ${p.name} (pid=${p.child.pid}, exit=${p.child.exitCode}) -----`);
    console.log(tail.split('\n').map((l) => `    ${l}`).join('\n'));
    console.log('  ----- 日志结束 -----');
  }
}

// ---------------------------------------------------------------- HTTP 辅助

async function api(url: string, method: string, path: string, body?: unknown): Promise<{ status: number; json: any }> {
  const res = await fetch(`${url}${path}`, {
    method,
    headers: body !== undefined ? { 'Content-Type': 'application/json' } : undefined,
    body: body !== undefined ? JSON.stringify(body) : undefined,
    signal: AbortSignal.timeout(8000),
  });
  let json: any = null;
  try {
    json = await res.json();
  } catch {
    /* 204 */
  }
  return { status: res.status, json };
}

async function waitFor<T>(
  label: string,
  fn: () => Promise<T | false | null | undefined>,
  opts: { timeout?: number; interval?: number } = {},
): Promise<T> {
  const timeout = opts.timeout ?? 10_000;
  const interval = opts.interval ?? 100;
  const deadline = Date.now() + timeout;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      const v = await fn();
      if (v !== false && v !== null && v !== undefined) return v as T;
    } catch (e) {
      lastErr = e;
    }
    await sleep(interval);
  }
  throw new Error(`等待超时: ${label}${lastErr ? ` (${errText(lastErr).split('\n')[0]})` : ''}`);
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      if (addr && typeof addr === 'object') {
        const port = addr.port;
        srv.close(() => resolve(port));
      } else {
        reject(new Error('无法分配端口'));
      }
    });
    srv.on('error', reject);
  });
}

/** 优先占用/探测常用默认端口（演示场景要证明“常用队列占着默认端口”）；被占则回退空闲端口 */
async function preferredPortOrFree(preferred: number): Promise<number> {
  const ok = await new Promise<boolean>((resolve) => {
    const srv = net.createServer();
    srv.once('error', () => resolve(false));
    srv.listen(preferred, '127.0.0.1', () => srv.close(() => resolve(true)));
  });
  return ok ? preferred : await freePort();
}

interface CliResult {
  status: number | null;
  stdout: string;
  stderr: string;
}

/** 以子进程方式运行 CLI（与 npm run demo / README 用法一致），可注入 QUEUE_URL/QUEUE_QUEUE_ID */
function runCliSync(args: string[], envExtra: Record<string, string>): CliResult {
  const r = spawnSync(process.execPath, [CLI_JS, ...args], {
    cwd: ROOT,
    env: { ...process.env, NODE_NO_WARNINGS: '1', ...envExtra },
    encoding: 'utf8',
    timeout: 15_000,
  });
  return { status: r.status, stdout: r.stdout ?? '', stderr: r.stderr ?? '' };
}

/** 在进程日志中等待关键串出现（用于 worker 报“目标不符/恢复匹配”） */
async function waitLogContains(p: Proc, needle: string, timeoutMs = 7000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (getLog(p).includes(needle)) return true;
    if (p.child.exitCode !== null) return getLog(p).includes(needle);
    await sleep(120);
  }
  return getLog(p).includes(needle);
}

/** 删除某状态文件旁的原子写临时文件（替换队列前清理残留） */
function removeStateTempFiles(dataFile: string): void {
  const dir = dataFile.slice(0, dataFile.lastIndexOf('/')) || '.';
  const base = dataFile.slice(dataFile.lastIndexOf('/') + 1);
  try {
    for (const f of readdirSync(dir)) {
      if (f.startsWith(`${base}.tmp.`)) rmSync(join(dir, f), { force: true });
    }
  } catch {
    /* ignore */
  }
}

// ---------------------------------------------------------------- 环境封装

interface ServerOpts {
  port: number;
  dataFile: string;
  capacity: number;
  ttl: number;
  heartbeat: number;
  reaper: number;
  killGrace?: number;
}

class ServerEnv {
  url: string;
  proc: Proc | null = null;
  /** 最近一次 /health 响应（含 queueId） */
  healthJson: any = null;
  private readonly args: string[];

  constructor(private readonly opts: ServerOpts) {
    this.url = `http://127.0.0.1:${opts.port}`;
    this.args = [
      '--port', String(opts.port),
      '--data-file', opts.dataFile,
      '--capacity', String(opts.capacity),
      '--lease-ttl-ms', String(opts.ttl),
      '--heartbeat-ms', String(opts.heartbeat),
      '--reaper-interval-ms', String(opts.reaper),
      '--kill-grace-ms', String(opts.killGrace ?? 800),
    ];
  }

  get queueId(): string | null {
    return typeof this.healthJson?.queueId === 'string' ? this.healthJson.queueId : null;
  }

  async start(): Promise<void> {
    this.proc = spawnNode(SERVER_JS, this.args, {}, `server:${this.opts.port}:${this.opts.dataFile.split('/').slice(-2).join('/')}`);
    try {
      await waitFor(
        `server health :${this.opts.port}`,
        async () => {
          if (this.proc && this.proc.child.exitCode !== null) {
            throw new Error(`服务进程已退出 code=${this.proc.child.exitCode}\n${getLog(this.proc).slice(-2000)}`);
          }
          const r = await api(this.url, 'GET', '/health');
          if (r.status === 200) {
            this.healthJson = r.json;
            return true;
          }
          return false;
        },
        { timeout: 8000, interval: 80 },
      );
    } catch (e) {
      if (this.proc) dumpLogs('启动失败', [this.proc]);
      throw e;
    }
  }

  async restart(): Promise<void> {
    if (!this.proc) throw new Error('server 未启动');
    await stopProc(this.proc);
    this.proc = null;
    await sleep(150);
    await this.start();
  }

  async stop(): Promise<void> {
    if (this.proc) {
      await stopProc(this.proc);
      this.proc = null;
    }
  }
}

async function startWorker(env: ServerEnv, id: string, extraArgs: string[] = []): Promise<Proc> {
  const p = spawnNode(
    WORKER_JS,
    ['--server', env.url, '--id', id, '--poll-ms', '100', ...extraArgs],
    {},
    `worker:${id}`,
  );
  await waitFor(
    `worker 注册 ${id}`,
    async () => {
      const r = await api(env.url, 'GET', '/api/stats');
      return (r.json?.workers ?? []).some((w: any) => w.id === id) ? true : false;
    },
    { timeout: 6000, interval: 100 },
  );
  return p;
}

async function submitTask(url: string, input: unknown, quota: number): Promise<any> {
  const r = await api(url, 'POST', '/api/tasks', { input, quota });
  if (r.status !== 201) throw new Error(`提交任务失败 ${r.status}: ${JSON.stringify(r.json)}`);
  return r.json.task;
}

async function getTask(url: string, id: string): Promise<any> {
  const r = await api(url, 'GET', `/api/tasks/${encodeURIComponent(id)}`);
  if (r.status !== 200) throw new Error(`查询任务失败 ${id}: ${r.status}`);
  return r.json.task;
}

async function waitTaskStatus(url: string, id: string, status: string, timeout = 12_000): Promise<any> {
  return waitFor(
    `任务 ${id} 到达 ${status}`,
    async () => {
      const t = await getTask(url, id);
      return t.status === status ? t : false;
    },
    { timeout, interval: 100 },
  );
}

interface Sample {
  held: number;
  active: number;
  draining: number;
}

function startSampler(url: string): { samples: Sample[]; stop: () => void } {
  const samples: Sample[] = [];
  const timer = setInterval(() => {
    api(url, 'GET', '/api/stats')
      .then((r) => {
        samples.push({ held: r.json.heldQuota, active: r.json.activeQuota, draining: r.json.drainingQuota });
      })
      .catch(() => undefined);
  }, 100);
  timer.unref();
  return {
    samples,
    stop: () => clearInterval(timer),
  };
}

// ---------------------------------------------------------------- 场景 1

async function scenarioYieldAndRestart(root: string): Promise<void> {
  section('场景 1/4  额度让行：队首最多两次让行；用尽后额度留给队首；重启后顺序/次数续算');
  const dir = join(root, 's1-yield');
  mkdirSync(dir, { recursive: true });
  const port = await freePort();
  const env = new ServerEnv({ port, dataFile: join(dir, 'state.json'), capacity: 4, ttl: 6000, heartbeat: 1500, reaper: 200 });
  const sampler = startSampler(env.url);
  const workers: Proc[] = [];
  let envProc: Proc | null = null;
  try {
    await env.start();
    envProc = env.proc;
    sampler; // sampler 已开始（构造即启动）
    for (const id of ['s1-w1', 's1-w2', 's1-w3', 's1-w4']) workers.push(await startWorker(env, id));
    let st = (await api(env.url, 'GET', '/api/stats')).json;
    check('4 个独立工作进程已注册到同一队列', st.workers.length === 4, `workers=${st.workers.map((w: any) => w.id).join(',')}`);

    const A = await submitTask(env.url, { name: 'A-long', durationMs: 9000 }, 2);
    await waitTaskStatus(env.url, A.id, 'running');
    step(`A=${A.id} quota=2 已派发（长编译 9s），占住 2/4 额度`);

    const H = await submitTask(env.url, { name: 'H-head', durationMs: 1500 }, 3);
    await sleep(350);
    let h = await getTask(env.url, H.id);
    check('队首 H 需 3 > 剩余 2，且后面暂无任务：保持排队、yieldCount=0', h.status === 'queued' && h.yieldCount === 0, `status=${h.status} yield=${h.yieldCount}`);

    const L = await submitTask(env.url, { name: 'L-small', durationMs: 2200 }, 1);
    await waitTaskStatus(env.url, L.id, 'running');
    h = await getTask(env.url, H.id);
    check('第一次让行：后续 L(quota1) 先跑，H.yieldCount=1 且 H 仍排队', h.yieldCount === 1 && h.status === 'queued', `yield=${h.yieldCount} status=${h.status}`);

    const M = await submitTask(env.url, { name: 'M-small', durationMs: 2200 }, 1);
    await waitTaskStatus(env.url, M.id, 'running');
    h = await getTask(env.url, H.id);
    check('第二次让行：后续 M(quota1) 先跑，H.yieldCount=2（达到上限）', h.yieldCount === 2 && h.status === 'queued', `yield=${h.yieldCount}`);

    st = (await api(env.url, 'GET', '/api/stats')).json;
    check('A(2)+L(1)+M(1) 实际占用恰好 4/4，未超总额度', st.heldQuota === 4, `held=${st.heldQuota}`);

    step('重启队列服务：SIGTERM -> 同一数据文件重新拉起（worker 进程不动）');
    const t0 = Date.now();
    await env.restart();
    envProc = env.proc;
    step(`队列服务恢复，停机+重启耗时 ${Date.now() - t0}ms`);

    h = await getTask(env.url, H.id);
    check('重启后 H 仍是队首且 yieldCount=2 从文件恢复', h.status === 'queued' && h.yieldCount === 2, `status=${h.status} yield=${h.yieldCount}`);
    const list = (await api(env.url, 'GET', '/api/tasks')).json.tasks as any[];
    check(
      '重启后排队/提交顺序保持 A,H,L,M',
      JSON.stringify(list.map((t) => t.id)) === JSON.stringify([A.id, H.id, L.id, M.id]),
      list.map((t) => t.id).join(','),
    );

    const rcBefore = (await getTask(env.url, A.id)).leases[0].renewCount as number;
    await waitFor(
      '重启后 worker 对旧租约续租成功',
      async () => {
        const a = await getTask(env.url, A.id);
        const l = a.leases[0];
        return l.status === 'active' && l.renewCount > rcBefore ? true : false;
      },
      { timeout: 6000, interval: 150 },
    );
    const aAfter = await getTask(env.url, A.id);
    check('A 的租约重启后仍为 active 且到期时间被续租延长', aAfter.leases[0].status === 'active' && aAfter.leases[0].expiresAt > Date.now() + 3000);

    const N = await submitTask(env.url, { name: 'N-late', durationMs: 800 }, 2);
    await sleep(1600);
    const n = await getTask(env.url, N.id);
    h = await getTask(env.url, H.id);
    check('让行许可用尽：N(quota2) 此刻恰好放得进剩余 2 额度，也不得绕过 H', n.status === 'queued', `N status=${n.status}`);
    check('H 继续等待且 yieldCount 仍为 2（不会发出第三次许可）', h.status === 'queued' && h.yieldCount === 2);

    const aDone = await waitTaskStatus(env.url, A.id, 'succeeded', 12_000);
    step(`A 完成于 t+${((aDone.finishedAt ?? Date.now()) - A.createdAt).toFixed?.(0) ?? '?'}ms，释放 2 额度`);

    await waitTaskStatus(env.url, H.id, 'running', 5000);
    const hRun = await getTask(env.url, H.id);
    check('A 释放后队首 H(quota3) 被优先派发（而不是已在等待的 N）', hRun.status === 'running' && hRun.leases.length === 1);

    await sleep(700);
    const nWhileH = await getTask(env.url, N.id);
    check('H 占用 3 后剩余仅 1，N(quota2) 仍排队等待，严格队首优先', nWhileH.status === 'queued', `N status=${nWhileH.status}`);

    const hDone = await waitTaskStatus(env.url, H.id, 'succeeded', 8000);
    const nDone = await waitTaskStatus(env.url, N.id, 'succeeded', 8000);
    const lDone = await waitTaskStatus(env.url, L.id, 'succeeded', 8000);
    const mDone = await waitTaskStatus(env.url, M.id, 'succeeded', 8000);
    check('场景 1 全部 5 个任务最终成功', [aDone, hDone, nDone, lDone, mDone].every((t) => t.status === 'succeeded'));

    const hLease = hDone.leases[0];
    const nLease = nDone.leases[0];
    check(
      '派发顺序证据：N 提交早于 H 派发，但 N 的租约创建晚于 H 租约结束',
      nLease.createdAt >= (hLease.endedAt ?? hLease.createdAt) - 50 && N.createdAt < hLease.createdAt,
      `N.created=${N.createdAt} H.lease.created=${hLease.createdAt} H.lease.ended=${hLease.endedAt} N.lease.created=${nLease.createdAt}`,
    );
    check('H 全程只执行一次且结果来自 epoch1', hDone.leases.length === 1 && hDone.result?.attempt === 1);

    const maxHeld = Math.max(...sampler.samples.map((s) => s.held), 0);
    check(`配额采样不变量：${sampler.samples.length} 次采样 heldQuota 最大值 ${maxHeld} <= 4`, maxHeld <= 4, `max=${maxHeld}`);
    check('采样曾观测到 4/4 占满', sampler.samples.some((s) => s.held === 4));
  } catch (e) {
    check('场景 1 执行无异常', false, errText(e).split('\n').slice(0, 4).join(' | '));
    dumpLogs('场景1', [env.proc, ...workers].filter(Boolean) as Proc[]);
  } finally {
    sampler.stop();
    for (const w of workers) await stopProc(w);
    await env.stop();
  }
}

// ---------------------------------------------------------------- 场景 2

async function scenarioTakeover(root: string): Promise<void> {
  section('场景 2/4  租约超时接手：卡死旧编译被 SIGTERM→SIGKILL 结束并确认，新进程 epoch2 重跑');
  const dir = join(root, 's2-takeover');
  mkdirSync(dir, { recursive: true });
  const port = await freePort();
  const env = new ServerEnv({ port, dataFile: join(dir, 'state.json'), capacity: 2, ttl: 2500, heartbeat: 800, reaper: 150, killGrace: 500 });
  const sampler = startSampler(env.url);
  let w1: Proc | null = null;
  let w2: Proc | null = null;
  try {
    await env.start();
    w1 = await startWorker(env, 's2-old', ['--kill-grace-ms', '500']);

    const task = await submitTask(
      env.url,
      {
        name: 'stuck-compile',
        // 第一次执行：卡死且忽略 SIGTERM；第二次（接手）：正常快速编译
        attempts: {
          '1': { mode: 'hang', durationMs: 30_000, ignoreTerm: true },
          '2': { mode: 'ok', durationMs: 700 },
        },
        // 测试钩子：旧 worker 领取后暂停续租，模拟无法续租导致租约超时
        stallHeartbeatMs: 9000,
        // 测试钩子：确认旧执行结束后旧 worker 自行退出，保证由全新进程接手
        workerExitAfterEnded: true,
      },
      2,
    );
    await waitTaskStatus(env.url, task.id, 'running', 4000);
    let t = await getTask(env.url, task.id);
    const l1 = t.leases[0];
    check('任务先由 s2-old 领取，租约 epoch=1、quota=2（占满总额度）', l1.epoch === 1 && l1.workerId === 's2-old', `lease=${JSON.stringify({ epoch: l1.epoch, worker: l1.workerId, status: l1.status })}`);

    const expiredLease = await waitFor(
      'epoch1 租约超时被 reaper 标记 expired',
      async () => {
        const tt = await getTask(env.url, task.id);
        const l = tt.leases.find((x: any) => x.id === l1.id);
        return l?.status === 'expired' ? l : false;
      },
      { timeout: 6000, interval: 80 },
    );
    check('租约确实在 TTL(2500ms) 后过期', !!expiredLease.expiredAt);

    let st = (await api(env.url, 'GET', '/api/stats')).json;
    check('过期后配额不立即复用：drainingQuota=2、heldQuota=2', st.drainingQuota === 2 && st.heldQuota === 2, `draining=${st.drainingQuota} held=${st.heldQuota}`);

    const endedState = await waitFor(
      '旧执行结束确认送达：lease1=ended 且任务重新排队',
      async () => {
        const tt = await getTask(env.url, task.id);
        const l = tt.leases.find((x: any) => x.id === l1.id);
        return l?.status === 'ended' && tt.status === 'queued' ? { l, tt } : false;
      },
      { timeout: 8000, interval: 80 },
    );
    check('旧租约结束信号记录为 SIGKILL（SIGTERM 被忽略后的升级）', endedState.l.endSignal === 'SIGKILL', `signal=${endedState.l.endSignal} reason=${endedState.l.endReason}`);
    check('结束确认后任务以原 seq 重新入队，yieldCount 仍为 0', endedState.tt.yieldCount === 0);

    const w1log = getLog(w1);
    check('旧 worker 日志含 mock “SIGTERM ignored” 与升级 SIGKILL 记录', w1log.includes('SIGTERM ignored') && w1log.includes('发 SIGKILL'), '未在日志中找到杀进程证据');

    await waitProcExit(w1, 5000);
    check('旧工作进程按钩子退出（模拟旧执行方下线）', w1.child.exitCode !== null, `exitCode=${w1.child.exitCode}`);

    step('启动新的独立工作进程 s2-takeover 接手');
    w2 = await startWorker(env, 's2-takeover');

    const finalTask = await waitTaskStatus(env.url, task.id, 'succeeded', 12_000);
    const leases = finalTask.leases;
    check('接手重跑成功：共 2 个租约纪元', leases.length === 2, `leases=${leases.length}`);
    check('epoch2 由另一个进程 s2-takeover 执行且租约 completed', leases[1]?.epoch === 2 && leases[1]?.workerId === 's2-takeover' && leases[1]?.status === 'completed', JSON.stringify(leases.map((l: any) => ({ e: l.epoch, w: l.workerId, s: l.status }))));
    check('最终结果来自第 2 次执行，输出为正常编译结果', finalTask.result?.attempt === 2 && /compiled stuck-compile/.test(String(finalTask.result?.output ?? '')), `result=${JSON.stringify(finalTask.result).slice(0, 200)}`);

    st = (await api(env.url, 'GET', '/api/stats')).json;
    check('重跑完成后配额全部回收 heldQuota=0', st.heldQuota === 0, `held=${st.heldQuota}`);

    const maxHeld = Math.max(...sampler.samples.map((s) => s.held), 0);
    check(`配额不变量：全程 heldQuota 最大值 ${maxHeld} <= 2（旧/新执行从未双重占额）`, maxHeld <= 2, `max=${maxHeld}`);
    check('采样观测到 draining（等待结束确认）阶段', sampler.samples.some((s) => s.draining >= 2));
    check('采样观测到接手后 active=2 的新执行阶段', sampler.samples.some((s) => s.active >= 2));
  } catch (e) {
    check('场景 2 执行无异常', false, errText(e).split('\n').slice(0, 4).join(' | '));
    dumpLogs('场景2', [env.proc, w1, w2].filter(Boolean) as Proc[]);
  } finally {
    sampler.stop();
    if (w2) await stopProc(w2);
    if (w1) await stopProc(w1);
    await env.stop();
  }
}

// ---------------------------------------------------------------- 场景 3

async function scenarioRestartActiveLease(root: string): Promise<void> {
  section('场景 3/4  只重启队列服务：有效租约的编译继续跑、恢复后可交结果；完成结果持久且不重派');
  const dir = join(root, 's3-restart');
  mkdirSync(dir, { recursive: true });
  const port = await freePort();
  const env = new ServerEnv({ port, dataFile: join(dir, 'state.json'), capacity: 3, ttl: 8000, heartbeat: 1000, reaper: 200 });
  const sampler = startSampler(env.url);
  const workers: Proc[] = [];
  try {
    await env.start();
    workers.push(await startWorker(env, 's3-w1'));
    workers.push(await startWorker(env, 's3-w2'));

    const T = await submitTask(env.url, { name: 'restart-compile', durationMs: 6000, memoryMb: 768 }, 2);
    await waitTaskStatus(env.url, T.id, 'running', 4000);
    let t = await getTask(env.url, T.id);
    check('长编译已开始，租约 epoch1 active', t.leases[0].status === 'active' && t.leases[0].epoch === 1);

    await waitFor(
      '任务执行期间至少完成一次续租',
      async () => {
        const tt = await getTask(env.url, T.id);
        return (tt.leases[0].renewCount ?? 0) >= 1 ? true : false;
      },
      { timeout: 5000, interval: 100 },
    );

    step('队列服务重启（worker 与 6s 编译子进程保持运行，续租请求短暂失败会重试）');
    const t0 = Date.now();
    await env.restart();
    const downMs = Date.now() - t0;
    step(`服务恢复耗时 ${downMs}ms，租约 TTL=8000ms`);
    check('重启停机时间远小于租约 TTL，租约始终有效', downMs < 6000, `down=${downMs}ms`);

    const rcAfter = (await getTask(env.url, T.id)).leases[0].renewCount as number;
    await waitFor(
      '服务恢复后 worker 续上同一租约（renewCount 增长）',
      async () => {
        const tt = await getTask(env.url, T.id);
        const l = tt.leases[0];
        return l.status === 'active' && l.renewCount > rcAfter ? true : false;
      },
      { timeout: 6000, interval: 150 },
    );
    check('重启后仍是同一条 epoch1 租约（没有触发超时接手）', (await getTask(env.url, T.id)).leases.length === 1);

    const done = await waitTaskStatus(env.url, T.id, 'succeeded', 15_000);
    check('编译在服务重启期间继续，恢复后结果被同一租约接受并成功', done.status === 'succeeded' && done.result?.attempt === 1 && /restart-compile/.test(String(done.result?.output ?? '')), `result=${JSON.stringify(done.result).slice(0, 180)}`);
    check('成功任务只产生过 1 条租约、未被重跑', done.leases.length === 1 && done.leases[0].status === 'completed');

    step('任务已完成后再次重启队列服务，验证结果持久化与不重派');
    await env.restart();
    const after = await getTask(env.url, T.id);
    check('第二次重启后仍可查到成功结果', after.status === 'succeeded' && /restart-compile/.test(String(after.result?.output ?? '')), `status=${after.status}`);
    check('第二次重启后租约仍只有 1 条（不会再次派发）', after.leases.length === 1, `leases=${after.leases.length}`);
    await sleep(1500);
    const afterWait = await getTask(env.url, T.id);
    check('继续轮询 1.5s 后仍无新租约/未重复派发', afterWait.leases.length === 1 && afterWait.status === 'succeeded');

    const U = await submitTask(env.url, { name: 'after-restart-task', durationMs: 400 }, 1);
    const uDone = await waitTaskStatus(env.url, U.id, 'succeeded', 8000);
    check('重启恢复后新提交的任务可正常调度并完成', uDone.status === 'succeeded' && uDone.result?.attempt === 1);

    const maxHeld = Math.max(...sampler.samples.map((s) => s.held), 0);
    check(`配额不变量：全程 heldQuota 最大值 ${maxHeld} <= 3`, maxHeld <= 3, `max=${maxHeld}`);
  } catch (e) {
    check('场景 3 执行无异常', false, errText(e).split('\n').slice(0, 4).join(' | '));
    dumpLogs('场景3', [env.proc, ...workers].filter(Boolean) as Proc[]);
  } finally {
    sampler.stop();
    for (const w of workers) await stopProc(w);
    await env.stop();
  }
}

// ---------------------------------------------------------------- 场景 4

async function scenarioFencingAndCli(root: string): Promise<void> {
  section('场景 4/4  租约令牌 fencing（错令牌 403 / 过期提交 409）+ CLI 全链路');
  const dir = join(root, 's4-fence-cli');
  mkdirSync(dir, { recursive: true });
  const port = await freePort();
  const env = new ServerEnv({ port, dataFile: join(dir, 'state.json'), capacity: 2, ttl: 1200, heartbeat: 400, reaper: 100, killGrace: 300 });
  let worker: Proc | null = null;
  try {
    await env.start();

    const F = await submitTask(env.url, { name: 'fence-task', durationMs: 100 }, 1);
    // 测试 harness 自己扮演一个领活者，拿到租约 token（真实 worker 稍后启动）
    const claim = await api(env.url, 'POST', '/api/claim', { workerId: 'harness-fencer', concurrency: 1 });
    check('harness 成功领取 F 并获得当次租约 token', claim.status === 200 && !!claim.json.lease?.token && claim.json.task.id === F.id, `status=${claim.status}`);
    const leaseId = claim.json.lease.id as string;
    const token = claim.json.lease.token as string;

    const badToken = await api(env.url, 'POST', `/api/leases/${leaseId}/complete`, {
      workerId: 'harness-fencer',
      token: 'wrong-token',
      ok: true,
      result: { output: 'forged' },
    });
    check('错误令牌提交结果被拒绝 403 INVALID_LEASE_TOKEN', badToken.status === 403 && badToken.json?.error?.code === 'INVALID_LEASE_TOKEN', `status=${badToken.status} code=${badToken.json?.error?.code}`);

    const wrongWorker = await api(env.url, 'POST', `/api/leases/${leaseId}/renew`, { workerId: 'other-worker', token });
    check('非租约所属 worker 续租被拒绝 403 WORKER_MISMATCH', wrongWorker.status === 403 && wrongWorker.json?.error?.code === 'WORKER_MISMATCH');

    await waitFor(
      'fence 租约超时过期',
      async () => {
        const t = await getTask(env.url, F.id);
        const l = t.leases.find((x: any) => x.id === leaseId);
        return l?.status === 'expired' ? true : false;
      },
      { timeout: 4000, interval: 60 },
    );

    const staleComplete = await api(env.url, 'POST', `/api/leases/${leaseId}/complete`, {
      workerId: 'harness-fencer',
      token,
      ok: true,
      result: { output: 'stale result must not be accepted' },
    });
    check('租约过期后用原 token 提交结果被拒绝 409（只接受仍有效的当次租约）', staleComplete.status === 409 && ['LEASE_EXPIRED', 'LEASE_NOT_ACTIVE'].includes(staleComplete.json?.error?.code), `status=${staleComplete.status} code=${staleComplete.json?.error?.code}`);

    const ended = await api(env.url, 'POST', `/api/leases/${leaseId}/ended`, {
      workerId: 'harness-fencer',
      token,
      reason: 'harness-simulated-exit',
      signal: 'SIGKILL',
      exitCode: null,
    });
    check('旧租约结束确认被接受且任务重新排队', ended.status === 200 && ended.json?.requeued === true, `status=${ended.status} requeued=${ended.json?.requeued}`);

    step('启动真实 worker 接手 F（epoch2）');
    worker = await startWorker(env, 's4-worker');
    const fDone = await waitTaskStatus(env.url, F.id, 'succeeded', 8000);
    check('F 经结束确认后由真实 worker 以 epoch2 成功完成', fDone.status === 'succeeded' && fDone.leases.length === 2 && fDone.result?.attempt === 2, `leases=${fDone.leases.length} attempt=${fDone.result?.attempt}`);

    // ---- CLI 全链路（子进程方式，和 README 中的用法一致）----
    const cliEnv = { ...process.env, QUEUE_URL: env.url, NODE_NO_WARNINGS: '1' };
    const submitCli = spawnSync(process.execPath, [CLI_JS, 'submit', '--quota', '1', '--input', JSON.stringify({ name: 'cli-smoke', durationMs: 300 }), '--json'], {
      cwd: ROOT,
      env: cliEnv,
      encoding: 'utf8',
      timeout: 10_000,
    });
    check('CLI submit 退出码 0 并输出任务 JSON', submitCli.status === 0, submitCli.stderr?.slice(-300) ?? `exit=${submitCli.status}`);
    let cliTaskId = '';
    try {
      cliTaskId = (JSON.parse(submitCli.stdout) as any).id;
    } catch {
      /* 下面断言会失败 */
    }
    check('CLI 提交返回的任务 id 形如 T<n>', /^T\d+$/.test(cliTaskId), `stdout=${submitCli.stdout.slice(0, 200)}`);

    const cliDone = await waitTaskStatus(env.url, cliTaskId, 'succeeded', 8000);
    check('CLI 提交的任务被 worker 执行成功', cliDone.status === 'succeeded' && cliDone.result?.output?.includes('cli-smoke'), JSON.stringify(cliDone.result).slice(0, 160));

    const resultCli = spawnSync(process.execPath, [CLI_JS, 'result', cliTaskId], { cwd: ROOT, env: cliEnv, encoding: 'utf8', timeout: 10_000 });
    check('CLI result 打印最终结果且包含编译输出', resultCli.status === 0 && resultCli.stdout.includes('cli-smoke') && resultCli.stdout.includes('compiled'), resultCli.stdout.slice(0, 200) + resultCli.stderr.slice(-200));

    const statusCli = spawnSync(process.execPath, [CLI_JS, 'status', F.id], { cwd: ROOT, env: cliEnv, encoding: 'utf8', timeout: 10_000 });
    check('CLI status 可读出示意状态/让行/租约历史', statusCli.status === 0 && statusCli.stdout.includes(F.id) && statusCli.stdout.includes('已成功') && statusCli.stdout.includes('#1:ended'), statusCli.stdout.slice(0, 300));

    const listCli = spawnSync(process.execPath, [CLI_JS, 'list'], { cwd: ROOT, env: cliEnv, encoding: 'utf8', timeout: 10_000 });
    check('CLI list 包含 F 与 CLI 任务', listCli.status === 0 && listCli.stdout.includes(F.id) && listCli.stdout.includes(cliTaskId), listCli.stdout.slice(0, 300));

    const statsCli = spawnSync(process.execPath, [CLI_JS, 'stats'], { cwd: ROOT, env: cliEnv, encoding: 'utf8', timeout: 10_000 });
    check('CLI stats 输出额度占用与 worker', statsCli.status === 0 && statsCli.stdout.includes('总额度=2') && statsCli.stdout.includes('s4-worker'), statsCli.stdout.slice(0, 300));
  } catch (e) {
    check('场景 4 执行无异常', false, errText(e).split('\n').slice(0, 4).join(' | '));
    dumpLogs('场景4', [env.proc, worker].filter(Boolean) as Proc[]);
    console.log('CLI 提交 stderr 摘要见上；如需复现，数据目录保留在临时目录中（失败时不清理）');
  } finally {
    if (worker) await stopProc(worker);
    await env.stop();
  }
}

// ---------------------------------------------------------------- 场景 5

interface YieldDemoIds {
  A: string;
  H: string;
  L: string;
  M: string;
  N: string;
}

/**
 * 在指定队列上跑一遍压缩版“队首优先 + 两次让行”场景并逐项断言。
 * 两个演示（D1/D2）并发调用本函数，各自使用独立 env/状态/worker。
 */
async function runYieldDemo(label: string, env: ServerEnv, suffix: string): Promise<YieldDemoIds> {
  const ck = (name: string, cond: boolean, detail?: string) =>
    check(`并发演示${label}｜${name}`, cond, detail);

  const A = await submitTask(env.url, { name: `${suffix}-A-long`, durationMs: 5000 }, 2);
  await waitTaskStatus(env.url, A.id, 'running', 6000);

  const H = await submitTask(env.url, { name: `${suffix}-H-head`, durationMs: 900 }, 3);
  await sleep(250);
  let h = await getTask(env.url, H.id);
  ck('队首 H 需 3>剩余2 且暂无后续：排队、yieldCount=0', h.status === 'queued' && h.yieldCount === 0, `status=${h.status} yield=${h.yieldCount}`);

  const L = await submitTask(env.url, { name: `${suffix}-L-small`, durationMs: 1100 }, 1);
  await waitTaskStatus(env.url, L.id, 'running', 6000);
  h = await getTask(env.url, H.id);
  ck('第 1 张让行许可：L(quota1) 先跑，H.yieldCount=1 仍排队', h.yieldCount === 1 && h.status === 'queued', `yield=${h.yieldCount} status=${h.status}`);

  const M = await submitTask(env.url, { name: `${suffix}-M-small`, durationMs: 1100 }, 1);
  await waitTaskStatus(env.url, M.id, 'running', 6000);
  h = await getTask(env.url, H.id);
  ck('第 2 张让行许可（上限）：M 先跑，H.yieldCount=2', h.yieldCount === 2 && h.status === 'queued', `yield=${h.yieldCount}`);

  const st = (await api(env.url, 'GET', '/api/stats')).json;
  ck('A(2)+L(1)+M(1) 恰好占用 4/4', st.heldQuota === 4, `held=${st.heldQuota}`);

  const N = await submitTask(env.url, { name: `${suffix}-N-late`, durationMs: 400 }, 2);
  await sleep(1000);
  const n = await getTask(env.url, N.id);
  h = await getTask(env.url, H.id);
  ck('让行许可用尽：N 即便放得进剩余额度也不得绕过 H', n.status === 'queued', `N status=${n.status}`);
  ck('H 不会发出第三次许可，yieldCount 仍为 2', h.status === 'queued' && h.yieldCount === 2);

  const [aD, hD, lD, mD, nD] = await Promise.all([
    waitTaskStatus(env.url, A.id, 'succeeded', 16_000),
    waitTaskStatus(env.url, H.id, 'succeeded', 12_000),
    waitTaskStatus(env.url, L.id, 'succeeded', 12_000),
    waitTaskStatus(env.url, M.id, 'succeeded', 12_000),
    waitTaskStatus(env.url, N.id, 'succeeded', 12_000),
  ]);
  ck('让行场景 5 个任务全部成功（兑现顺序 A→L/M 让行→H→N）', [aD, hD, lD, mD, nD].every((t) => t.status === 'succeeded'),
    [aD, hD, lD, mD, nD].map((t) => `${t.id}:${t.status}`).join(','));
  ck('队首 H 只执行一次、结果来自 epoch1', hD.leases.length === 1 && hD.result?.attempt === 1, `leases=${hD.leases.length} attempt=${hD.result?.attempt}`);

  return { A: A.id, H: H.id, L: L.id, M: M.id, N: N.id };
}

async function scenarioConcurrentTargetsAndReplacement(root: string): Promise<void> {
  section('场景 5/5  常用队列(默认端口)+两个演示并发：独立端口/状态/身份；新队列复用地址与状态路径→目标不符拒绝；原队列恢复沿用原租约');
  const dir = join(root, 's5-concurrent');
  const commonDir = join(dir, 'common');
  const d1Dir = join(dir, 'demo1');
  const d2Dir = join(dir, 'demo2');
  mkdirSync(commonDir, { recursive: true });
  mkdirSync(d1Dir, { recursive: true });
  mkdirSync(d2Dir, { recursive: true });
  const commonFile = join(commonDir, 'queue-state.json');
  const d1File = join(d1Dir, 'state.json');
  const d2File = join(d2Dir, 'state.json');

  const commonPort = await preferredPortOrFree(4100);
  const p1 = await freePort();
  const p2 = await freePort();

  // 常用队列：模拟用户长期占着默认端口 4100 的常用队列（状态在临时目录，不碰仓库 data/）
  const commonEnv = new ServerEnv({ port: commonPort, dataFile: commonFile, capacity: 4, ttl: 12_000, heartbeat: 2000, reaper: 200 });
  // 演示 D1：本场景同时承担“替换→恢复”主角；TTL 给足替换窗口，保证原租约不过期
  const d1 = new ServerEnv({ port: p1, dataFile: d1File, capacity: 4, ttl: 30_000, heartbeat: 1000, reaper: 150 });
  // 演示 D2：全程不被替换，用于证明并发/清理互不影响
  const d2 = new ServerEnv({ port: p2, dataFile: d2File, capacity: 4, ttl: 12_000, heartbeat: 1000, reaper: 150 });

  let commonWorker: Proc | null = null;
  let d1Workers: Proc[] = [];
  let d2Workers: Proc[] = [];
  let q2: ServerEnv | null = null;

  try {
    // ---- 1) 三个队列并发启动 ----
    await Promise.all([commonEnv.start(), d1.start(), d2.start()]);
    check('常用队列绑定默认端口 4100（环境被占时回退空闲端口并仍验证并发）', commonPort === 4100, `commonPort=${commonPort}`);
    check('三个队列同时运行且 URL 互不相同', new Set([commonEnv.url, d1.url, d2.url]).size === 3,
      `${commonEnv.url} / ${d1.url} / ${d2.url}`);
    const qc = commonEnv.queueId as string;
    const q1 = d1.queueId as string;
    const q2id = d2.queueId as string;
    check('三个队列的 /health 都返回稳定 queueId 且两两不同',
      !!qc && !!q1 && !!q2id && new Set([qc, q1, q2id]).size === 3, `${qc ?? '-'} | ${q1 ?? '-'} | ${q2id ?? '-'}`);
    const healthRes = await fetch(`${d1.url}/health`);
    check('每个响应都带 X-Queue-Id 身份头（D1）', healthRes.headers.get('x-queue-id') === q1);
    const healthBody = (await healthRes.json()) as any;
    check('/health 同时返回 targetId 别名且与 queueId 同值、响应带 X-Target-Id 头',
      healthBody.targetId === q1 && healthRes.headers.get('x-target-id') === q1);
    const aliasOk = await fetch(`${d1.url}/api/stats`, { headers: { 'X-Target-Id': q1 } });
    check('X-Target-Id 别名绑定与 queueId 等价：正确身份请求放行（200）', aliasOk.status === 200, `status=${aliasOk.status}`);
    const aliasBad = await fetch(`${d1.url}/api/stats`, { headers: { 'X-Target-Id': 'q_foreign-alias' } });
    const aliasBadJson = (await aliasBad.json().catch(() => null)) as any;
    check('错误的 X-Target-Id 别名同样在业务处理前被 409 TARGET_MISMATCH 拒绝',
      aliasBad.status === 409 && aliasBadJson?.error?.code === 'TARGET_MISMATCH', `status=${aliasBad.status} body=${JSON.stringify(aliasBadJson).slice(0, 160)}`);

    // worker 全部以显式绑定 queueId 启动（与 demo.sh 的编排方式一致）
    commonWorker = await startWorker(commonEnv, 's5-common-w', ['--queue-id', qc]);
    d1Workers = await Promise.all([
      startWorker(d1, 's5-d1-w1', ['--queue-id', q1, '--verbose']),
      startWorker(d1, 's5-d1-w2', ['--queue-id', q1]),
      startWorker(d1, 's5-d1-w3', ['--queue-id', q1]),
    ]);
    d2Workers = await Promise.all([
      startWorker(d2, 's5-d2-w1', ['--queue-id', q2id]),
      startWorker(d2, 's5-d2-w2', ['--queue-id', q2id]),
      startWorker(d2, 's5-d2-w3', ['--queue-id', q2id]),
    ]);
    check('7 个独立 worker（常用 1 + 两个演示各 3）全部注册到各自队列',
      (await api(commonEnv.url, 'GET', '/api/stats')).json.workers.length === 1 &&
      (await api(d1.url, 'GET', '/api/stats')).json.workers.length === 3 &&
      (await api(d2.url, 'GET', '/api/stats')).json.workers.length === 3);

    // 常用队列自己的标记任务（与两个演示并行跑）
    const commonMarker = submitTask(commonEnv.url, { name: 'common-marker', durationMs: 300 }, 1)
      .then((t) => waitTaskStatus(commonEnv.url, t.id, 'succeeded', 8000));

    // ---- 2) 两个演示并发各跑一遍让行场景 ----
    const [ids1, ids2] = await Promise.all([
      runYieldDemo('D1', d1, 'd1'),
      runYieldDemo('D2', d2, 'd2'),
    ]);
    check('两个演示各自的任务序号都从 T1 开始（状态彼此独立，没有串号）', ids1.A === 'T1' && ids2.A === 'T1', `D1=${ids1.A} D2=${ids2.A}`);
    const cDone = await commonMarker;
    check('常用队列在并发期间独立完成 common-marker', cDone.status === 'succeeded' && /common-marker/.test(String(cDone.result?.output ?? '')),
      JSON.stringify(cDone.result).slice(0, 160));

    // ---- 3) 各用各的状态：磁盘文件与 API 双重隔离 ----
    const cState = JSON.parse(readFileSync(commonFile, 'utf8'));
    const s1 = JSON.parse(readFileSync(d1File, 'utf8'));
    const s2 = JSON.parse(readFileSync(d2File, 'utf8'));
    check('三份状态文件各自持久化且 queueId 与健康身份一致', cState.queueId === qc && s1.queueId === q1 && s2.queueId === q2id);
    const namesOf = (st: any): string[] =>
      Object.values(st.tasks).map((t: any) => String(t.input?.name ?? '')) as string[];
    const nC: string[] = namesOf(cState);
    const n1: string[] = namesOf(s1);
    const n2: string[] = namesOf(s2);
    check('常用队列状态文件只含 common-marker（没有演示任务）', nC.length === 1 && nC[0] === 'common-marker', JSON.stringify(nC));
    check('D1 状态文件只含 d1-* 的 5 个演示任务', n1.length === 5 && n1.every((n) => n.startsWith('d1-')), JSON.stringify(n1));
    check('D2 状态文件只含 d2-* 的 5 个演示任务', n2.length === 5 && n2.every((n) => n.startsWith('d2-')), JSON.stringify(n2));
    const apiNames1: string[] = (await api(d1.url, 'GET', '/api/tasks')).json.tasks.map((t: any) => String(t.input?.name ?? ''));
    const apiNames2: string[] = (await api(d2.url, 'GET', '/api/tasks')).json.tasks.map((t: any) => String(t.input?.name ?? ''));
    check('D1/D2 的 API 互相看不到对方任务，也看不到常用队列任务',
      apiNames1.every((n) => n.startsWith('d1-')) && apiNames2.every((n) => n.startsWith('d2-')) &&
      apiNames1.includes('d1-N-late') && apiNames2.includes('d2-N-late'),
      `D1=[${apiNames1.join(',')}] D2=[${apiNames2.join(',')}]`);

    // ---- 4) 替换：新队列复用 D1 的原地址 + 原状态文件路径（全新身份） ----
    step('D1 提交恢复长编译 R（绑定 q1 的 CLI 正向路径），建立“原执行+原租约”');
    const cliEnvD1 = { ...process.env, QUEUE_URL: d1.url, QUEUE_QUEUE_ID: q1, NODE_NO_WARNINGS: '1' };
    const rSubmit = runCliSync(
      ['submit', '--quota', '2', '--input', JSON.stringify({ name: 'd1-recovery-long', durationMs: 15_000 }), '--json'],
      cliEnvD1,
    );
    check('绑定正确 queueId 的演示 CLI submit 成功（正向绑定不影响正常使用）', rSubmit.status === 0, rSubmit.stderr?.slice(-300) ?? `exit=${rSubmit.status}`);
    let R = '';
    try {
      R = (JSON.parse(rSubmit.stdout) as any).id as string;
    } catch {
      /* 断言会失败 */
    }
    check('CLI 提交的恢复任务 id 为 T6（D1 已有 T1..T5）', R === 'T6', `stdout=${rSubmit.stdout.slice(0, 200)}`);
    await waitTaskStatus(d1.url, R, 'running', 6000);
    await waitFor(
      'R 的原租约至少续租 2 次',
      async () => {
        const t = await getTask(d1.url, R);
        return (t.leases[0]?.renewCount ?? 0) >= 2 ? t : false;
      },
      { timeout: 7000, interval: 100 },
    );
    let rTask = await getTask(d1.url, R);
    const leaseId1 = rTask.leases[0].id as string;
    const rcBefore = rTask.leases[0].renewCount as number;
    const rWorkerId = rTask.leases[0].workerId as string;
    const rWorkerProc = d1Workers.find((p) => p.name === `worker:${rWorkerId}`) ?? d1Workers[0];
    check('R 由已启动的 D1 worker 以 epoch1 原租约执行', rTask.leases[0].epoch === 1 && !!leaseId1 && !!rWorkerId,
      `lease=${leaseId1} worker=${rWorkerId} renew=${rcBefore}`);

    step('停止原 D1 队列 Q1，保留原状态文件（含 R 原租约）；在同一端口、同一路径启动全新“新队列” Q2');
    await d1.stop();
    await sleep(150);
    const origBackup = `${d1File}.orig-q1`;
    renameSync(d1File, origBackup); // 原谱系现场保留，恢复时还原
    removeStateTempFiles(d1File);
    q2 = new ServerEnv({ port: p1, dataFile: d1File, capacity: 4, ttl: 600, heartbeat: 200, reaper: 100, killGrace: 300 });
    await q2.start();
    const q2env: ServerEnv = q2;
    const q2new = q2env.queueId as string;
    check('新队列确实复用了原地址与原状态文件路径，但 queueId 是全新身份',
      q2new !== q1 && q2env.url === d1.url && readFileSync(d1File, 'utf8').includes(q2new),
      `q1=${q1} q2=${q2new} port=${p1} file=${d1File}`);
    const q2HealthHeader = await fetch(`${q2env.url}/health`);
    check('Q2 的 X-Queue-Id 头暴露的是新身份', q2HealthHeader.headers.get('x-queue-id') === q2new);

    step('替换中：演示 CLI 用旧绑定 q1 提交/查询 -> 必须报“目标不符”并拒绝');
    const badSubmit = runCliSync(
      ['submit', '--quota', '1', '--input', JSON.stringify({ name: 'cli-wrong-target' }), '--json'],
      cliEnvD1,
    );
    const badOut = `${badSubmit.stdout}\n${badSubmit.stderr}`;
    check('CLI 提交被拒：退出码非 0 且输出含“目标不符”与 TARGET_MISMATCH',
      badSubmit.status !== 0 && /目标不符/.test(badOut) && /TARGET_MISMATCH/.test(badOut),
      `status=${badSubmit.status} output=${badOut.replace(/\s+/g, ' ').slice(-420)}`);
    const q2TasksAfterCli = (await api(q2env.url, 'GET', '/api/tasks')).json.tasks as any[];
    check('被拒提交没有在新队列落地（服务端在业务处理前以 409 拒绝）', q2TasksAfterCli.length === 0,
      `Q2 tasks=${q2TasksAfterCli.map((t) => t.id).join(',')}`);
    const badStats = runCliSync(['stats'], cliEnvD1);
    check('CLI 的 stats 等只读命令同样报目标不符（不会把 Q2 数据当 D1）',
      badStats.status !== 0 && /目标不符/.test(`${badStats.stdout}\n${badStats.stderr}`));

    step('替换中：3 个已启动的 D1 worker 都必须报目标不符，并停止领取/取控制');
    for (const w of d1Workers) {
      const okLog = await waitLogContains(w, '目标不符', 7000);
      check(`worker ${w.name} 日志明确报“目标不符”（期望 ${q1} / 实际 ${q2new}）`, okLog && getLog(w).includes(q2new),
        `log tail=${getLog(w).slice(-260).replace(/\s+/g, ' ')}`);
    }

    step('证据 1/2：向 Q2 投探针任务，D1 worker 不得从新队列领取');
    const probe = await submitTask(q2env.url, { name: 'q2-probe', durationMs: 200 }, 1);
    await sleep(1600);
    const probeT = await getTask(q2env.url, probe.id);
    check('Q2 探针任务持续排队（D1 worker 已拒绝 claim）', probeT.status === 'queued', `probe=${probeT.status}`);
    const q2StatsNow = (await api(q2env.url, 'GET', '/api/stats')).json;
    check('Q2 worker 注册表中没有任何 s5-d1-*（claim 未被接受/未注册）',
      !q2StatsNow.workers.some((w: any) => String(w.id).startsWith('s5-d1-')),
      JSON.stringify(q2StatsNow.workers.map((w: any) => w.id)));

    step('证据 2/2：在 Q2 给 s5-d1-w1 种一条 cancel-lease 控制，真实 worker 不得取走');
    const plantClaim = await api(q2env.url, 'POST', '/api/claim', { workerId: 's5-d1-w1', concurrency: 1 });
    check('harness 以 s5-d1-w1 身份在 Q2 领走探针（用于把控制消息寻址到真实 worker id）',
      plantClaim.status === 200 && plantClaim.json?.task?.id === probe.id, `status=${plantClaim.status}`);
    const plantLeaseId = plantClaim.json.lease.id as string;
    await waitFor(
      'Q2 短 TTL reaper 将种植租约标记 expired 并下发 cancel 控制',
      async () => {
        const t = await getTask(q2env.url, probe.id);
        const l = (t.leases ?? []).find((x: any) => x.id === plantLeaseId);
        return l?.status === 'expired' ? true : false;
      },
      { timeout: 6000, interval: 80 },
    );
    // 第一次以该 worker 身份拉控制的是测试 harness：若真实 D1 worker 已取走，这里会是空数组
    const ctlResp = await api(q2env.url, 'GET', '/api/workers/s5-d1-w1/controls');
    const msgs = (ctlResp.json?.controls ?? []) as any[];
    check('Q2 中寻址 s5-d1-w1 的 cancel 控制仍未被取走（真实 worker 拒绝 poll controls）',
      msgs.length === 1 && msgs[0].type === 'cancel-lease' && msgs[0].leaseId === plantLeaseId,
      JSON.stringify(msgs));

    // ---- 5) 恢复：撤掉 Q2，还原原状态文件，重启原 Q1（同一 queueId、同一租约） ----
    step('新队列退场：停止 Q2、还原 Q1 原状态文件并重启原队列');
    await q2.stop();
    q2 = null;
    await sleep(150);
    rmSync(d1File, { force: true }); // Q2 全新谱系的状态
    removeStateTempFiles(d1File);
    renameSync(origBackup, d1File); // 原谱系（含 R 的 epoch1 租约）归位
    await d1.start();
    check('原队列恢复后 queueId 仍是 q1（同一状态谱系，不是新队列）', d1.queueId === q1, `now=${d1.queueId} expected=${q1}`);

    step('等待 R 的原编译（15s）在原租约上续租并提交结果');
    const rDone = await waitTaskStatus(d1.url, R, 'succeeded', 22_000);
    check('R 最终成功，且只有 1 条租约、id 与替换前完全相同、epoch=1、结果 attempt=1',
      rDone.status === 'succeeded' &&
        rDone.leases.length === 1 &&
        rDone.leases[0].id === leaseId1 &&
        rDone.leases[0].epoch === 1 &&
        rDone.leases[0].status === 'completed' &&
        rDone.result?.attempt === 1 &&
        /d1-recovery-long/.test(String(rDone.result?.output ?? '')),
      JSON.stringify({
        status: rDone.status,
        leases: rDone.leases.map((l: any) => ({ id: l.id, epoch: l.epoch, status: l.status, renew: l.renewCount })),
        output: String(rDone.result?.output ?? '').slice(0, 120),
      }));
    const rcAfter = rDone.leases[0].renewCount as number;
    check('原租约在替换窗口后继续续租：renewCount 大于替换前快照', rcAfter > rcBefore, `before=${rcBefore} after=${rcAfter}`);

    const rLog = getLog(rWorkerProc);
    check('R 所属 worker 日志出现“目标恢复匹配”，且沿用同一租约完成上报', rLog.includes('目标恢复匹配') && rLog.includes(`结果已接受 task=${R}`),
      rLog.slice(-500).replace(/\s+/g, ' '));
    check('目标不符流程没有杀掉 R 的原编译子进程（无针对 R 的结束/ abort 记录）',
      !rLog.includes(`结束执行 task=${R}`) && !rLog.includes(`lease-fence-TARGET_MISMATCH`),
      '若出现结束执行说明防护把目标不符误判成租约失效');

    // ---- 6) 启动/清理互不影响：单独清掉 D1 后，常用队列与 D2 照常服务 ----
    step('只清理 D1 的 worker 与队列；验证常用队列和 D2 不受影响');
    for (const w of d1Workers) await stopProc(w);
    d1Workers = [];
    await d1.stop();
    const cHealth = await api(commonEnv.url, 'GET', '/health');
    const d2Health = await api(d2.url, 'GET', '/health');
    check('D1 清理后常用队列仍健康且身份不变', cHealth.status === 200 && cHealth.json?.queueId === qc);
    check('D1 清理后演示 D2 仍健康且身份不变', d2Health.status === 200 && d2Health.json?.queueId === q2id);

    const u2 = await submitTask(d2.url, { name: 'd2-after-d1-cleanup', durationMs: 300 }, 1);
    const u2Done = await waitTaskStatus(d2.url, u2.id, 'succeeded', 8000);
    check('D2 在 D1 被清理后仍能提交并完成任务（清理隔离）', u2Done.status === 'succeeded' && /d2-after-d1-cleanup/.test(String(u2Done.result?.output ?? '')));
    const uc = await submitTask(commonEnv.url, { name: 'common-after-cleanup', durationMs: 300 }, 1);
    const ucDone = await waitTaskStatus(commonEnv.url, uc.id, 'succeeded', 8000);
    check('常用队列在 D1 被清理后仍能提交并完成任务（启动/清理互不影响）', ucDone.status === 'succeeded');
  } catch (e) {
    check('场景 5 执行无异常', false, errText(e).split('\n').slice(0, 5).join(' | '));
    dumpLogs('场景5', [commonEnv.proc, d1.proc, d2.proc, q2?.proc, commonWorker, ...d1Workers, ...d2Workers].filter(Boolean) as Proc[]);
  } finally {
    if (q2) await q2.stop();
    for (const w of d1Workers) await stopProc(w);
    for (const w of d2Workers) await stopProc(w);
    if (commonWorker) await stopProc(commonWorker);
    await d1.stop();
    await d2.stop();
    await commonEnv.stop();
  }
}

// ---------------------------------------------------------------- 主流程

async function main(): Promise<void> {
  const tempRoot = mkdtempSync(join(tmpdir(), 'quota-queue-it-'));
  console.log('Quota-Yield-Queue 集成测试');
  console.log(`Node ${process.version}  pid=${process.pid}  临时目录=${tempRoot}`);
  console.log(`服务端: ${SERVER_JS}`);

  const watchdog = setTimeout(() => {
    console.error('\n[WATCHDOG] 整套测试超过 100s，强制退出');
    for (const p of ALL_PROCS) killGroup(p, 'SIGKILL');
    process.exit(3);
  }, 100_000);

  try {
    const only = process.env.ONLY_SCENARIO;
    if (!only || only === '1') await scenarioYieldAndRestart(tempRoot);
    if (!only || only === '2') await scenarioTakeover(tempRoot);
    if (!only || only === '3') await scenarioRestartActiveLease(tempRoot);
    if (!only || only === '4') await scenarioFencingAndCli(tempRoot);
    if (!only || only === '5') await scenarioConcurrentTargetsAndReplacement(tempRoot);
  } catch (e) {
    check('测试主流程无未捕获异常', false, errText(e));
  } finally {
    watchdog.refresh?.();
    clearTimeout(watchdog);
    // 兜底清理所有子进程组
    for (const p of ALL_PROCS) {
      try {
        killGroup(p, 'SIGKILL');
      } catch {
        /* ignore */
      }
    }
    await sleep(200);
    const elapsed = (Date.now() - suiteStart) / 1000;
    console.log('');
    console.log('========================================================================');
    console.log(`结果: ${passed} 通过 / ${failed} 失败，总耗时 ${elapsed.toFixed(1)}s（要求 80s 内）`);
    check('整套集成测试在 80 秒内完成', elapsed < 80, `${elapsed.toFixed(1)}s`);
    if (failed > 0) {
      console.log('\n失败项:');
      for (const d of failureDetails) console.log(`  - ${d}`);
      console.log(`\n现场数据目录保留: ${tempRoot}`);
      process.exitCode = 1;
    } else {
      console.log('全部场景断言通过 ✅');
      try {
        rmSync(tempRoot, { recursive: true, force: true });
      } catch {
        /* ignore */
      }
      process.exitCode = 0;
    }
  }
}

void main();
