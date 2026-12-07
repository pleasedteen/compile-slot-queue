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
 *   场景 4  租约 fencing：错误令牌 403、过期租约提交结果 409；CLI 提交/查询/结果；
 *   场景 5  worker 被强杀：孤儿编译由服务端 SIGTERM->SIGKILL 代为终止、确认退出后
 *           才回收额度；任务按原队位与已用让行次数由仍在抢活的 worker 接手；
 *           用账本之外的事件日志 + PID 观测验证“旧编译先停、新编译后启”；
 *   场景 6  领活响应丢失（幽灵租约自动回收 + 旧许可迟到 fencing）、
 *           迟到的领活响应不启动编译（worker 预检丢弃）、
 *           结束确认送不到（服务重启后按“编译已退出”回收）。
 *
 * 全程采样 /api/stats，断言 heldQuota 永远不超过 capacity。
 * 预期总耗时 < 65s，全局看门狗 75s；结束打印可读汇总并以退出码表示成败。
 */
import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { mkdtempSync, mkdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import net from 'node:net';
import { probePid } from '../src/procops';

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
  /** 进程是否已退出（含被信号杀死；此时 exitCode 为 null，不能靠 exitCode 判断） */
  exited: boolean;
}

const ALL_PROCS: Proc[] = [];

function spawnNode(script: string, args: string[], extraEnv: Record<string, string>, name: string): Proc {
  const child = spawn(process.execPath, [script, ...args], {
    cwd: ROOT,
    env: { ...process.env, NODE_NO_WARNINGS: '1', ...extraEnv },
    stdio: ['ignore', 'pipe', 'pipe'],
    detached: true, // 独立进程组，清理时可整组结束（含 mock 编译子进程）
  });
  const proc: Proc = { name, child, logs: [], exited: false };
  const capture = (chunk: Buffer) => {
    proc.logs.push(chunk.toString('utf8'));
    const joined = proc.logs.join('');
    if (joined.length > 600_000) proc.logs[0] = joined.slice(-400_000);
  };
  child.stdout?.on('data', capture);
  child.stderr?.on('data', capture);
  child.on('exit', (code, signal) => {
    proc.exited = true;
    proc.logs.push(`\n[proc ${name}] exited code=${code} signal=${signal}\n`);
  });
  ALL_PROCS.push(proc);
  return proc;
}

function getLog(p: Proc): string {
  return p.logs.join('');
}

function killGroup(p: Proc, signal: NodeJS.Signals = 'SIGKILL'): void {
  if (p.child.pid === undefined || p.exited) return;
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
    if (p.exited) {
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
  if (p.exited) return;
  killGroup(p, signal);
  await waitProcExit(p, 4000);
  if (!p.exited) killGroup(p, 'SIGKILL');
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

// ---------------------------------------------------------------- 环境封装

interface ServerOpts {
  port: number;
  dataFile: string;
  capacity: number;
  ttl: number;
  heartbeat: number;
  reaper: number;
  killGrace?: number;
  orphanGrace?: number;
  workerStale?: number;
}

class ServerEnv {
  url: string;
  proc: Proc | null = null;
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
      '--orphan-grace-ms', String(opts.orphanGrace ?? 3000),
      '--worker-stale-ms', String(opts.workerStale ?? 15_000),
    ];
  }

  async start(): Promise<void> {
    this.proc = spawnNode(SERVER_JS, this.args, {}, `server:${this.opts.port}`);
    try {
      await waitFor(
        `server health :${this.opts.port}`,
        async () => {
          if (this.proc && this.proc.child.exitCode !== null) {
            throw new Error(`服务进程已退出 code=${this.proc.child.exitCode}\n${getLog(this.proc).slice(-2000)}`);
          }
          const r = await api(this.url, 'GET', '/health');
          return r.status === 200 ? true : false;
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

async function startWorker(env: ServerEnv, id: string, extraArgs: string[] = [], extraEnv: Record<string, string> = {}): Promise<Proc> {
  const p = spawnNode(
    WORKER_JS,
    ['--server', env.url, '--id', id, '--poll-ms', '100', ...extraArgs],
    extraEnv,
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

// ---------------------------------------------------------------- 账本之外的观测

/** 编译进程事件（mock 自报 start/exit；worker 在子进程 close 时补记 exit） */
interface CompileEvent {
  t: number;
  src: 'mock' | 'worker';
  event: string;
  taskId?: string;
  epoch?: number;
  pid?: number;
  signal?: string | null;
  code?: number | null;
}

/** 读取 MOCK_EVENT_LOG 事件文件（队列账本之外的独立观测渠道） */
function readEvents(file: string): CompileEvent[] {
  let text: string;
  try {
    text = readFileSync(file, 'utf8');
  } catch {
    return [];
  }
  const out: CompileEvent[] = [];
  for (const line of text.split('\n')) {
    if (!line.trim()) continue;
    try {
      out.push(JSON.parse(line) as CompileEvent);
    } catch {
      /* 忽略半行 */
    }
  }
  return out;
}

/**
 * 从测试进程独立观测某个 PID 的存活：每 40ms 用与服务端相同的
 * /proc 探测（僵尸也算已退出）轮询，记录确认死亡的时间点。
 */
function watchPid(pid: number): { deadAt: () => number | null; stop: () => void } {
  let deadAt: number | null = probePid(pid) === 'dead' ? Date.now() : null;
  const timer = setInterval(() => {
    if (deadAt === null && probePid(pid) === 'dead') deadAt = Date.now();
  }, 40);
  timer.unref();
  return {
    deadAt: () => deadAt,
    stop: () => clearInterval(timer),
  };
}

// ---------------------------------------------------------------- 场景 1

async function scenarioYieldAndRestart(root: string): Promise<void> {
  section('场景 1/6  额度让行：队首最多两次让行；用尽后额度留给队首；重启后顺序/次数续算');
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
  section('场景 2/6  租约超时接手：卡死旧编译被 SIGTERM→SIGKILL 结束并确认，新进程 epoch2 重跑');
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
  section('场景 3/6  只重启队列服务：有效租约的编译继续跑、恢复后可交结果；完成结果持久且不重派');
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
  section('场景 4/6  租约令牌 fencing（错令牌 403 / 过期提交 409）+ CLI 全链路');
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

async function scenarioWorkerKilled(root: string): Promise<void> {
  section('场景 5/6  worker 被强杀：服务端终止孤儿编译、确认退出后才回收；原队位与让行次数保留；账本之外验证启停顺序');
  const dir = join(root, 's5-worker-killed');
  mkdirSync(dir, { recursive: true });
  const eventLog = join(dir, 'compile-events.log');
  const port = await freePort();
  const env = new ServerEnv({ port, dataFile: join(dir, 'state.json'), capacity: 3, ttl: 2000, heartbeat: 600, reaper: 150, killGrace: 400, orphanGrace: 1000, workerStale: 30_000 });
  const sampler = startSampler(env.url);
  const workers = new Map<string, Proc>();
  let watcher: { deadAt: () => number | null; stop: () => void } | null = null;
  try {
    await env.start();
    workers.set('s5-w1', await startWorker(env, 's5-w1', [], { MOCK_EVENT_LOG: eventLog }));
    workers.set('s5-w2', await startWorker(env, 's5-w2', [], { MOCK_EVENT_LOG: eventLog }));

    // A 占 2/3 额度：K 成为放不下的队首，L 触发一次让行
    const A = await submitTask(env.url, { name: 's5-A', durationMs: 1800 }, 2);
    await waitTaskStatus(env.url, A.id, 'running', 5000);

    const K = await submitTask(env.url, {
      name: 's5-K-stuck',
      attempts: {
        '1': { mode: 'hang', durationMs: 30_000, ignoreTerm: true },
        '2': { mode: 'ok', durationMs: 500 },
      },
    }, 2);
    const L = await submitTask(env.url, { name: 's5-L', durationMs: 300 }, 1);
    await waitTaskStatus(env.url, L.id, 'running', 5000);
    let k = await getTask(env.url, K.id);
    check('K(quota2) 作为队首放不下剩余 1，L 让行先跑：K.yieldCount=1', k.status === 'queued' && k.yieldCount === 1, `status=${k.status} yield=${k.yieldCount}`);

    // A 结束后 K 被派发（epoch1 为卡死编译）
    await waitTaskStatus(env.url, K.id, 'running', 8000);
    k = await getTask(env.url, K.id);
    const l1 = k.leases[0];
    const victimWorkerId = l1.workerId as string;
    check('K epoch1 开始执行（卡死编译），让行次数保持 1', l1.epoch === 1 && l1.status === 'active' && k.yieldCount === 1, `lease=${JSON.stringify({ e: l1.epoch, w: l1.workerId, s: l1.status })}`);

    const compilePid = await waitFor('K epoch1 编译 PID 经 /started 登记到租约', async () => {
      const t = await getTask(env.url, K.id);
      const pid = t.leases[0].compilePid;
      return typeof pid === 'number' && pid > 0 ? (pid as number) : false;
    }, { timeout: 5000, interval: 60 });
    check('worker 通过 /started 登记了编译 PID', compilePid > 0, `compilePid=${compilePid}`);

    // G3 排在 K 后面：验证回收后 K 仍按原队位先走
    const G3 = await submitTask(env.url, { name: 's5-G3', durationMs: 300 }, 2);
    await sleep(250);
    const g3q = await getTask(env.url, G3.id);
    check('G3(quota2) 排在执行中的 K 之后等待（剩余额度 1 放不下）', g3q.status === 'queued', `status=${g3q.status}`);

    // 强杀 K 所在的 worker（只杀该进程：编译子进程成为孤儿继续跑）
    const victim = workers.get(victimWorkerId)!;
    watcher = watchPid(compilePid);
    step(`强杀 worker ${victimWorkerId}(pid=${victim.child.pid})，编译 pid=${compilePid} 成为孤儿`);
    victim.child.kill('SIGKILL');
    await waitProcExit(victim, 4000);
    check('worker 进程已被 SIGKILL 强杀', victim.exited, `exited=${victim.exited}`);
    check('编译子进程成为孤儿仍在运行（未被连带杀死）', probePid(compilePid) === 'alive');

    // 租约到期 -> expired，但旧编译未退出前额度不复用、不发新租约
    await waitFor('K epoch1 租约过期', async () => {
      const t = await getTask(env.url, K.id);
      return t.leases[0].status === 'expired' ? true : false;
    }, { timeout: 6000, interval: 80 });
    let st = (await api(env.url, 'GET', '/api/stats')).json;
    check('租约过期但旧编译未退出：drainingQuota=2，额度不提前复用', st.drainingQuota === 2 && st.heldQuota === 2, `draining=${st.drainingQuota} held=${st.heldQuota}`);
    k = await getTask(env.url, K.id);
    check('旧编译存活期间不发放新租约（仍只有 1 条租约）', k.leases.length === 1, `leases=${k.leases.length}`);

    // 服务端代为终止孤儿编译（SIGTERM 被忽略 -> SIGKILL），确认退出后回收
    const reclaimed = await waitFor('服务端回收 K epoch1 租约', async () => {
      const t = await getTask(env.url, K.id);
      const l = t.leases[0];
      return l.status === 'ended' ? l : false;
    }, { timeout: 9000, interval: 80 });
    check('孤儿编译由服务端代为终止后回收：endReason=reaper:orphan-terminated', reclaimed.endReason === 'reaper:orphan-terminated', `reason=${reclaimed.endReason}`);
    check('卡死编译忽略 SIGTERM 后服务端升级 SIGKILL', reclaimed.endSignal === 'SIGKILL', `signal=${reclaimed.endSignal}`);
    check('服务端日志记录代为终止孤儿编译（SIGTERM 与 SIGKILL）', getLog(env.proc!).includes('SIGTERM') && getLog(env.proc!).includes('SIGKILL'));

    const deadAt = await waitFor('账本之外观测到孤儿编译进程死亡', async () => watcher!.deadAt() ?? false, { timeout: 4000, interval: 50 });
    check('账本之外观测：旧编译进程已真正退出（/proc 探测）', typeof deadAt === 'number' && deadAt > 0);

    // 仍在抢活的另一个 worker 接手 K
    const kDone = await waitTaskStatus(env.url, K.id, 'succeeded', 10_000);
    check('K 由仍在抢活的 worker 以 epoch2 接手并成功', kDone.leases.length === 2 && kDone.leases[1].status === 'completed' && kDone.result?.attempt === 2, JSON.stringify(kDone.leases.map((l: any) => ({ e: l.epoch, w: l.workerId, s: l.status }))));
    check('接手者不是被强杀的 worker', kDone.leases[1].workerId !== victimWorkerId, `worker=${kDone.leases[1].workerId}`);
    check('接手后 K 的已用让行次数仍为 1（按原队位与次数接手）', kDone.yieldCount === 1, `yield=${kDone.yieldCount}`);
    check('新租约创建于旧租约回收之后', kDone.leases[1].createdAt >= (kDone.leases[0].endedAt ?? 0), `ended=${kDone.leases[0].endedAt} created=${kDone.leases[1].createdAt}`);

    // 账本之外：编译事件日志 + PID 观测，验证“旧编译先停、新编译后启”
    const events = readEvents(eventLog);
    const start1 = events.find((e) => e.taskId === K.id && e.event === 'start' && e.epoch === 1);
    const start2 = events.find((e) => e.taskId === K.id && e.event === 'start' && e.epoch === 2);
    check('事件日志记录 epoch1 编译启动（pid 与租约登记一致）', !!start1 && start1.pid === compilePid, JSON.stringify(start1));
    check('事件日志记录 epoch2 编译启动', !!start2, JSON.stringify(start2));
    check('账本之外验证：旧编译确认退出时刻早于新编译启动时刻', !!start2 && typeof deadAt === 'number' && deadAt <= (start2.t ?? 0), `deadAt=${deadAt} start2=${start2?.t}`);

    const g3Done = await waitTaskStatus(env.url, G3.id, 'succeeded', 8000);
    check('G3 在 K 之后被派发并完成（K 回收后回到原队位）', g3Done.status === 'succeeded' && g3Done.leases[0].createdAt >= kDone.leases[1].createdAt, `G3.lease=${g3Done.leases[0].createdAt} K.lease2=${kDone.leases[1].createdAt}`);

    st = (await api(env.url, 'GET', '/api/stats')).json;
    check('场景 5 结束配额全部回收 heldQuota=0', st.heldQuota === 0, `held=${st.heldQuota}`);
    const maxHeld = Math.max(...sampler.samples.map((s) => s.held), 0);
    check(`配额不变量：全程 heldQuota 最大值 ${maxHeld} <= 3`, maxHeld <= 3, `max=${maxHeld}`);
  } catch (e) {
    check('场景 5 执行无异常', false, errText(e).split('\n').slice(0, 4).join(' | '));
    dumpLogs('场景5', [env.proc, ...workers.values()].filter(Boolean) as Proc[]);
  } finally {
    sampler.stop();
    watcher?.stop();
    for (const w of workers.values()) await stopProc(w);
    await env.stop();
  }
}

// ---------------------------------------------------------------- 场景 6

async function scenarioReclaimEdgeCases(root: string): Promise<void> {
  section('场景 6/6  自动回收：领活响应丢失 / 迟到许可不启动编译 / 结束确认送不到；回收后旧许可 fencing');
  const dir = join(root, 's6-reclaim');
  mkdirSync(dir, { recursive: true });
  const eventLog = join(dir, 'compile-events.log');
  const port = await freePort();
  const env = new ServerEnv({ port, dataFile: join(dir, 'state.json'), capacity: 2, ttl: 2000, heartbeat: 600, reaper: 150, killGrace: 400, orphanGrace: 1000, workerStale: 30_000 });
  const sampler = startSampler(env.url);
  const workers: Proc[] = [];
  try {
    await env.start();

    // ---- Part 1：领活响应丢失（幽灵租约），服务端自动回收 ----
    step('Part 1：harness 扮演幽灵 worker 领活后“丢失响应”（不启动编译、不续租、不确认）');
    const G = await submitTask(env.url, { name: 's6-G-ghost', durationMs: 1200 }, 2);
    const ghost = await api(env.url, 'POST', '/api/claim', { workerId: 's6-ghost', concurrency: 1 });
    check('幽灵 worker 领到 G 的租约（随后响应“丢失”）', ghost.status === 200 && !!ghost.json.lease?.token, `status=${ghost.status}`);
    const gLease = ghost.json.lease;
    let st = (await api(env.url, 'GET', '/api/stats')).json;
    check('G 被派发后占用 2/2 额度', st.heldQuota === 2, `held=${st.heldQuota}`);

    await waitFor('幽灵租约过期', async () => {
      const t = await getTask(env.url, G.id);
      return t.leases[0].status === 'expired' ? true : false;
    }, { timeout: 6000, interval: 80 });
    st = (await api(env.url, 'GET', '/api/stats')).json;
    check('过期后额度仍不提前复用 drainingQuota=2', st.drainingQuota === 2, `draining=${st.drainingQuota}`);

    const gReclaimed = await waitFor('幽灵租约被服务端自动回收', async () => {
      const t = await getTask(env.url, G.id);
      const l = t.leases[0];
      return l.status === 'ended' ? { l, t } : false;
    }, { timeout: 8000, interval: 80 });
    check('从未登记编译的租约按“编译未启动”回收 endReason=reaper:no-compile-registered', gReclaimed.l.endReason === 'reaper:no-compile-registered', `reason=${gReclaimed.l.endReason}`);
    check('回收后 G 以原 seq 重新排队（尚无 worker，保持 queued）', gReclaimed.t.status === 'queued' && gReclaimed.t.leases.length === 1, `status=${gReclaimed.t.status} leases=${gReclaimed.t.leases.length}`);

    step('启动真实 worker 接手 G；epoch2 执行期间用迟到的旧许可试探 fencing');
    workers.push(await startWorker(env, 's6-w1', [], { MOCK_EVENT_LOG: eventLog }));
    await waitTaskStatus(env.url, G.id, 'running', 6000);
    const staleStarted = await api(env.url, 'POST', `/api/leases/${gLease.id}/started`, { workerId: 's6-ghost', token: gLease.token, compilePid: 999999 });
    check('回收后的旧许可迟到登记编译 -> 409（不得启动编译）', staleStarted.status === 409 && staleStarted.json?.error?.code === 'LEASE_NOT_ACTIVE', `status=${staleStarted.status} code=${staleStarted.json?.error?.code}`);
    const staleComplete = await api(env.url, 'POST', `/api/leases/${gLease.id}/complete`, { workerId: 's6-ghost', token: gLease.token, ok: true, result: { output: 'stale' } });
    check('回收后的旧许可迟到交结果 -> 409（只认当次有效租约）', staleComplete.status === 409, `status=${staleComplete.status} code=${staleComplete.json?.error?.code}`);
    const staleRenew = await api(env.url, 'POST', `/api/leases/${gLease.id}/renew`, { workerId: 's6-ghost', token: gLease.token });
    check('回收后的旧许可迟到续租 -> 409', staleRenew.status === 409, `status=${staleRenew.status}`);

    const gDone = await waitTaskStatus(env.url, G.id, 'succeeded', 8000);
    check('G 由真实 worker 以 epoch2 完成', gDone.leases.length === 2 && gDone.result?.attempt === 2, `attempt=${gDone.result?.attempt}`);
    let events = readEvents(eventLog);
    check('账本之外验证：幽灵 epoch1 从未启动编译（无 start 事件）', !events.some((e) => e.taskId === G.id && e.event === 'start' && e.epoch === 1));
    check('账本之外验证：epoch2 编译真实启动过', events.some((e) => e.taskId === G.id && e.event === 'start' && e.epoch === 2));

    // ---- Part 2：迟到的领活响应不得启动编译 ----
    step('Part 2：worker 收到迟到的领活响应，预检丢弃、不启动编译、主动释放占用');
    for (const w of workers.splice(0)) await stopProc(w);
    const P = await submitTask(env.url, { name: 's6-P-late', durationMs: 300 }, 1);
    workers.push(await startWorker(env, 's6-w2', ['--claim-response-delay-ms', '2600'], { MOCK_EVENT_LOG: eventLog }));
    const pLease1 = await waitFor('P epoch1 租约被迟到的 worker 主动结束', async () => {
      const t = await getTask(env.url, P.id);
      const l = t.leases[0];
      return l && l.status === 'ended' ? l : false;
    }, { timeout: 9000, interval: 80 });
    check('worker 丢弃迟到许可并主动确认结束 endReason=claim-response-too-late', pLease1.endReason === 'claim-response-too-late', `reason=${pLease1.endReason}`);
    const pDone = await waitTaskStatus(env.url, P.id, 'succeeded', 8000);
    check('P 由后续有效租约（epoch2）完成', pDone.leases.length === 2 && pDone.result?.attempt === 2, `leases=${pDone.leases.length} attempt=${pDone.result?.attempt}`);
    events = readEvents(eventLog);
    check('账本之外验证：迟到的 epoch1 许可没有启动编译（无 start 事件）', !events.some((e) => e.taskId === P.id && e.event === 'start' && e.epoch === 1));
    check('账本之外验证：epoch2 编译真实启动过', events.some((e) => e.taskId === P.id && e.event === 'start' && e.epoch === 2));
    check('worker 日志记录“领活响应迟到”', workers.some((w) => getLog(w).includes('领活响应迟到')));

    // ---- Part 3：结束确认送不到（服务重启期间 worker 退出）----
    step('Part 3：worker 结束编译时服务不可达，结束确认送不到 -> 服务端按“编译已退出”回收');
    const D = await submitTask(env.url, { name: 's6-D-dropped', attempts: { '1': { mode: 'ok', durationMs: 4000 }, '2': { mode: 'ok', durationMs: 400 } } }, 2);
    await waitTaskStatus(env.url, D.id, 'running', 6000);
    const dLease1 = (await getTask(env.url, D.id)).leases[0];
    check('D epoch1 开始执行（4s 编译）', dLease1.status === 'active' && dLease1.workerId === 's6-w2', `worker=${dLease1.workerId}`);
    await sleep(1000);

    step('停止队列服务，再停 worker（编译被杀，结束确认永远送不到）');
    await env.stop();
    for (const w of workers.splice(0)) await stopProc(w); // SIGTERM -> 杀掉编译子进程后退出，/ended 无法送达
    step('重启队列服务（同一数据文件）');
    await env.start();

    const dReclaimed = await waitFor('D epoch1 租约被服务端按“编译已退出”回收', async () => {
      const t = await getTask(env.url, D.id);
      const l = t.leases[0];
      return l.status === 'ended' ? l : false;
    }, { timeout: 9000, interval: 100 });
    check('结束确认缺失时按编译实际退出回收 endReason=reaper:compile-exited', dReclaimed.endReason === 'reaper:compile-exited', `reason=${dReclaimed.endReason}`);

    workers.push(await startWorker(env, 's6-w3', [], { MOCK_EVENT_LOG: eventLog }));
    const dDone = await waitTaskStatus(env.url, D.id, 'succeeded', 8000);
    check('D 由新 worker 以 epoch2 完成', dDone.leases.length === 2 && dDone.result?.attempt === 2 && dDone.leases[1].workerId === 's6-w3', JSON.stringify(dDone.leases.map((l: any) => ({ e: l.epoch, w: l.workerId }))));
    events = readEvents(eventLog);
    const dExit1 = events.find((e) => e.taskId === D.id && e.event === 'exit' && e.epoch === 1);
    const dStart2 = events.find((e) => e.taskId === D.id && e.event === 'start' && e.epoch === 2);
    check('账本之外验证：D 的旧编译退出事件存在且早于新编译启动', !!dExit1 && !!dStart2 && (dExit1.t ?? 0) <= (dStart2.t ?? 0), `exit1=${dExit1?.t} start2=${dStart2?.t}`);

    st = (await api(env.url, 'GET', '/api/stats')).json;
    check('场景 6 结束配额全部回收 heldQuota=0', st.heldQuota === 0, `held=${st.heldQuota}`);
    const maxHeld = Math.max(...sampler.samples.map((s) => s.held), 0);
    check(`配额不变量：全程 heldQuota 最大值 ${maxHeld} <= 2`, maxHeld <= 2, `max=${maxHeld}`);
  } catch (e) {
    check('场景 6 执行无异常', false, errText(e).split('\n').slice(0, 4).join(' | '));
    dumpLogs('场景6', [env.proc, ...workers].filter(Boolean) as Proc[]);
  } finally {
    sampler.stop();
    for (const w of workers) await stopProc(w);
    await env.stop();
  }
}

// ---------------------------------------------------------------- 主流程

async function main(): Promise<void> {
  const tempRoot = mkdtempSync(join(tmpdir(), 'quota-queue-it-'));
  console.log('Quota-Yield-Queue 集成测试');
  console.log(`Node ${process.version}  pid=${process.pid}  临时目录=${tempRoot}`);
  console.log(`服务端: ${SERVER_JS}`);

  const watchdog = setTimeout(() => {
    console.error('\n[WATCHDOG] 整套测试超过 75s，强制退出');
    for (const p of ALL_PROCS) killGroup(p, 'SIGKILL');
    process.exit(3);
  }, 75_000);

  try {
    await scenarioYieldAndRestart(tempRoot);
    await scenarioTakeover(tempRoot);
    await scenarioRestartActiveLease(tempRoot);
    await scenarioFencingAndCli(tempRoot);
    await scenarioWorkerKilled(tempRoot);
    await scenarioReclaimEdgeCases(tempRoot);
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
