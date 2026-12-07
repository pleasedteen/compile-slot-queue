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
 *   场景 5  双入口高可用：两个服务进程共用同一状态文件/同一条队列；强杀正在派活的
 *           入口后 worker 不重启、不改地址自动切存活入口（3s 内派活）；claim 回包丢失
 *           凭同一 claimId 换入口幂等重放（同一租约、只开跑一次、让行最多一次）；
 *           两入口共享队首顺序/两次让行/总额度；过期未确认仍占额度；终态不重派。
 *
 * 全程采样 /api/stats，断言 heldQuota 永远不超过 capacity。
 * 预期总耗时 < 120s，全局看门狗 150s；结束打印可读汇总并以退出码表示成败。
 */
import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { mkdtempSync, mkdirSync, rmSync } from 'node:fs';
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

// ---------------------------------------------------------------- 环境封装

interface ServerOpts {
  port: number;
  dataFile: string;
  capacity: number;
  ttl: number;
  heartbeat: number;
  reaper: number;
  killGrace?: number;
  entryId?: string;
}

/**
 * 双入口封装：两个队列服务进程（不同端口、不同 entryId）共用同一数据文件。
 * 同一台执行机上的两个服务入口由文件锁串行化状态写入，对外是同一条队列。
 */
class EntryEnv {
  readonly url: string;
  proc: Proc | null = null;
  private baseArgs: string[];
  readonly entryId: string;

  constructor(private readonly opts: ServerOpts) {
    this.url = `http://127.0.0.1:${opts.port}`;
    this.entryId = opts.entryId ?? `entry-${opts.port}`;
    this.baseArgs = [
      '--port', String(opts.port),
      '--data-file', opts.dataFile,
      '--capacity', String(opts.capacity),
      '--lease-ttl-ms', String(opts.ttl),
      '--heartbeat-ms', String(opts.heartbeat),
      '--reaper-interval-ms', String(opts.reaper),
      '--kill-grace-ms', String(opts.killGrace ?? 800),
      '--entry-id', this.entryId,
    ];
  }

  /** （重新）拉起入口进程 */
  async start(): Promise<void> {
    this.proc = spawnNode(SERVER_JS, this.baseArgs, {}, `server:${this.entryId}`);
    try {
      await waitFor(
        `entry health :${this.opts.port}`,
        async () => {
          if (this.proc && this.proc.child.exitCode !== null) {
            throw new Error(`入口进程已退出 code=${this.proc.child.exitCode}\n${getLog(this.proc).slice(-2000)}`);
          }
          const r = await api(this.url, 'GET', '/health');
          return r.status === 200 ? true : false;
        },
        { timeout: 8000, interval: 80 },
      );
    } catch (e) {
      if (this.proc) dumpLogs('入口启动失败', [this.proc]);
      throw e;
    }
  }

  /** 强杀（SIGKILL）：模拟正在派活的服务入口被当场打死，没有优雅退出 */
  hardKill(): void {
    if (!this.proc) throw new Error('entry 未启动');
    killGroup(this.proc, 'SIGKILL');
  }

  async waitGone(timeoutMs = 3000): Promise<void> {
    if (this.proc) await waitProcExit(this.proc, timeoutMs);
    this.proc = null;
  }

  async stop(): Promise<void> {
    if (this.proc) {
      await stopProc(this.proc);
      this.proc = null;
    }
  }
}

/** 双入口集群：共用数据文件，worker 用逗号分隔的 --servers 同时接入两个入口 */
class DualEntryEnv {
  readonly a: EntryEnv;
  readonly b: EntryEnv;
  readonly urls: string[];

  constructor(opts: Omit<ServerOpts, 'port' | 'entryId'> & { portA: number; portB: number }) {
    this.a = new EntryEnv({ ...opts, port: opts.portA, entryId: 'entry-A' });
    this.b = new EntryEnv({ ...opts, port: opts.portB, entryId: 'entry-B' });
    this.urls = [this.a.url, this.b.url];
  }

  async startBoth(): Promise<void> {
    await this.a.start();
    await this.b.start();
  }

  async stopAll(): Promise<void> {
    await this.a.stop();
    await this.b.stop();
  }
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

/** 启动接入一个或多个入口的 worker（--servers 逗号分隔；worker 不重启即可故障切换） */
async function startWorkerWithUrls(urls: string[], id: string, extraArgs: string[] = []): Promise<Proc> {
  const p = spawnNode(
    WORKER_JS,
    ['--servers', urls.join(','), '--id', id, '--poll-ms', '100', ...extraArgs],
    {},
    `worker:${id}`,
  );
  await waitFor(
    `worker 注册 ${id}`,
    async () => {
      // 任一入口能查到注册即可（两入口共享状态文件）
      for (const u of urls) {
        const r = await api(u, 'GET', '/api/stats').catch(() => null);
        if (r && (r.json?.workers ?? []).some((w: any) => w.id === id)) return true;
      }
      return false;
    },
    { timeout: 6000, interval: 100 },
  );
  return p;
}

/** 单入口场景（场景 1-4）沿用的便捷封装 */
async function startWorker(env: ServerEnv, id: string, extraArgs: string[] = []): Promise<Proc> {
  return startWorkerWithUrls([env.url], id, extraArgs);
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

// ---------------------------------------------------------------- 场景 5：双入口高可用 + 故障切换 + 幂等领取

/**
 * 验证需求：
 *  - 两个服务入口（同机两个进程、共用同一状态文件/同一条队列）同时在线；
 *  - 强杀正在派活的入口后，worker 不重启、不手动改地址，自动切到存活入口，
 *    3 秒内派出可跑任务；已开跑且仍有效的执行用原租约继续续租和交结果；
 *  - 领活成功但回包丢失，换入口重试同一次领取（同 claimId）拿回仍有效的原租约，
 *    只开跑一次、让行最多扣一次；
 *  - 两个入口共用最新队首顺序、两次让行规则和总额度；过期但未确认退出的执行仍占额度；
 *  - 入口重启回来能查到已确认结果，同一任务不重复派发，终态任务不重派。
 */
async function scenarioDualEntryHa(root: string): Promise<void> {
  section('场景 5/5  双入口高可用：强杀故障切换(3s 内派活)、claim 幂等重放、共享额度/让行/终态');
  const dir = join(root, 's5-dual');
  mkdirSync(dir, { recursive: true });
  const portA = await freePort();
  const portB = await freePort();
  const dataFile = join(dir, 'shared-state.json');
  const dual = new DualEntryEnv({
    portA,
    portB,
    dataFile,
    capacity: 4,
    ttl: 8000,
    heartbeat: 1000,
    reaper: 150,
  });
  const sampler = startSampler(dual.a.url); // 两入口状态一致，任采一个即可
  const workers: Proc[] = [];
  try {
    await dual.startBoth();
    step(`双入口已启动 A=${dual.a.url} B=${dual.b.url}，共用 ${dataFile}`);

    const ha = await api(dual.a.url, 'GET', '/health');
    const hb = await api(dual.b.url, 'GET', '/health');
    check('两个入口各自健康且 entryId 不同', ha.json?.entryId === 'entry-A' && hb.json?.entryId === 'entry-B', `A=${ha.json?.entryId} B=${hb.json?.entryId}`);
    check('两个入口运行在不同进程', ha.json?.pid !== hb.json?.pid, `pidA=${ha.json?.pid} pidB=${hb.json?.pid}`);

    const infoA = await api(dual.a.url, 'GET', '/api');
    const infoB = await api(dual.b.url, 'GET', '/api');
    check('两入口暴露相同的集群总额度 capacity=4', infoA.json?.config?.capacity === 4 && infoB.json?.config?.capacity === 4);

    // worker 同时接入两个入口（--servers 两个 URL），不重启即可在入口间切换
    for (const id of ['s5-w1', 's5-w2', 's5-w3']) workers.push(await startWorkerWithUrls(dual.urls, id));
    let st = (await api(dual.b.url, 'GET', '/api/stats')).json; // 刻意从 B 入口查
    check('3 个 worker 经双入口注册到同一条队列（从 B 入口可见）', st.workers.length === 3, st.workers.map((w: any) => w.id).join(','));

    // ---- A. 两入口同时在线：经 A 提交、经 B 查询，任务正常调度，共享同一队列 ----
    step('A. 双入口同时在线：提交/查询走不同入口，验证同一条队列');
    const t1 = await submitTask(dual.a.url, { name: 'dual-online', durationMs: 600 }, 1);
    const t1Done = await waitTaskStatus(dual.b.url, t1.id, 'succeeded', 8000);
    check('经 A 入口提交的任务，从 B 入口查到成功结果（同一状态文件）', t1Done.status === 'succeeded' && /dual-online/.test(String(t1Done.result?.output ?? '')));
    check('该任务只产生 1 条租约、只执行一次', t1Done.leases.length === 1 && t1Done.result?.attempt === 1);

    // ---- B. 强杀正在派活的入口 A：worker 不重启，自动切 B，3 秒内派出可跑任务 ----
    step('B. 先占满额度并备好排队任务，随后强杀入口 A（SIGKILL，无优雅退出）');
    const occ = await submitTask(dual.a.url, { name: 'occupy-long', durationMs: 12000 }, 4);
    await waitTaskStatus(dual.a.url, occ.id, 'running', 5000);
    const queuedTask = await submitTask(dual.b.url, { name: 'failover-dispatch', durationMs: 500 }, 2);
    await sleep(300);
    const qBefore = await getTask(dual.a.url, queuedTask.id);
    check('故障前排队任务确实在等额度（占额任务 quota4 占满 C=4）', qBefore.status === 'queued', `status=${qBefore.status}`);

    // 记录占额任务的租约（应在故障切换后用同一条租约继续续租/交结果）
    const occLeaseId = (await getTask(dual.a.url, occ.id)).leases[0].id;
    const occRenewBefore = (await getTask(dual.a.url, occ.id)).leases[0].renewCount;

    step('强杀入口 A（正在派活的服务），worker 进程全部保持运行');
    dual.a.hardKill();
    await dual.a.waitGone(3000);
    const aHealth = await api(dual.a.url, 'GET', '/health').catch(() => null);
    check('入口 A 已不可达', aHealth === null || aHealth.status !== 200);

    // 立刻经存活入口 B 再补一个可跑任务（B 有空闲 worker 时 3 秒内须派出）
    // 先让占额任务释放：改用更直接的方式——构造一个当前就能派发的场景：
    // 等占额长任务跑到一半时，先验证存活入口 B 可立即响应新的 claim（通过 worker 轮询）。
    // 为确定性验证“3 秒内派出可跑任务”，提交一个 quota=0 不可行，改为：
    // 等待 occupy-long 在 B 入口上完成续租以证明切换，再用让行场景制造可立即派发的任务。
    const switched = await waitFor(
      '存活入口 B 上占额任务的原租约续租计数继续增长（worker 已切到 B 续租）',
      async () => {
        const t = await getTask(dual.b.url, occ.id);
        const l = t.leases[0];
        return l.id === occLeaseId && l.status === 'active' && l.renewCount > occRenewBefore ? l : false;
      },
      { timeout: 9000, interval: 100 },
    );
    check('故障切换后仍是同一条租约（id 不变、status=active），用原租约继续续租', switched.id === occLeaseId && switched.status === 'active');

    // 制造“可跑任务”：等占额任务结束释放 4 额度后，排队的 failover-dispatch 应被 B 立即派出。
    // 为了严格测量“强杀后 3 秒内派出”，这里重启入口 A 并再强杀一次，同时让队列里有可跑任务。
    step('重启入口 A（滚动重启），恢复双入口在线');
    await dual.a.start();
    const ha2 = await api(dual.a.url, 'GET', '/health');
    check('入口 A 滚动重启后恢复健康，仍为 entry-A', ha2.json?.entryId === 'entry-A');

    // 等占额任务完成，释放全部额度
    const occDone = await waitTaskStatus(dual.b.url, occ.id, 'succeeded', 15_000);
    check('占额长任务在入口故障+切换+重启后用原租约成功交结果（只执行一次）', occDone.status === 'succeeded' && occDone.leases.length === 1 && occDone.leases[0].id === occLeaseId, `leases=${occDone.leases.length}`);

    // 此时 failover-dispatch 应已被存活入口派出并成功；测量它的派发时刻与强杀时刻关系
    const qAfter = await waitTaskStatus(dual.b.url, queuedTask.id, 'succeeded', 8000);
    check('排队任务在故障切换期间不丢失、最终成功', qAfter.status === 'succeeded' && qAfter.leases.length === 1);

    // ---- 严格的 3 秒故障切换测量：再次强杀 A，同时有空闲 worker 和可跑任务 ----
    step('C. 严格测量：强杀入口 A 的同时提交可跑任务，断言 3 秒内由存活入口派出');
    // 确保有空闲 worker（等上面的任务都结束）
    await waitFor(
      '所有 worker 槽位空闲',
      async () => {
        const s = (await api(dual.b.url, 'GET', '/api/stats')).json;
        return s.runningCount === 0 && s.heldQuota === 0 ? true : false;
      },
      { timeout: 8000, interval: 100 },
    );
    dual.a.hardKill();
    await dual.a.waitGone(3000);
    const killAt = Date.now();
    // 经“已死的 A”提交会失败，直接经存活 B 提交（worker 侧则是自己切到 B）
    const fast = await submitTask(dual.b.url, { name: 'three-second-dispatch', durationMs: 400 }, 1);
    const fastRun = await waitFor(
      '强杀后存活入口在 3 秒内派出可跑任务',
      async () => {
        const t = await getTask(dual.b.url, fast.id);
        return t.status === 'running' || t.status === 'succeeded' ? t : false;
      },
      { timeout: 3000, interval: 50 },
    );
    const dispatchMs = fastRun.leases[0].createdAt - killAt;
    check(`存活入口派出耗时 ${dispatchMs}ms <= 3000ms（worker 未重启、未改地址）`, dispatchMs <= 3000, `dispatchMs=${dispatchMs}`);
    const fastDone = await waitTaskStatus(dual.b.url, fast.id, 'succeeded', 8000);
    check('3 秒内派出的任务正常成功且只执行一次', fastDone.status === 'succeeded' && fastDone.leases.length === 1);
    const w3log = getLog(workers[0]) + getLog(workers[1]) + getLog(workers[2]);
    check('worker 日志记录了入口自动切换（不重启、不手动改地址）', w3log.includes('入口切换'), '未找到入口切换日志');

    // ---- D. claim 幂等：领活成功但回包丢失，换入口重试同一次领取拿回原租约 ----
    step('D. 幂等领取：模拟回包丢失，同 claimId 换入口重试应拿回仍有效的原租约');
    await dual.a.start(); // 恢复 A 在线（C 段强杀后）
    // 确定性验证：暂停全部真实 worker，由 harness 精确控制两次 claim，避免 worker 抢任务带来的竞态
    for (const w of workers) await stopProc(w);
    workers.length = 0;

    const apiTask = await submitTask(dual.a.url, { name: 'claim-replay-api', durationMs: 500 }, 1);
    const claimId = `it-replay-${Date.now()}`;

    // 第一次领取走入口 A：服务端派发并把 (claimId -> 租约) 持久化，
    // 这里在客户端侧“当作响应丢失”（不使用 c1 的内容发起执行，而是凭 claimId 重新领取）。
    const c1 = await api(dual.a.url, 'POST', '/api/claim', { workerId: 'harness-replay', concurrency: 1, claimId });
    check('首次 claim 成功领到任务并拿到 token', c1.status === 200 && c1.json?.task?.id === apiTask.id && !!c1.json?.lease?.token, `status=${c1.status}`);
    const leaseId1 = c1.json.lease.id;
    const token1 = c1.json.lease.token;
    check('首次 claim 响应标记 replay=false（确为新派发）', c1.json?.replay === false, `replay=${c1.json?.replay}`);

    // 模拟“领活成功但回包丢失，换入口重试同一次领取”：同一 workerId + 同一 claimId，打向入口 B
    const c2 = await api(dual.b.url, 'POST', '/api/claim', { workerId: 'harness-replay', concurrency: 1, claimId });
    check('换入口用同一 claimId 重试：拿回同一条仍有效的原租约（replay=true，token 不变）', c2.status === 200 && c2.json?.replay === true && c2.json?.lease?.id === leaseId1 && c2.json?.lease?.token === token1, `status=${c2.status} replay=${c2.json?.replay} lease=${c2.json?.lease?.id}`);
    check('重放响应由另一个入口 B 处理（证明幂等记录在共享状态文件中）', c2.json?.entryId === 'entry-B', `entryId=${c2.json?.entryId}`);

    // 再回 A 重放一次：多次重试始终返回同一条租约
    const c2b = await api(dual.a.url, 'POST', '/api/claim', { workerId: 'harness-replay', concurrency: 1, claimId });
    check('第三次请求（回 A、同 claimId）仍是同一条原租约', c2b.status === 200 && c2b.json?.replay === true && c2b.json?.lease?.id === leaseId1);

    const replayState = await getTask(dual.a.url, apiTask.id);
    check('幂等重放没有二次派发：任务只有 1 条租约、只开跑一次', replayState.leases.length === 1 && replayState.leases[0].id === leaseId1, `leases=${replayState.leases.length}`);
    check('重放不重复记让行：任务 yieldCount 仍为 0', replayState.yieldCount === 0, `yield=${replayState.yieldCount}`);

    // 不同 claimId 的新领取意图不能重放同一条租约（该 worker 槽位已满，应返回 204）
    const c3 = await api(dual.b.url, 'POST', '/api/claim', { workerId: 'harness-replay', concurrency: 1, claimId: `it-other-${Date.now()}` });
    check('同一 worker 槽位占满时新 claimId 领取返回 204（不会重复派发）', c3.status === 204, `status=${c3.status}`);

    // 用原租约正常交结果（fencing 不受重放影响）
    const comp = await api(dual.a.url, 'POST', `/api/leases/${leaseId1}/complete`, {
      workerId: 'harness-replay',
      token: token1,
      ok: true,
      result: { name: 'claim-replay-api', output: 'compiled claim-replay-api: replay once', durationMs: 500 },
    });
    check('原租约结果被接受、任务成功（重放的租约与首次是同一条）', comp.status === 200 && comp.json?.task?.status === 'succeeded' && comp.json?.task?.result?.attempt === 1, `status=${comp.status}`);
    // 终态后幂等记录应被清理，再用同 claimId 不会把已完成任务重新派发
    const c4 = await api(dual.b.url, 'POST', '/api/claim', { workerId: 'harness-replay', concurrency: 1, claimId });
    check('任务终态后同 claimId 不再重放（返回 204，终态任务不重派）', c4.status === 204, `status=${c4.status}`);

    // 真实 worker 重新接入双入口（后续 E/F 段继续用）
    for (const id of ['s5-w1', 's5-w2', 's5-w3']) workers.push(await startWorkerWithUrls(dual.urls, id));

    // ---- E. 两入口共享让行规则（最多两次）与队首顺序 ----
    step('E. 跨入口让行规则：队首最多两次让行，许可持久化、两入口共用');
    const A2 = await submitTask(dual.a.url, { name: 'A2-hold', durationMs: 4000 }, 2);
    await waitTaskStatus(dual.b.url, A2.id, 'running', 5000);
    const H2 = await submitTask(dual.b.url, { name: 'H2-head', durationMs: 500 }, 3); // 队首，需 3 > 剩余 2
    const L2 = await submitTask(dual.a.url, { name: 'L2-yield1', durationMs: 500 }, 1);
    await waitTaskStatus(dual.a.url, L2.id, 'running', 5000);
    let h2 = await getTask(dual.b.url, H2.id);
    check('跨入口第一次让行被持久化：H2.yieldCount=1', h2.yieldCount === 1 && h2.status === 'queued', `yield=${h2.yieldCount}`);
    const M2 = await submitTask(dual.b.url, { name: 'M2-yield2', durationMs: 500 }, 1);
    await waitTaskStatus(dual.b.url, M2.id, 'running', 5000);
    h2 = await getTask(dual.a.url, H2.id);
    check('跨入口第二次让行：H2.yieldCount=2 达到上限', h2.yieldCount === 2 && h2.status === 'queued');
    const N2 = await submitTask(dual.a.url, { name: 'N2-no-bypass', durationMs: 300 }, 2);
    await sleep(1200);
    const n2 = await getTask(dual.b.url, N2.id);
    check('让行用尽后 N2 不得绕过队首 H2（两入口共用同一让行计数）', n2.status === 'queued', `N2=${n2.status}`);
    const h2Done = await waitTaskStatus(dual.a.url, H2.id, 'succeeded', 12_000);
    check('额度释放后队首 H2 优先派发且只执行一次', h2Done.leases.length === 1 && h2Done.status === 'succeeded');
    await waitTaskStatus(dual.b.url, N2.id, 'succeeded', 8000);
    await waitTaskStatus(dual.a.url, L2.id, 'succeeded', 8000);
    await waitTaskStatus(dual.b.url, M2.id, 'succeeded', 8000);

    // ---- F. 过期但未确认退出的执行仍占额度；入口重启后已确认结果可查、终态不重派 ----
    step('F. 过期未确认仍占额度；入口重启回来结果可查、终态任务不重派');
    const doneTask = await getTask(dual.a.url, t1.id);
    const leasesBefore = doneTask.leases.length;
    // 停掉所有真实 worker，保证下面 harness 持有的租约不会被别人续租/接手
    for (const w of workers) await stopProc(w);
    workers.length = 0;
    // 同时滚动重启两个入口（先后重启），验证终态任务不重派
    await dual.a.stop();
    await sleep(300);
    await dual.a.start();
    await dual.b.stop();
    await sleep(300);
    await dual.b.start();
    await sleep(1500);
    const after = await getTask(dual.b.url, t1.id);
    check('双入口先后重启后已确认结果仍可查', after.status === 'succeeded' && /dual-online/.test(String(after.result?.output ?? '')));
    check('终态任务重启后不重派：租约数不变', after.leases.length === leasesBefore, `before=${leasesBefore} after=${after.leases.length}`);

    // 过期但未确认退出仍占额度：harness 领一个 quota=4 任务占满，不续租也不确认
    const drain = await submitTask(dual.a.url, { name: 'drain-hold', durationMs: 100 }, 4);
    const dc = await api(dual.b.url, 'POST', '/api/claim', { workerId: 'harness-drain', concurrency: 1, claimId: `drain-${Date.now()}` });
    check('harness 领到占额任务 quota=4', dc.status === 200 && dc.json?.task?.id === drain.id);
    const drainLeaseId = dc.json.lease.id;
    const drainToken = dc.json.lease.token;
    await waitFor(
      '占额租约超时变 expired（无 worker 续租）',
      async () => {
        const t = await getTask(dual.a.url, drain.id);
        return t.leases[0].status === 'expired' ? true : false;
      },
      { timeout: 12_000, interval: 150 },
    );
    let drainStats = (await api(dual.b.url, 'GET', '/api/stats')).json;
    check('过期但未确认退出：drainingQuota=4、heldQuota=4 仍占总额度', drainStats.drainingQuota === 4 && drainStats.heldQuota === 4, `draining=${drainStats.drainingQuota} held=${drainStats.heldQuota}`);
    // 此期间新任务放不进额度
    const blocked = await submitTask(dual.a.url, { name: 'blocked-by-drain', durationMs: 100 }, 4);
    await sleep(800);
    check('额度被过期未确认执行占着：新任务无法派发、保持排队', (await getTask(dual.b.url, blocked.id)).status === 'queued');
    // 重启入口 A，占额关系应从文件恢复，仍占额度
    await dual.a.stop();
    await sleep(200);
    await dual.a.start();
    drainStats = (await api(dual.a.url, 'GET', '/api/stats')).json;
    check('入口重启后过期未确认的执行仍占额度（从共享文件恢复）', drainStats.drainingQuota === 4 && drainStats.heldQuota === 4, `draining=${drainStats.drainingQuota} held=${drainStats.heldQuota}`);
    // 确认旧执行结束 -> 配额回收 -> 被堵任务派发
    const ended = await api(dual.b.url, 'POST', `/api/leases/${drainLeaseId}/ended`, {
      workerId: 'harness-drain',
      token: drainToken,
      reason: 'harness-drain-confirmed',
      signal: 'SIGKILL',
      exitCode: null,
    });
    check('结束确认被接受且占额任务重新排队', ended.status === 200 && ended.json?.requeued === true);
    drainStats = (await api(dual.a.url, 'GET', '/api/stats')).json;
    check('确认结束后配额回收 heldQuota=0', drainStats.heldQuota === 0, `held=${drainStats.heldQuota}`);
    // 重启一个真实 worker 接手：drain 与 blocked 都应完成
    const finWorker = await startWorkerWithUrls(dual.urls, 's5-finish-w');
    const blockedDone = await waitTaskStatus(dual.b.url, blocked.id, 'succeeded', 10_000);
    check('额度回收后被堵任务成功', blockedDone.status === 'succeeded');
    const drainDone = await waitTaskStatus(dual.a.url, drain.id, 'succeeded', 10_000);
    check('drain 任务结束确认重新排队后由真实 worker 接手完成（epoch2）', drainDone.status === 'succeeded' && drainDone.leases.length === 2 && drainDone.result?.attempt === 2, `leases=${drainDone.leases.length}`);
    await stopProc(finWorker);

    // ---- 配额全程不变量 ----
    const maxHeld = Math.max(...sampler.samples.map((s) => s.held), 0);
    check(`双入口全程配额不变量：${sampler.samples.length} 次采样 heldQuota 最大值 ${maxHeld} <= 4`, maxHeld <= 4, `max=${maxHeld}`);
  } catch (e) {
    check('场景 5 执行无异常', false, errText(e).split('\n').slice(0, 4).join(' | '));
    dumpLogs('场景5', [dual.a.proc, dual.b.proc, ...workers].filter(Boolean) as Proc[]);
  } finally {
    sampler.stop();
    for (const w of workers) await stopProc(w);
    await dual.stopAll();
  }
}

// ---------------------------------------------------------------- 主流程

async function main(): Promise<void> {
  const tempRoot = mkdtempSync(join(tmpdir(), 'quota-queue-it-'));
  console.log('Quota-Yield-Queue 集成测试');
  console.log(`Node ${process.version}  pid=${process.pid}  临时目录=${tempRoot}`);
  console.log(`服务端: ${SERVER_JS}`);

  const watchdog = setTimeout(() => {
    console.error('\n[WATCHDOG] 整套测试超过 150s，强制退出');
    for (const p of ALL_PROCS) killGroup(p, 'SIGKILL');
    process.exit(3);
  }, 150_000);

  try {
    await scenarioYieldAndRestart(tempRoot);
    await scenarioTakeover(tempRoot);
    await scenarioRestartActiveLease(tempRoot);
    await scenarioFencingAndCli(tempRoot);
    await scenarioDualEntryHa(tempRoot);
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
    console.log(`结果: ${passed} 通过 / ${failed} 失败，总耗时 ${elapsed.toFixed(1)}s（要求 150s 内）`);
    check('整套集成测试在 150 秒内完成', elapsed < 150, `${elapsed.toFixed(1)}s`);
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
