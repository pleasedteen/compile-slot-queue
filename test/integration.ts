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
 *
 * 全程采样 /api/stats，断言 heldQuota 永远不超过 capacity。
 * 预期总耗时 < 45s，全局看门狗 75s；结束打印可读汇总并以退出码表示成败。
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

async function getTimeline(url: string, id: string): Promise<any> {
  const r = await api(url, 'GET', `/api/tasks/${encodeURIComponent(id)}/timeline`);
  if (r.status !== 200) throw new Error(`时间线查询失败 ${id}: ${r.status}`);
  return r.json.timeline;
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

/** 从 worker 日志中提取模拟编译实际发出的 MOCK_EVENT 启停信号 */
function extractMockEvents(logText: string): Array<{ type: string; ts: number; pid?: number }> {
  const out: Array<{ type: string; ts: number; pid?: number }> = [];
  for (const line of logText.split(/\r?\n/)) {
    const idx = line.indexOf('MOCK_EVENT ');
    if (idx < 0) continue;
    try {
      const ev = JSON.parse(line.slice(idx + 'MOCK_EVENT '.length));
      if (ev && typeof ev.type === 'string' && typeof ev.ts === 'number') out.push(ev);
    } catch {
      /* 忽略无法解析的行 */
    }
  }
  return out;
}

async function scenarioTimelineEvents(root: string): Promise<void> {
  section('场景 5/5  任务时间线 CLI：派发/实际启动/实际退出/结果接收，断连补送、重启归并、乱序去重、fencing');
  const dir = join(root, 's5-timeline');
  mkdirSync(dir, { recursive: true });

  // ---------- A. 待确认展示 + 观测事件归到原租约 ----------
  const portA = await freePort();
  const envA = new ServerEnv({
    port: portA,
    dataFile: join(dir, 'stateA.json'),
    capacity: 2,
    ttl: 4000,
    heartbeat: 1000,
    reaper: 150,
  });
  let workerA: Proc | null = null;
  try {
    await envA.start();

    // A1：harness 自己领活但不启动任何编译 -> 已派发但没有实际启动证据
    const PH = await submitTask(envA.url, { name: 'phantom-task', durationMs: 300 }, 1);
    const claimPH = await api(envA.url, 'POST', '/api/claim', { workerId: 's5-harness', concurrency: 1 });
    check('harness 领取幻影任务并获得租约', claimPH.status === 200 && claimPH.json.task.id === PH.id);
    const phLeaseId = claimPH.json.lease.id as string;
    const phToken = claimPH.json.lease.token as string;

    const phTl = await getTimeline(envA.url, PH.id);
    const phL = phTl.leases[0];
    check(
      '只派发未启动：时间线有派发时间，实际启动/退出/结果接收均为 null（待确认）',
      typeof phL.dispatchedAt === 'number' &&
        phL.startedAt === null &&
        phL.exitedAt === null &&
        phL.resultAcceptedAt === null,
      JSON.stringify(phL),
    );

    const phCli = spawnSync(
      process.execPath,
      [CLI_JS, 'timeline', PH.id],
      { cwd: ROOT, env: { ...process.env, QUEUE_URL: envA.url, NODE_NO_WARNINGS: '1' }, encoding: 'utf8', timeout: 10_000 },
    );
    check(
      'CLI timeline 对未启动任务显示“待确认”',
      phCli.status === 0 && phCli.stdout.includes('待确认') && phCli.stdout.includes(PH.id) && phCli.stdout.includes('派发时间'),
      phCli.stdout.slice(0, 300),
    );

    // 补上一条实际启动观测后，启动时间不再是待确认，退出仍待确认
    const obs = await api(envA.url, 'POST', `/api/leases/${phLeaseId}/events`, {
      workerId: 's5-harness',
      token: phToken,
      type: 'compile-started',
      occurredAt: Date.now(),
      detail: { note: 'harness-simulated-start' },
    });
    check('compile-started 观测被接收', obs.status === 200 && obs.json.duplicate === false, `status=${obs.status}`);
    const phTl2 = await getTimeline(envA.url, PH.id);
    check(
      '补观测后实际启动有时间、实际退出仍待确认',
      typeof phTl2.leases[0].startedAt === 'number' && phTl2.leases[0].exitedAt === null,
    );
    const badType = await api(envA.url, 'POST', `/api/leases/${phLeaseId}/events`, {
      workerId: 's5-harness',
      token: phToken,
      type: 'not-a-real-event',
      occurredAt: Date.now(),
    });
    check('非法观测类型返回 400', badType.status === 400, `status=${badType.status}`);
    const badTok = await api(envA.url, 'POST', `/api/leases/${phLeaseId}/events`, {
      workerId: 's5-harness',
      token: 'nope',
      type: 'compile-exited',
      occurredAt: Date.now(),
    });
    check('观测接口同样受租约令牌保护（错令牌 403）', badTok.status === 403, `status=${badTok.status}`);

    // 结束这个租约，释放任务给真实 worker 跑完
    const endPH = await api(envA.url, 'POST', `/api/leases/${phLeaseId}/ended`, {
      workerId: 's5-harness',
      token: phToken,
      reason: 'harness-give-up',
      exitCode: null,
    });
    check('幻影租约结束确认被接受并重新排队', endPH.status === 200 && endPH.json.requeued === true);

    // A2：真实 worker（verbose 以便从日志核对模拟编译的启停信号）跑完，检查完整时间线
    workerA = await startWorker(envA, 's5-w1', ['--verbose']);
    const phDone = await waitTaskStatus(envA.url, PH.id, 'succeeded', 10_000);
    check('幻影任务经真实 worker epoch2 成功', phDone.leases.length === 2 && phDone.result?.attempt === 2);

    const tlDone = await getTimeline(envA.url, PH.id);
    check('时间线按纪元给出 2 条租约', tlDone.leases.length === 2, `leases=${tlDone.leases.length}`);
    const ep2 = tlDone.leases.find((l: any) => l.epoch === 2);
    check(
      'epoch2 四个时间点齐全：派发 < 实际启动 < 实际退出 < 结果接收',
      typeof ep2.dispatchedAt === 'number' &&
        typeof ep2.startedAt === 'number' &&
        typeof ep2.exitedAt === 'number' &&
        typeof ep2.resultAcceptedAt === 'number' &&
        ep2.dispatchedAt <= ep2.startedAt &&
        ep2.startedAt <= ep2.exitedAt &&
        ep2.exitedAt <= ep2.resultAcceptedAt,
      JSON.stringify({ d: ep2.dispatchedAt, s: ep2.startedAt, e: ep2.exitedAt, r: ep2.resultAcceptedAt }),
    );

    // 用模拟编译“实际发出的启停信号”核对展示时间（容差 1.5s，覆盖日志/管道延迟）
    const mockEvs = extractMockEvents(getLog(workerA));
    const mockStart = mockEvs.find((e) => e.type === 'compile-started');
    const mockStop = mockEvs.filter((e) => e.type === 'compile-stopping').pop();
    check(
      '模拟编译确实发出启动信号，且时间线启动时间与信号时间吻合',
      !!mockStart && Math.abs((ep2.startedAt as number) - mockStart.ts) < 1500,
      `mock=${mockStart?.ts} tl=${ep2.startedAt}`,
    );
    check(
      '模拟编译确实发出停止信号，且时间线退出时间与信号时间吻合',
      !!mockStop && Math.abs((ep2.exitedAt as number) - mockStop.ts) < 1500,
      `mock=${mockStop?.ts} tl=${ep2.exitedAt}`,
    );

    const allIdsA = tlDone.events.map((e: any) => e.id);
    check('每个实际事件只显示一次：事件 id 全局唯一', new Set(allIdsA).size === allIdsA.length, `n=${allIdsA.length}`);

    const cliTl = spawnSync(
      process.execPath,
      [CLI_JS, 'timeline', PH.id, '--json'],
      { cwd: ROOT, env: { ...process.env, QUEUE_URL: envA.url, NODE_NO_WARNINGS: '1' }, encoding: 'utf8', timeout: 10_000 },
    );
    let cliTlJson: any = null;
    try {
      cliTlJson = JSON.parse(cliTl.stdout);
    } catch {
      /* 断言会失败 */
    }
    check('CLI timeline --json 输出结构化时间线（两纪元、四时间点）', cliTlJson?.leases?.length === 2 && typeof cliTlJson.leases[1].resultAcceptedAt === 'number', cliTl.stdout.slice(0, 200));
    const cliTlText = spawnSync(
      process.execPath,
      [CLI_JS, 'timeline', PH.id],
      { cwd: ROOT, env: { ...process.env, QUEUE_URL: envA.url, NODE_NO_WARNINGS: '1' }, encoding: 'utf8', timeout: 10_000 },
    );
    check(
      'CLI timeline 文本含四个时间行与事件明细',
      cliTlText.status === 0 &&
        cliTlText.stdout.includes('派发时间') &&
        cliTlText.stdout.includes('实际启动') &&
        cliTlText.stdout.includes('实际退出') &&
        cliTlText.stdout.includes('结果接收') &&
        cliTlText.stdout.includes('事件明细'),
      cliTlText.stdout.slice(0, 300),
    );
  } catch (e) {
    check('场景 5A 执行无异常', false, errText(e).split('\n').slice(0, 4).join(' | '));
    dumpLogs('场景5A', [envA.proc, workerA].filter(Boolean) as Proc[]);
  } finally {
    if (workerA) await stopProc(workerA);
    await envA.stop();
  }

  // ---------- B. 断连期间编译/结果照常，恢复后 2s 内补齐时间线 ----------
  const portB = await freePort();
  const envB = new ServerEnv({
    port: portB,
    dataFile: join(dir, 'stateB.json'),
    capacity: 2,
    ttl: 6000,
    heartbeat: 800,
    reaper: 150,
  });
  let workerB: Proc | null = null;
  try {
    await envB.start();
    workerB = await startWorker(envB, 's5-w2', ['--verbose']);
    // 编译 1.8s：约 0.3s 启动后立刻断连 1.4s，编译在断连窗口内自然退出
    const DC = await submitTask(
      envB.url,
      { name: 'disconnect-compile', durationMs: 1800, memoryMb: 256 },
      1,
    );
    await waitTaskStatus(envB.url, DC.id, 'running', 5000);
    // 等启动观测送达（正常连通时即刻发出）
    await waitFor(
      '断连前 compile-started 已在时间线',
      async () => (await getTimeline(envB.url, DC.id)).leases[0]?.startedAt !== null,
      { timeout: 4000, interval: 80 },
    );
    await sleep(250);

    step('停止队列服务 ~1.7s（worker 与编译持续运行，1.8s 编译将在断连窗口内退出，事件本地暂存）');
    const stopAt = Date.now();
    await envB.stop();
    await sleep(1700);
    await envB.start();
    // 以“健康检查首次成功”作为恢复连通的基准，避免把进程拉起耗时计入补送 SLA
    await waitFor('服务恢复健康', async () => (await api(envB.url, 'GET', '/health')).status === 200, {
      timeout: 8000,
      interval: 50,
    });
    const backAt = Date.now();
    step(`队列服务恢复连通，断连窗口 ${backAt - stopAt}ms`);

    const doneDC = await waitTaskStatus(envB.url, DC.id, 'succeeded', 12_000);
    const tlDC = await getTimeline(envB.url, DC.id);
    check('断连期间编译与结果提交照常完成，任务成功且仅 1 个纪元', doneDC.status === 'succeeded' && tlDC.leases.length === 1);
    const lDC = tlDC.leases[0];

    // 2 秒 SLA：从恢复连通到四类事件全部补齐
    const filledAt = await waitFor(
      '恢复后时间线四类事件补齐',
      async () => {
        const tl = await getTimeline(envB.url, DC.id);
        const l = tl.leases[0];
        return l.startedAt !== null && l.exitedAt !== null && l.resultAcceptedAt !== null && typeof l.dispatchedAt === 'number'
          ? Date.now()
          : false;
      },
      { timeout: 5000, interval: 50 },
    );
    const backfillMs = filledAt - backAt;
    check(`断连期间事件在恢复后 2 秒内补到时间线（实测 ${backfillMs}ms）`, backfillMs < 2000, `${backfillMs}ms`);

    check(
      '补送事件归属原租约 epoch1（重启不新建租约、不改归属）',
      tlDC.events.every((e: any) => e.leaseId === lDC.leaseId && e.epoch === 1),
      `leaseId=${lDC.leaseId}`,
    );
    const idsDC = tlDC.events.map((e: any) => e.id);
    check('补送后每个实际事件仍只出现一次（无重复）', new Set(idsDC).size === idsDC.length && idsDC.length >= 4, `n=${idsDC.length}`);
    check(
      '乱序还原：按发生时间排序为 派发 -> 启动 -> 退出 -> 结果接收',
      lDC.dispatchedAt <= lDC.startedAt &&
        lDC.startedAt <= lDC.exitedAt &&
        lDC.exitedAt <= lDC.resultAcceptedAt,
    );
    // 用 worker 日志里模拟编译实际发出的停止信号时间，确定退出确实发生在断连窗口内；
    // 而该事件的服务端记录时间在恢复之后 -> 晚到观测被正确补录
    const dcMockEvs = extractMockEvents(getLog(workerB));
    const dcStopSignal = dcMockEvs.filter((e) => e.type === 'compile-stopping').pop();
    const exitedEv = tlDC.events.find((e: any) => e.type === 'compile-exited');
    check(
      'compile-exited 为断连期间发生、恢复后才记录的晚到观测（以模拟信号时间为准）',
      !!dcStopSignal &&
        dcStopSignal.ts >= stopAt - 300 &&
        dcStopSignal.ts <= backAt + 200 &&
        Math.abs(exitedEv.occurredAt - dcStopSignal.ts) < 1500 &&
        exitedEv.recordedAt >= backAt - 500,
      `signal=${dcStopSignal?.ts} occurred=${exitedEv.occurredAt} recorded=${exitedEv.recordedAt} window=[${stopAt},${backAt}]`,
    );

    // 再重启一次：事件持久化，重启后仍在、仍唯一
    await envB.restart();
    const tlDC2 = await getTimeline(envB.url, DC.id);
    const idsDC2 = tlDC2.events.map((e: any) => e.id);
    check('队列服务再次重启后时间线事件完整保留且不重复', idsDC2.length === idsDC.length && new Set(idsDC2).size === idsDC2.length);
  } catch (e) {
    check('场景 5B 执行无异常', false, errText(e).split('\n').slice(0, 4).join(' | '));
    dumpLogs('场景5B', [envB.proc, workerB].filter(Boolean) as Proc[]);
  } finally {
    if (workerB) await stopProc(workerB);
    await envB.stop();
  }

  // ---------- C. 乱序/重送去重、迟到观测不接收结果、不提前释放额度 ----------
  const portC = await freePort();
  const envC = new ServerEnv({
    port: portC,
    dataFile: join(dir, 'stateC.json'),
    capacity: 1,
    ttl: 1500,
    heartbeat: 450,
    reaper: 100,
    killGrace: 300,
  });
  let workerC: Proc | null = null;
  try {
    await envC.start();
    const FX = await submitTask(envC.url, { name: 'fence-obs-task', durationMs: 100 }, 1);
    const claim = await api(envC.url, 'POST', '/api/claim', { workerId: 's5-fencer', concurrency: 1 });
    check('harness 领取 fence 观测任务', claim.status === 200 && claim.json.task.id === FX.id);
    const leaseId = claim.json.lease.id as string;
    const token = claim.json.lease.token as string;

    // 乱序：先发“退出”再发“启动”
    const exitTs = Date.now();
    const startTs = exitTs - 50;
    const r1 = await api(envC.url, 'POST', `/api/leases/${leaseId}/events`, {
      workerId: 's5-fencer', token, type: 'compile-exited', occurredAt: exitTs,
    });
    const r2 = await api(envC.url, 'POST', `/api/leases/${leaseId}/events`, {
      workerId: 's5-fencer', token, type: 'compile-started', occurredAt: startTs,
    });
    check('乱序到达的两个观测都被接收', r1.status === 200 && r2.status === 200, `${r1.status}/${r2.status}`);
    const tlFx = await getTimeline(envC.url, FX.id);
    const lFx = tlFx.leases[0];
    check('乱序到达仍归到原租约，且展示按发生时间还原（启动早于退出）', lFx.startedAt === startTs && lFx.exitedAt === exitTs, JSON.stringify({ s: lFx.startedAt, e: lFx.exitedAt }));

    // 重送：同样事件再来一次（模拟重启后重发），必须幂等、只显示一次
    const dup1 = await api(envC.url, 'POST', `/api/leases/${leaseId}/events`, {
      workerId: 's5-fencer', token, type: 'compile-exited', occurredAt: exitTs + 9999,
    });
    const dup2 = await api(envC.url, 'POST', `/api/leases/${leaseId}/events`, {
      workerId: 's5-fencer', token, type: 'compile-started', occurredAt: startTs + 9999,
    });
    check('重送事件返回 duplicate=true 且不新增记录', dup1.json.duplicate === true && dup2.json.duplicate === true);
    const tlFx2 = await getTimeline(envC.url, FX.id);
    check('重送后时间不变、每个实际事件仍只有一条', tlFx2.leases[0].startedAt === startTs && tlFx2.leases[0].exitedAt === exitTs && tlFx2.events.length === tlFx.events.length);

    // 等租约过期
    await waitFor(
      'fence 租约过期',
      async () => (await getTask(envC.url, FX.id)).leases.find((x: any) => x.id === leaseId)?.status === 'expired',
      { timeout: 4000, interval: 60 },
    );
    // 过期后再补一条“迟到的观测”：必须能记录，但不能改变任何状态/额度
    const late = await api(envC.url, 'POST', `/api/leases/${leaseId}/events`, {
      workerId: 's5-fencer', token, type: 'compile-exited', occurredAt: exitTs, detail: { late: true },
    });
    check('过期租约的迟到观测仍被幂等记录（不报错）', late.status === 200);
    let st = (await api(envC.url, 'GET', '/api/stats')).json;
    check('迟到观测不提前释放额度：expired 租约仍占满 capacity=1（draining=1, held=1）', st.drainingQuota === 1 && st.heldQuota === 1, `draining=${st.drainingQuota} held=${st.heldQuota}`);

    // 迟到的结果绝不能被接收
    const stale = await api(envC.url, 'POST', `/api/leases/${leaseId}/complete`, {
      workerId: 's5-fencer', token, ok: true, result: { output: 'late result' },
    });
    check('迟到的过期结果被拒绝 409', stale.status === 409, `status=${stale.status}`);
    const tlFx3 = await getTimeline(envC.url, FX.id);
    check('时间线记录 result-rejected 且仍无 result-accepted', tlFx3.leases[0].resultRejectedAt !== null && tlFx3.leases[0].resultAcceptedAt === null);
    st = (await api(envC.url, 'GET', '/api/stats')).json;
    check('结果被拒后额度依旧未释放（必须等 ended 确认）', st.heldQuota === 1 && st.drainingQuota === 1, `held=${st.heldQuota}`);

    // 结束确认后额度才回收、任务重新排队
    const ended = await api(envC.url, 'POST', `/api/leases/${leaseId}/ended`, {
      workerId: 's5-fencer', token, reason: 'fenced-exit', signal: 'SIGKILL', exitCode: null,
    });
    check('ended 确认后任务重新排队', ended.status === 200 && ended.json.requeued === true);
    st = (await api(envC.url, 'GET', '/api/stats')).json;
    check('只有 ended 才释放额度：heldQuota 回到 0', st.heldQuota === 0, `held=${st.heldQuota}`);

    // 重启后再验证一次事件归属与唯一性（跨重启重放场景）
    await envC.restart();
    const tlFx4 = await getTimeline(envC.url, FX.id);
    const idsC = tlFx4.events.map((e: any) => e.id);
    check('重启后 fence 任务时间线全部事件仍唯一且仍归属原 epoch1 租约', new Set(idsC).size === idsC.length && tlFx4.events.every((e: any) => e.leaseId === leaseId && e.epoch === 1));

    workerC = await startWorker(envC, 's5-w3', ['--verbose']);
    const fxDone = await waitTaskStatus(envC.url, FX.id, 'succeeded', 10_000);
    check('fence 任务由真实 worker epoch2 完成', fxDone.leases.length === 2 && fxDone.result?.attempt === 2);
    const tlFinal = await getTimeline(envC.url, FX.id);
    const allIds = tlFinal.events.map((e: any) => e.id);
    check('两个纪元的全部事件全局唯一、无重复', new Set(allIds).size === allIds.length, `n=${allIds.length}`);
    check('epoch1 保留 rejected 记录、epoch2 有 accepted 记录', tlFinal.leases[0].resultRejectedAt !== null && tlFinal.leases[1].resultAcceptedAt !== null);

    const cliText = spawnSync(
      process.execPath,
      [CLI_JS, 'timeline', FX.id],
      { cwd: ROOT, env: { ...process.env, QUEUE_URL: envC.url, NODE_NO_WARNINGS: '1' }, encoding: 'utf8', timeout: 10_000 },
    );
    check(
      'CLI timeline 展示两个纪元：#1 结果被拒（未接收）、#2 完整四时间点无待确认',
      cliText.status === 0 &&
        cliText.stdout.includes('#1') &&
        cliText.stdout.includes('#2') &&
        cliText.stdout.includes('结果被拒') &&
        cliText.stdout.includes('结果接收'),
      cliText.stdout.slice(0, 500),
    );
    // epoch1 的结果是被拒而非接收，故其“结果接收”显示待确认是正确语义；
    // 真正完成的 epoch2 不应再有任何待确认
    const epoch2Section = cliText.stdout.split('执行纪元 #2')[1] ?? '';
    check('成功的 epoch2 时间线四个时间点全部有证据、无待确认', !epoch2Section.includes('待确认') && epoch2Section.includes('结果接收'), epoch2Section.slice(0, 300));
  } catch (e) {
    check('场景 5C 执行无异常', false, errText(e).split('\n').slice(0, 4).join(' | '));
    dumpLogs('场景5C', [envC.proc, workerC].filter(Boolean) as Proc[]);
  } finally {
    if (workerC) await stopProc(workerC);
    await envC.stop();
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
    await scenarioTimelineEvents(tempRoot);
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
