/**
 * 独立工作进程。
 *
 * 职责：
 *  - 轮询队列服务 /api/claim 领活（拉取式，多个 worker 天然竞争同一队列）；
 *  - 每个任务用子进程运行 dist/src/mock-compile.js（真实进程，可被信号结束）；
 *  - 启动编译前先做迟到预检：租约剩余有效期不足安全余量的领活响应一律丢弃
 *   （迟到的旧许可不得启动编译），并主动 /ended 让服务端立刻回收；
 *  - 拉起子进程后立即 /started 登记编译 PID（服务端孤儿回收的依据）；
 *    登记被拒（租约已失效）或到期前登记不上，都必须立刻杀掉该编译；
 *  - 按服务端建议间隔续租；网络不通（如队列服务重启）时只重试、不杀任务，
 *    只有收到 409/403/404（租约失效/被 fencing）才停止执行；
 *  - 轮询控制消息，收到 cancel-lease 后结束子进程：SIGTERM -> 宽限 -> SIGKILL，
 *    等子进程真正 exit 后调用 /leases/:id/ended 确认结束，服务端才回收配额；
 *  - 子进程自然结束后解析 MOCK_RESULT，携带当次租约 token 提交结果；
 *    若结果被拒（租约已超时/被接手），改走 ended 确认以释放配额。
 *
 * 启动：
 *   node dist/src/worker.js --server http://127.0.0.1:4100 --id worker-1
 *   可在多个终端重复启动，各自有独立 workerId。
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { appendFileSync } from 'node:fs';
import { join } from 'node:path';
import { loadWorkerConfig, type WorkerConfig } from './config';
import { errText, sleep } from './util';
import type { CompileInput, TaskResult } from './types';

interface ClaimLease {
  id: string;
  epoch: number;
  workerId: string;
  token: string;
  expiresAt: number;
  ttlMs: number;
}

interface ClaimResponse {
  task: {
    id: string;
    seq: number;
    quota: number;
    input: CompileInput;
  };
  lease: ClaimLease;
  heartbeatMs: number;
  yielded: boolean;
  headId?: string;
  headYieldCount?: number;
}

interface Execution {
  taskId: string;
  leaseId: string;
  token: string;
  epoch: number;
  /** 租约绝对过期时间（来自 claim 响应，本地预检用） */
  leaseExpiresAt: number;
  input: CompileInput;
  child: ChildProcess;
  startedAt: number;
  /** 编译 PID 是否已成功登记到服务端（/started 闸门） */
  startedRegistered: boolean;
  stdout: string;
  stderr: string;
  abortRequested: boolean;
  abortReason?: string;
  deliveryStarted: boolean;
  renewing: boolean;
  renewTimer?: NodeJS.Timeout;
  killGraceTimer?: NodeJS.Timeout;
}

const MOCK_SCRIPT = join(__dirname, 'mock-compile.js');
const OUTPUT_CAP = 64 * 1024;
/**
 * 测试/观测钩子：设置后，worker 把每个编译子进程的退出事件以 JSON 行追加到该文件
 * （mock-compile 自己也会写 start/exit 事件）。该文件位于队列账本（状态文件）之外，
 * 集成测试用它独立验证新旧编译的实际启停顺序。
 */
const EVENT_LOG = process.env.MOCK_EVENT_LOG;

function appendEvent(entry: Record<string, unknown>): void {
  if (!EVENT_LOG) return;
  try {
    appendFileSync(EVENT_LOG, `${JSON.stringify(entry)}\n`);
  } catch {
    /* 观测通道失败不影响主流程 */
  }
}

async function main(): Promise<void> {
  const cfg = loadWorkerConfig();
  const log = (msg: string) => console.log(`[worker ${cfg.workerId}] ${msg}`);
  const active = new Map<string, Execution>();
  let stopping = false;
  let tickBusy = false;
  // 一次性测试钩子：延迟处理下一次领活响应（模拟响应迟到/丢失后补投）
  let claimResponseDelayMs = cfg.claimResponseDelayMs;

  log(
    `启动 server=${cfg.serverUrl} concurrency=${cfg.concurrency} poll=${cfg.pollMs}ms killGrace=${cfg.killGraceMs}ms mock=${MOCK_SCRIPT}`,
  );

  async function httpCall(
    method: string,
    path: string,
    body?: unknown,
    timeoutMs = 5000,
  ): Promise<{ status: number; json: any }> {
    const res = await fetch(`${cfg.serverUrl}${path}`, {
      method,
      headers: body !== undefined ? { 'Content-Type': 'application/json' } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(timeoutMs),
    });
    let json: any = null;
    try {
      json = await res.json();
    } catch {
      /* 204 或非 JSON */
    }
    return { status: res.status, json };
  }

  /** 终态上报：网络错误/5xx 无限重试到约 30s，保证服务重启恢复后能送达 */
  async function postTerminal(path: string, body: unknown): Promise<{ status: number; json: any }> {
    for (let attempt = 1; attempt <= 60; attempt += 1) {
      try {
        const r = await httpCall('POST', path, body, 5000);
        if (r.status < 500) return r;
        log(`终态上报收到 ${r.status}，第 ${attempt} 次重试`);
      } catch (e) {
        if (attempt === 1 || attempt % 5 === 0) {
          log(`终态上报网络失败（${errText(e)}），继续重试以等待队列服务恢复`);
        }
      }
      await sleep(500);
    }
    throw new Error(`终态上报持续失败: ${path}`);
  }

  function appendCap(prev: string, chunk: Buffer): string {
    const next = prev + chunk.toString('utf8');
    return next.length > OUTPUT_CAP ? next.slice(next.length - OUTPUT_CAP) : next;
  }

  function parseMockResult(stdout: string): { ok: boolean; result?: TaskResult; error?: string } | null {
    const lines = stdout.split(/\r?\n/).filter((l) => l.startsWith('MOCK_RESULT '));
    if (lines.length === 0) return null;
    try {
      const parsed = JSON.parse(lines[lines.length - 1].slice('MOCK_RESULT '.length));
      return parsed as { ok: boolean; result?: TaskResult; error?: string };
    } catch {
      return null;
    }
  }

  function startExecution(claim: ClaimResponse): void {
    const { task, lease } = claim;

    // 迟到的领活响应（例如被补投的旧许可）：租约剩余有效期已不足安全余量，
    // 说明服务端很可能已判定超时甚至回收。绝不启动编译，改为立刻用当次 token
    // 主动确认结束，让服务端马上回收占用、任务尽快被重新派发。
    const remainMs = lease.expiresAt - Date.now();
    if (remainMs <= cfg.startSafetyMs) {
      log(
        `领活响应迟到：任务 ${task.id} 租约 ${lease.id} 仅剩 ${remainMs}ms 有效期（安全余量 ${cfg.startSafetyMs}ms），` +
          `不启动编译，主动确认结束以释放占用`,
      );
      void postTerminal(`/api/leases/${encodeURIComponent(lease.id)}/ended`, {
        workerId: cfg.workerId,
        token: lease.token,
        reason: 'claim-response-too-late',
        note: `worker 在剩余 ${remainMs}ms 时收到迟到的领活响应，未启动编译`,
      })
        .then((r) => log(`迟到许可的结束确认已送达 lease=${lease.id} status=${r.status}`))
        .catch((e) => log(`迟到许可的结束确认失败 lease=${lease.id}: ${errText(e)}`));
      return;
    }

    const input = task.input ?? {};
    const child = spawn(process.execPath, [MOCK_SCRIPT], {
      cwd: __dirname,
      env: {
        ...process.env,
        TASK_INPUT: JSON.stringify(input),
        MOCK_ATTEMPT: String(lease.epoch),
        MOCK_TASK_ID: task.id,
        MOCK_LEASE_ID: lease.id,
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    });

    const ex: Execution = {
      taskId: task.id,
      leaseId: lease.id,
      token: lease.token,
      epoch: lease.epoch,
      leaseExpiresAt: lease.expiresAt,
      input,
      child,
      startedAt: Date.now(),
      startedRegistered: false,
      stdout: '',
      stderr: '',
      abortRequested: false,
      deliveryStarted: false,
      renewing: false,
    };
    active.set(lease.id, ex);

    child.stdout?.on('data', (chunk: Buffer) => {
      ex.stdout = appendCap(ex.stdout, chunk);
      if (cfg.verbose) process.stdout.write(`[mock ${task.id}#${lease.epoch}] ${chunk}`);
    });
    child.stderr?.on('data', (chunk: Buffer) => {
      ex.stderr = appendCap(ex.stderr, chunk);
      if (cfg.verbose) process.stderr.write(`[mock ${task.id}#${lease.epoch}] ${chunk}`);
    });
    child.on('error', (e) => {
      log(`子进程启动失败 task=${task.id}: ${errText(e)}`);
    });
    child.on('close', (code, signal) => {
      // 账本之外的独立观测：编译进程真实退出（含被 SIGKILL，mock 自己写不了）
      appendEvent({
        t: Date.now(),
        src: 'worker',
        event: 'exit',
        workerId: cfg.workerId,
        taskId: ex.taskId,
        epoch: ex.epoch,
        pid: ex.child.pid,
        code,
        signal,
      });
      void handleChildClose(ex, code, signal);
    });

    const hb = Math.max(200, claim.heartbeatMs || Math.floor(lease.ttlMs / 3));
    ex.renewTimer = setInterval(() => {
      void renewOnce(ex, hb);
    }, hb);
    ex.renewTimer.unref();

    const stallMs = Number(input.stallHeartbeatMs ?? 0);
    log(
      `领取任务 ${task.id} seq=${task.seq} quota=${task.quota} epoch=${lease.epoch} pid=${child.pid} ttl=${lease.ttlMs}ms hb=${hb}ms` +
        (claim.yielded ? ` （队首 ${claim.headId} 让行，其已用 ${claim.headYieldCount} 次许可）` : '') +
        (stallMs > 0 ? ` （测试钩子：暂停续租 ${stallMs}ms）` : ''),
    );

    // /started 闸门：把编译 PID 登记到服务端。登记不上（租约被 fencing /
    // 网络持续到租约临近到期都不通）就必须杀掉这个编译 —— 服务端只按
    // “登记过的 PID”判定旧编译是否还在跑，未登记的编译不得存活到租约到期后。
    void registerStarted(ex);
  }

  /** 把编译子进程 PID 登记到服务端；失败按 fencing 处理并结束该编译 */
  async function registerStarted(ex: Execution): Promise<void> {
    const deadline = ex.leaseExpiresAt - Math.max(300, cfg.startSafetyMs);
    for (let attempt = 1; ; attempt += 1) {
      if (stopping || ex.abortRequested || ex.deliveryStarted) return;
      try {
        const r = await httpCall('POST', `/api/leases/${encodeURIComponent(ex.leaseId)}/started`, {
          workerId: cfg.workerId,
          token: ex.token,
          compilePid: ex.child.pid,
          workerPid: process.pid,
        });
        if (r.status === 200) {
          ex.startedRegistered = true;
          if (cfg.verbose) log(`编译启动已登记 task=${ex.taskId} lease=${ex.leaseId} pid=${ex.child.pid}`);
          return;
        }
        const code = r.json?.error?.code ?? `HTTP_${r.status}`;
        if (r.status === 409 || r.status === 403 || r.status === 404) {
          // 租约已失效/被回收/被接手：这个许可不再有效，刚启动的编译必须立刻结束
          log(`编译启动登记被拒（${code}）task=${ex.taskId} lease=${ex.leaseId}，立即结束该编译`);
          abortExecution(ex, `started-rejected-${code}`);
          return;
        }
        log(`编译启动登记异常 status=${r.status} code=${code}，第 ${attempt} 次重试`);
      } catch (e) {
        if (attempt === 1 || attempt % 5 === 0) {
          log(`编译启动登记网络失败（${errText(e)}），继续重试`);
        }
      }
      if (Date.now() > deadline) {
        // 租约临近到期仍登记不上：服务端将把本租约判超时，而未登记的编译
        // 不允许活过租约到期（否则服务端回收时无法确认它是否退出）
        log(`编译启动登记在租约到期前未完成 task=${ex.taskId}，按闸门结束该编译`);
        abortExecution(ex, 'started-registration-timeout');
        return;
      }
      await sleep(150);
    }
  }

  async function renewOnce(ex: Execution, hbMs: number): Promise<void> {
    if (stopping || ex.abortRequested || ex.deliveryStarted || ex.renewing) return;
    const stallMs = Number(ex.input.stallHeartbeatMs ?? 0);
    if (stallMs > 0 && Date.now() - ex.startedAt < stallMs) return; // 模拟无法续租
    ex.renewing = true;
    try {
      const r = await httpCall('POST', `/api/leases/${encodeURIComponent(ex.leaseId)}/renew`, {
        workerId: cfg.workerId,
        token: ex.token,
      });
      if (r.status === 200) {
        if (cfg.verbose) log(`续租成功 ${ex.taskId} epoch=${ex.epoch} expiresAt=${r.json.expiresAt}`);
        return;
      }
      const code = r.json?.error?.code ?? `HTTP_${r.status}`;
      if (r.status === 409 || r.status === 403 || r.status === 404) {
        log(`租约 ${ex.leaseId} 续租被拒（${code}），立即结束本次执行`);
        abortExecution(ex, `lease-fence-${code}`);
      } else {
        log(`续租异常 status=${r.status} code=${code}，下轮重试`);
      }
    } catch (e) {
      // 队列服务重启/网络抖动：租约绝对过期时间内执行可以继续，只重试
      log(`续租请求失败（${errText(e)}），执行继续，下个间隔重试`);
    } finally {
      ex.renewing = false;
    }
    void hbMs;
  }

  /** 通知子进程结束并等待其真正退出（由 close 事件完成确认上报） */
  function abortExecution(ex: Execution, reason: string): void {
    if (ex.abortRequested || ex.deliveryStarted) return;
    ex.abortRequested = true;
    ex.abortReason = reason;
    if (ex.renewTimer) clearInterval(ex.renewTimer);
    log(`结束执行 task=${ex.taskId} lease=${ex.leaseId} 原因=${reason} -> 向 pid=${ex.child.pid} 发 SIGTERM`);
    try {
      ex.child.kill('SIGTERM');
    } catch (e) {
      log(`SIGTERM 失败: ${errText(e)}`);
    }
    ex.killGraceTimer = setTimeout(() => {
      if (ex.deliveryStarted) return;
      try {
        if (ex.child.exitCode === null) {
          log(`SIGTERM 后 ${cfg.killGraceMs}ms 仍未退出，对 pid=${ex.child.pid} 发 SIGKILL`);
          ex.child.kill('SIGKILL');
        }
      } catch (e) {
        log(`SIGKILL 失败: ${errText(e)}`);
      }
    }, cfg.killGraceMs);
    ex.killGraceTimer.unref();
  }

  async function handleChildClose(ex: Execution, code: number | null, signal: NodeJS.Signals | null): Promise<void> {
    if (ex.deliveryStarted) return;
    ex.deliveryStarted = true;
    if (ex.renewTimer) clearInterval(ex.renewTimer);
    if (ex.killGraceTimer) clearTimeout(ex.killGraceTimer);

    const tail = (ex.stderr || ex.stdout).replace(/\s+/g, ' ').slice(-2000);

    if (ex.abortRequested) {
      log(
        `旧执行已结束 task=${ex.taskId} pid=${ex.child.pid} code=${code} signal=${signal}（abort=${ex.abortReason}）` +
          (tail ? ` 子进程输出尾部: ${tail}` : ''),
      );
      await deliverEnded(ex, {
        reason: ex.abortReason ?? 'worker-abort',
        signal: signal ?? (code === null ? 'SIGKILL' : undefined),
        exitCode: code,
        note: tail.slice(-1000),
      });
      active.delete(ex.leaseId);
      // 测试/运维钩子：该任务输入要求旧 worker 在确认结束后退出，
      // 以便由全新的工作进程接手（模拟旧执行方整体下线）。
      if (ex.input.workerExitAfterEnded === true) {
        log('workerExitAfterEnded=true：旧 worker 已完成结束确认，自行退出');
        process.exit(0);
      }
      return;
    }

    // 自然退出：解析模拟编译结果并提交
    const mock = parseMockResult(ex.stdout);
    let ok = false;
    let result: TaskResult | undefined;
    let error: string | undefined;
    if (code === 0 && mock && mock.ok) {
      ok = true;
      result = mock.result ?? {
        attempt: ex.epoch,
        output: `mock compile finished (${ex.taskId})`,
        durationMs: Date.now() - ex.startedAt,
        childPid: ex.child.pid,
      };
      if (result.attempt === undefined) result.attempt = ex.epoch;
    } else if (mock && !mock.ok) {
      error = mock.error ?? `mock compile reported failure`;
    } else {
      error =
        ex.stderr.trim().slice(-300) ||
        (tail ? `compile exited code=${code} signal=${signal}; ${tail}` : `compile 异常退出 code=${code} signal=${signal}`);
    }

    try {
      const r = await postTerminal(`/api/leases/${encodeURIComponent(ex.leaseId)}/complete`, {
        workerId: cfg.workerId,
        token: ex.token,
        ok,
        result,
        error,
      });
      if (r.status === 200) {
        log(`结果已接受 task=${ex.taskId} -> ${ok ? 'succeeded' : 'failed'} epoch=${ex.epoch}`);
      } else if (r.status === 409 || r.status === 403 || r.status === 404) {
        const code2 = r.json?.error?.code ?? `HTTP_${r.status}`;
        log(`结果被拒绝 task=${ex.taskId}（${code2}，租约已失效）；改为确认执行结束以回收配额`);
        await deliverEnded(ex, {
          reason: `complete-rejected-${code2}`,
          signal: signal ?? undefined,
          exitCode: code,
          note: tail,
        });
      } else {
        log(`结果提交异常 status=${r.status}：${JSON.stringify(r.json).slice(0, 300)}`);
        await deliverEnded(ex, { reason: `complete-http-${r.status}`, signal: signal ?? undefined, exitCode: code, note: tail });
      }
    } catch (e) {
      log(`结果提交彻底失败 task=${ex.taskId}: ${errText(e)}；尝试结束确认`);
      await deliverEnded(ex, { reason: 'complete-network-failure', signal: signal ?? undefined, exitCode: code, note: tail });
    } finally {
      active.delete(ex.leaseId);
    }
  }

  async function deliverEnded(
    ex: Execution,
    info: { reason: string; signal?: string; exitCode?: number | null; note?: string },
  ): Promise<void> {
    try {
      const r = await postTerminal(`/api/leases/${encodeURIComponent(ex.leaseId)}/ended`, {
        workerId: cfg.workerId,
        token: ex.token,
        ...info,
      });
      if (r.status === 200) {
        log(`结束确认已送达 lease=${ex.leaseId} requeued=${r.json?.requeued === true}`);
      } else {
        log(`结束确认失败 status=${r.status} ${JSON.stringify(r.json).slice(0, 200)}`);
      }
    } catch (e) {
      log(`结束确认彻底失败 lease=${ex.leaseId}: ${errText(e)}`);
    }
  }

  async function pumpControls(): Promise<void> {
    let r;
    try {
      r = await httpCall('GET', `/api/workers/${encodeURIComponent(cfg.workerId)}/controls`);
    } catch (e) {
      return; // 服务不可达时静默，续租/claim 路径会记录
    }
    const msgs: Array<{ type: string; leaseId: string; reason: string }> = r.json?.controls ?? [];
    for (const msg of msgs) {
      if (msg.type !== 'cancel-lease') continue;
      const ex = active.get(msg.leaseId);
      if (ex) {
        log(`收到服务端取消控制 lease=${msg.leaseId} reason=${msg.reason}`);
        abortExecution(ex, `control:${msg.reason}`);
      }
    }
  }

  async function claimOnce(): Promise<void> {
    let r;
    try {
      r = await httpCall('POST', '/api/claim', {
        workerId: cfg.workerId,
        concurrency: cfg.concurrency,
        workerPid: process.pid,
      });
    } catch (e) {
      if (!stopping) log(`领取任务失败（${errText(e)}），将重试`);
      return;
    }
    if (r.status === 204) return;
    if (r.status !== 200) {
      log(`claim 异常 status=${r.status} ${JSON.stringify(r.json).slice(0, 200)}`);
      return;
    }
    if (claimResponseDelayMs > 0) {
      const d = claimResponseDelayMs;
      claimResponseDelayMs = 0; // 一次性：只延迟下一次领活响应
      log(`测试钩子：将领活响应延迟 ${d}ms 再处理（模拟响应迟到/丢失后补投）`);
      await sleep(d);
      if (stopping) return;
    }
    startExecution(r.json as ClaimResponse);
  }

  async function tick(): Promise<void> {
    if (stopping || tickBusy) return;
    tickBusy = true;
    try {
      await pumpControls();
      if (active.size < cfg.concurrency) await claimOnce();
    } catch (e) {
      log(`tick 异常: ${errText(e)}`);
    } finally {
      tickBusy = false;
    }
  }

  // 主轮询定时器必须保持 ref：worker 是常驻守护进程，空闲时也要持续拉活；
  // 只有收到 SIGTERM/SIGINT 时才在 shutdown() 中退出。
  const timer = setInterval(() => void tick(), cfg.pollMs);
  void tick();

  const shutdown = (sig: string) => {
    if (stopping) return;
    stopping = true;
    log(`收到 ${sig}，终止 ${active.size} 个在跑子进程并退出`);
    for (const ex of active.values()) {
      if (ex.renewTimer) clearInterval(ex.renewTimer);
      try {
        ex.child.kill('SIGKILL');
      } catch {
        /* ignore */
      }
    }
    setTimeout(() => process.exit(0), 200).unref();
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
}

main().catch((e) => {
  console.error('[worker] fatal:', e);
  process.exit(1);
});
