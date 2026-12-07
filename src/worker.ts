/**
 * 独立工作进程。
 *
 * 职责：
 *  - 轮询队列服务 /api/claim 领活（拉取式，多个 worker 天然竞争同一队列）；
 *  - 每个任务用子进程运行 dist/src/mock-compile.js（真实进程，可被信号结束）；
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
  input: CompileInput;
  child: ChildProcess;
  startedAt: number;
  stdout: string;
  stderr: string;
  abortRequested: boolean;
  abortReason?: string;
  deliveryStarted: boolean;
  renewing: boolean;
  renewTimer?: NodeJS.Timeout;
  killGraceTimer?: NodeJS.Timeout;
  /** 模拟编译实际启动时间：优先取子进程 MOCK_EVENT 信号时间，无信号时用 spawn 时间兜底 */
  mockStartedAt: number | null;
  /** 模拟编译实际停止信号时间（自然退出/收到终止信号）；SIGKILL 等场景可能为 null */
  mockStoppingAt: number | null;
  /** compile-started 观测是否已入队（保证每个实际事件只发一次） */
  startedEventQueued: boolean;
}

/** 待发给服务端的时间线观测事件；断连期间留在内存队列，恢复后补送 */
interface PendingEvent {
  leaseId: string;
  token: string;
  workerId: string;
  type: 'compile-started' | 'compile-exited';
  /** 事件实际发生时间（不是发送时间），服务端按它还原时间线顺序 */
  occurredAt: number;
  detail?: Record<string, unknown>;
  enqueuedAt: number;
  /** 是否已有一个请求在途（避免并发补送时重复发送同一条） */
  inFlight: boolean;
}

const MOCK_SCRIPT = join(__dirname, 'mock-compile.js');
const OUTPUT_CAP = 64 * 1024;

async function main(): Promise<void> {
  const cfg = loadWorkerConfig();
  const log = (msg: string) => console.log(`[worker ${cfg.workerId}] ${msg}`);
  const active = new Map<string, Execution>();
  /** 断连期间积压的时间线观测事件；服务恢复后按节拍尽快补送（2s 内到齐） */
  const pendingEvents: PendingEvent[] = [];
  let stopping = false;
  let tickBusy = false;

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

  /**
   * 把一次实际启停观测放入待发队列。
   * 去重在服务端按 (leaseId,type) 兜底；本端用 startedEventQueued/close 保证
   * 同一执行的每种事件只入队一次，避免无意义重发。
   */
  function enqueueEvent(ev: Omit<PendingEvent, 'inFlight'>): void {
    pendingEvents.push({ ...ev, inFlight: false });
    kickEventFlusher();
  }

  /**
   * 事件补送循环（并发，每条事件独立在途）：
   *  - 网络错误/5xx：事件留在队列，100ms 后重试；单条请求超时短（700ms），
   *    一个挂起的请求不会堵住其他事件，服务一恢复整批事件几乎同时送达；
   *  - 4xx（鉴权失败/类型错误等永久失败）：记录后丢弃，避免无限堆积；
   *  - 服务端按 (leaseId,type) 幂等去重，并发/重发都安全。
   * 因此服务恢复连通后，断连期间积压的事件通常在数百毫秒内补齐，
   * 满足“2 秒内补到时间线”的要求。
   */
  async function flushPendingEvents(): Promise<void> {
    const due = pendingEvents.filter((e) => !e.inFlight);
    if (due.length === 0) return;
    await Promise.all(
      due.map(async (ev) => {
        ev.inFlight = true;
        let r: { status: number; json: any };
        try {
          r = await httpCall(
            'POST',
            `/api/leases/${encodeURIComponent(ev.leaseId)}/events`,
            {
              workerId: ev.workerId,
              token: ev.token,
              type: ev.type,
              occurredAt: ev.occurredAt,
              detail: ev.detail,
            },
            700,
          );
        } catch (e) {
          // 队列服务不可达（重启/断连）：保留事件，100ms 后重试
          ev.inFlight = false;
          if (!stopping) log(`时间线事件暂存中（${errText(e)}），服务恢复后补送: ${ev.type} lease=${ev.leaseId}`);
          setTimeout(safeFlush, 100).unref();
          return;
        }
        if (r.status >= 500) {
          ev.inFlight = false;
          log(`时间线事件收到 ${r.status}，保留待重试: ${ev.type}`);
          setTimeout(safeFlush, 100).unref();
          return;
        }
        if (r.status >= 400) {
          // 永久失败（如租约/令牌已失效）：服务端去重本就幂等，记录后丢弃
          log(`时间线事件被拒绝 status=${r.status} ${ev.type} lease=${ev.leaseId}，不再重试`);
        } else if (r.json?.duplicate === true && cfg.verbose) {
          log(`时间线事件重复送达已去重: ${ev.type} lease=${ev.leaseId}`);
        }
        const idx = pendingEvents.indexOf(ev);
        if (idx >= 0) pendingEvents.splice(idx, 1);
      }),
    );
  }

  let eventFlushTimer: NodeJS.Timeout | undefined;
  /** 吞掉补送循环的偶发异常，保证后台定时器/重试不会产生未处理拒绝 */
  function safeFlush(): void {
    flushPendingEvents().catch((e) => log(`时间线补送异常（已忽略，下轮重试）: ${errText(e)}`));
  }
  function kickEventFlusher(): void {
    safeFlush();
    if (eventFlushTimer) return;
    // 兜底节拍：即使没有新事件触发 kick，也会周期性尝试清空积压
    eventFlushTimer = setInterval(safeFlush, 150);
    eventFlushTimer.unref();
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

  /** 解析模拟编译子进程发出的最新一条 MOCK_EVENT 启停信号 */
  function parseMockEvent(stdout: string): { type: string; ts?: number; [k: string]: unknown } | null {
    const lines = stdout.split(/\r?\n/).filter((l) => l.startsWith('MOCK_EVENT '));
    if (lines.length === 0) return null;
    try {
      return JSON.parse(lines[lines.length - 1].slice('MOCK_EVENT '.length)) as {
        type: string;
        ts?: number;
        [k: string]: unknown;
      };
    } catch {
      return null;
    }
  }

  function startExecution(claim: ClaimResponse): void {
    const { task, lease } = claim;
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
      input,
      child,
      startedAt: Date.now(),
      stdout: '',
      stderr: '',
      abortRequested: false,
      deliveryStarted: false,
      renewing: false,
      mockStartedAt: null,
      mockStoppingAt: null,
      startedEventQueued: false,
    };
    active.set(lease.id, ex);

    child.stdout?.on('data', (chunk: Buffer) => {
      ex.stdout = appendCap(ex.stdout, chunk);
      if (cfg.verbose) process.stdout.write(`[mock ${task.id}#${lease.epoch}] ${chunk}`);
      // 实时采集模拟编译的启停信号：正常连通时启动观测即刻送达
      const text = chunk.toString('utf8');
      for (const line of text.split(/\r?\n/)) {
        if (!line.startsWith('MOCK_EVENT ')) continue;
        try {
          const ev = JSON.parse(line.slice('MOCK_EVENT '.length)) as { type?: string; ts?: number };
          const ts = typeof ev.ts === 'number' ? ev.ts : Date.now();
          if (ev.type === 'compile-started') {
            ex.mockStartedAt = ts;
            if (!ex.startedEventQueued) {
              ex.startedEventQueued = true;
              enqueueEvent({
                leaseId: ex.leaseId,
                token: ex.token,
                workerId: cfg.workerId,
                type: 'compile-started',
                occurredAt: ts,
                detail: { childPid: ex.child.pid },
                enqueuedAt: Date.now(),
              });
            }
          } else if (ev.type === 'compile-stopping') {
            ex.mockStoppingAt = ts;
          }
        } catch {
          /* 单行解析失败不影响 MOCK_RESULT 主流程 */
        }
      }
    });
    child.stderr?.on('data', (chunk: Buffer) => {
      ex.stderr = appendCap(ex.stderr, chunk);
      if (cfg.verbose) process.stderr.write(`[mock ${task.id}#${lease.epoch}] ${chunk}`);
    });
    child.on('error', (e) => {
      log(`子进程启动失败 task=${task.id}: ${errText(e)}`);
    });
    child.on('close', (code, signal) => {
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
        // 续租成功即连通性恢复的信号：立刻尝试补送断连期间积压的时间线事件
        kickEventFlusher();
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

    // close 是“实际退出”的最终证据（即使 SIGKILL 导致没有 stopping 信号）。
    // 再解析一遍完整 stdout，兜底 data 事件分片/断连期间漏掉的启停信号。
    const lastEvent = parseMockEvent(ex.stdout);
    if (lastEvent) {
      if (lastEvent.type === 'compile-started' && typeof lastEvent.ts === 'number') {
        ex.mockStartedAt ??= lastEvent.ts;
      }
      if (lastEvent.type === 'compile-stopping' && typeof lastEvent.ts === 'number') {
        ex.mockStoppingAt ??= lastEvent.ts;
      }
    }
    // 极端情况（子进程没发启动信号就退出）：用 spawn 时间作为启动证据兜底，
    // 仍然区分于服务端派发时间，避免把“已派发”误判成“已实际启动”。
    if (!ex.startedEventQueued) {
      ex.startedEventQueued = true;
      ex.mockStartedAt ??= ex.startedAt;
      enqueueEvent({
        leaseId: ex.leaseId,
        token: ex.token,
        workerId: cfg.workerId,
        type: 'compile-started',
        occurredAt: ex.mockStartedAt,
        detail: { childPid: ex.child.pid, note: 'fallback:spawn-time' },
        enqueuedAt: Date.now(),
      });
    }
    // 实际退出观测：优先子进程 stopping 信号时间，否则用 close 时间
    const exitedAt = ex.mockStoppingAt ?? Date.now();
    enqueueEvent({
      leaseId: ex.leaseId,
      token: ex.token,
      workerId: cfg.workerId,
      type: 'compile-exited',
      occurredAt: exitedAt,
      detail: { exitCode: code, signal: signal ?? null },
      enqueuedAt: Date.now(),
    });
    log(
      `编译实际退出 task=${ex.taskId} epoch=${ex.epoch} code=${code} signal=${signal} 启动=${ex.mockStartedAt ?? '-'} 退出=${exitedAt}`,
    );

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
      r = await httpCall('POST', '/api/claim', { workerId: cfg.workerId, concurrency: cfg.concurrency });
    } catch (e) {
      if (!stopping) log(`领取任务失败（${errText(e)}），将重试`);
      return;
    }
    if (r.status === 204) return;
    if (r.status !== 200) {
      log(`claim 异常 status=${r.status} ${JSON.stringify(r.json).slice(0, 200)}`);
      return;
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
