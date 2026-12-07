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
import {
  identityRequestHeaders,
  readIdentityHeader,
  TargetMismatchError,
  TARGET_MISMATCH_CODE,
} from './target';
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
}

const MOCK_SCRIPT = join(__dirname, 'mock-compile.js');
const OUTPUT_CAP = 64 * 1024;

async function main(): Promise<void> {
  const cfg = loadWorkerConfig();
  const log = (msg: string) => console.log(`[worker ${cfg.workerId}] ${msg}`);
  const active = new Map<string, Execution>();
  let stopping = false;
  let tickBusy = false;

  log(
    `启动 server=${cfg.serverUrl} concurrency=${cfg.concurrency} poll=${cfg.pollMs}ms killGrace=${cfg.killGraceMs}ms mock=${MOCK_SCRIPT}`,
  );
  if (cfg.queueId) {
    log(
      `目标身份绑定 queueId=${cfg.queueId}${cfg.expectedDataFile ? ` stateFile=${cfg.expectedDataFile}` : ''}；` +
        `运行中若该地址/状态路径被新队列复用且身份不符，将报“目标不符”并拒绝领取/取控制消息，原队列恢复后沿用原租约继续`,
    );
  } else {
    log('未绑定队列身份（未提供 --queue-id / QUEUE_QUEUE_ID / --target-file）：兼容模式，不做目标身份校验');
  }

  // ------------------------------------------------------------------
  // 目标身份防护：绑定 queueId 后，每个响应都必须回同一身份；
  // 一旦发现被替换的新队列，进入 mismatch 状态：tick 只探活 /health，
  // 不 claim、不 poll controls；在跑编译的续租定时器仍尝试原租约，
  // 但身份不符时绝不按“租约失效”杀掉子进程。原队列（同 queueId）恢复后自动解除。
  // ------------------------------------------------------------------
  const guard = {
    expectedId: cfg.queueId,
    observedId: null as string | null,
    mismatched: false,
    lastWarnAt: 0,
  };

  function reportMismatch(actual: string | null, where: string): never {
    const first = !guard.mismatched;
    guard.mismatched = true;
    guard.observedId = actual;
    const now = Date.now();
    if (first || now - guard.lastWarnAt > 3000) {
      guard.lastWarnAt = now;
      log(
        `⚠ 目标不符（${where}）：绑定身份=${guard.expectedId ?? '(未绑定)'}，当前服务身份=${actual ?? '(响应未提供)'}；` +
          `目标 ${cfg.serverUrl} 的地址或状态文件路径可能已被一个新队列复用。` +
          `拒绝提交/领取任务/取走控制消息；在原队列恢复前，已启动的编译执行保留，不杀子进程。`,
      );
    }
    throw new TargetMismatchError(guard.expectedId, actual);
  }

  function observeIdentity(actual: string | null, where: string): void {
    if (!guard.expectedId) return;
    if (actual && actual !== guard.expectedId) reportMismatch(actual, where);
    if (actual === guard.expectedId && guard.mismatched) {
      guard.mismatched = false;
      log(`✅ 目标恢复匹配（${where}）：队列身份 ${actual} 与绑定一致；恢复领取/控制/续租，沿用原执行与原租约继续`);
    }
    if (actual) guard.observedId = actual;
  }

  /** 不符状态下只允许用 /health 探测原队列是否回来 */
  async function probeTargetHealth(): Promise<void> {
    try {
      const res = await fetch(`${cfg.serverUrl}/health`, { signal: AbortSignal.timeout(2500) });
      observeIdentity(readIdentityHeader(res.headers), 'GET /health');
      const body = (await res.json().catch(() => null)) as { queueId?: string; targetId?: string } | null;
      if (body?.queueId || body?.targetId) {
        observeIdentity(body.queueId ?? body.targetId ?? null, 'GET /health.body');
      }
    } catch (e) {
      if (e instanceof TargetMismatchError) return; // reportMismatch 已记录
      // 服务暂时不可达（原队列重启窗口）：保持等待，下轮继续探测
    }
  }

  async function httpCall(
    method: string,
    path: string,
    body?: unknown,
    timeoutMs = 5000,
  ): Promise<{ status: number; json: any }> {
    const res = await fetch(`${cfg.serverUrl}${path}`, {
      method,
      headers: {
        ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}),
        ...identityRequestHeaders(cfg.queueId),
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(timeoutMs),
    });
    observeIdentity(readIdentityHeader(res.headers), `${method} ${path.split('?')[0]}`);
    let json: any = null;
    try {
      json = await res.json();
    } catch {
      /* 204 或非 JSON */
    }
    return { status: res.status, json };
  }

  /** 终态上报：网络错误/5xx/目标不符 无限重试到约 30s，保证服务重启或目标恢复后能送达 */
  async function postTerminal(path: string, body: unknown): Promise<{ status: number; json: any }> {
    for (let attempt = 1; attempt <= 60; attempt += 1) {
      try {
        const r = await httpCall('POST', path, body, 5000);
        if (r.json?.error?.code === TARGET_MISMATCH_CODE) {
          // 正常情况下 httpCall 的响应头校验会先抛 TargetMismatchError；
          // 走到这里说明对端未回身份头，仍按“目标被替换”处理：保留结果并重试。
          if (attempt === 1 || attempt % 5 === 0) {
            log(`终态上报被拒 TARGET_MISMATCH（${path}），保留结果并继续重试，等待原队列恢复`);
          }
          await sleep(500);
          continue;
        }
        if (r.status < 500) return r;
        log(`终态上报收到 ${r.status}，第 ${attempt} 次重试`);
      } catch (e) {
        if (e instanceof TargetMismatchError) {
          if (attempt === 1 || attempt % 5 === 0) {
            log(
              `终态上报遇到目标不符（期望 ${e.expectedQueueId ?? '?'} / 实际 ${e.actualQueueId ?? '?'}），` +
                `原执行与租约保留，继续重试以等待原队列恢复`,
            );
          }
        } else if (attempt === 1 || attempt % 5 === 0) {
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
        return;
      }
      const code = r.json?.error?.code ?? `HTTP_${r.status}`;
      if (code === TARGET_MISMATCH_CODE) {
        // 服务端强制身份校验拒绝：guard 状态/告警已由响应头校验处理；
        // 绝不能走租约 fencing 分支杀掉子进程——原队列恢复后还要靠同一租约续租。
        return;
      }
      if (r.status === 409 || r.status === 403 || r.status === 404) {
        log(`租约 ${ex.leaseId} 续租被拒（${code}），立即结束本次执行`);
        abortExecution(ex, `lease-fence-${code}`);
      } else {
        log(`续租异常 status=${r.status} code=${code}，下轮重试`);
      }
    } catch (e) {
      if (e instanceof TargetMismatchError) {
        // 目标被新队列替换：observeIdentity 已置位 guard.mismatched 并节流告警；
        // 续租定时器继续运行，原队列（同一 queueId）恢复后下一次续租即成功并延长租约。
        return;
      }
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
      if (e instanceof TargetMismatchError) return; // 已报“目标不符”并置位，绝不取消息
      return; // 服务不可达时静默，续租/claim 路径会记录
    }
    if (guard.mismatched) return;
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
      if (e instanceof TargetMismatchError) return; // 目标不符：拒绝领取，guard 已记录
      if (!stopping) log(`领取任务失败（${errText(e)}），将重试`);
      return;
    }
    if (r.status === 204) return;
    if (r.status !== 200) {
      if (r.json?.error?.code === TARGET_MISMATCH_CODE) return;
      log(`claim 异常 status=${r.status} ${JSON.stringify(r.json).slice(0, 200)}`);
      return;
    }
    startExecution(r.json as ClaimResponse);
  }

  async function tick(): Promise<void> {
    if (stopping || tickBusy) return;
    tickBusy = true;
    try {
      if (guard.mismatched) {
        // 目标被替换期间：只探测 /health 等原队列回来；不领取、不取控制消息。
        await probeTargetHealth();
        return;
      }
      await pumpControls();
      if (guard.mismatched) return; // 本轮 controls 响应刚发现身份被替换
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
