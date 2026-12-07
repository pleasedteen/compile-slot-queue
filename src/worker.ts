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
import { errText, newClaimId, sleep } from './util';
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
  replay?: boolean;
  claimId?: string;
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
    `启动 entries=[${cfg.serverUrls.join(', ')}] concurrency=${cfg.concurrency} poll=${cfg.pollMs}ms killGrace=${cfg.killGraceMs}ms mock=${MOCK_SCRIPT}`,
  );

  // 当前优先使用的入口下标。正常情况下所有请求粘在同一个入口；
  // 该入口连接失败/超时/5xx 时轮换到下一个存活入口，无需重启 worker、不改地址配置。
  let entryIndex = 0;
  // 入口健康记忆：连续失败的入口被标记为 down，后续请求直接跳过，不再先撞一次死入口；
  // 冷却取较短值（3s），既避免每个请求都撞死入口，又能在入口滚动重启恢复后快速重新接纳。
  // 任一入口一旦成功返回，就把它的失败记录清零，恢复粘滞。
  const ENTRY_DOWN_COOLDOWN_MS = 3000;
  const downUntil = new Map<number, number>();
  const entryAt = (i: number) => cfg.serverUrls[((i % cfg.serverUrls.length) + cfg.serverUrls.length) % cfg.serverUrls.length];
  const isDown = (i: number) => (downUntil.get(i) ?? 0) > Date.now();

  function rotateEntry(reason: string, fromIndex: number): number {
    if (cfg.serverUrls.length <= 1) return fromIndex;
    // 标记当前入口短时不可用（冷却），避免每次请求都先撞死入口
    downUntil.set(fromIndex, Date.now() + ENTRY_DOWN_COOLDOWN_MS);
    const old = entryAt(fromIndex);
    let next = fromIndex;
    for (let step = 1; step <= cfg.serverUrls.length; step += 1) {
      const cand = (fromIndex + step) % cfg.serverUrls.length;
      if (!isDown(cand)) {
        next = cand;
        break;
      }
    }
    if (next === fromIndex) next = (fromIndex + 1) % cfg.serverUrls.length; // 全挂时仍轮流尝试恢复
    entryIndex = next;
    if (next !== fromIndex) log(`入口切换：${old} 不可用（${reason}）-> 改用存活入口 ${entryAt(next)}`);
    return next;
  }

  function markHealthy(idx: number): void {
    if (downUntil.delete(idx)) {
      log(`入口 ${entryAt(idx)} 恢复可用`);
    }
    entryIndex = idx; // 成功后粘回该入口
  }

  /**
   * 发一次 HTTP 请求；网络错误/超时/5xx 时自动跳过被标记不可用的入口并重试，
   * 直到拿到一个入口的明确 HTTP 响应（含 4xx）或所有入口都试过一轮。
   * 4xx 是业务响应（fencing/参数错误），说明入口存活，不触发切换。
   */
  async function httpCall(
    method: string,
    path: string,
    body?: unknown,
    timeoutMs = 5000,
  ): Promise<{ status: number; json: any; url: string }> {
    const total = cfg.serverUrls.length;
    let lastErr: unknown;
    // 候选顺序：从当前入口开始，优先取未被标记不可用的；若全部在冷却则退化为全部入口
    const candidates: number[] = [];
    for (let step = 0; step < total; step += 1) candidates.push((entryIndex + step) % total);
    const healthy = candidates.filter((i) => !isDown(i));
    const order = healthy.length > 0 ? healthy : candidates;
    for (const idx of order) {
      const url = entryAt(idx);
      try {
        const res = await fetch(`${url}${path}`, {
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
        if (res.status >= 500) {
          lastErr = new Error(`HTTP_${res.status}`);
          rotateEntry(`status ${res.status}`, idx);
          continue;
        }
        markHealthy(idx);
        return { status: res.status, json, url };
      } catch (e) {
        lastErr = e;
        rotateEntry(errText(e), idx);
      }
    }
    throw lastErr instanceof Error ? lastErr : new Error('所有队列入口均不可用');
  }

  /** 终态上报：网络错误/5xx 无限重试到约 30s，保证入口重启/故障切换恢复后能送达 */
  async function postTerminal(path: string, body: unknown): Promise<{ status: number; json: any; url: string }> {
    for (let attempt = 1; attempt <= 60; attempt += 1) {
      try {
        const r = await httpCall('POST', path, body, 5000);
        if (r.status < 500) return r;
        log(`终态上报收到 ${r.status}，第 ${attempt} 次重试`);
      } catch (e) {
        if (attempt === 1 || attempt % 5 === 0) {
          log(`终态上报网络失败（${errText(e)}），继续重试以等待队列入口恢复`);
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
      // 续租超时收紧：明显短于心跳间隔，保证入口挂掉时能快速换入口，
      // 不会因一个挂死连接占住整个续租周期（最坏两轮内必切到存活入口）。
      const renewTimeout = Math.max(500, Math.min(1500, Math.floor(hbMs / 2)));
      const r = await httpCall('POST', `/api/leases/${encodeURIComponent(ex.leaseId)}/renew`, {
        workerId: cfg.workerId,
        token: ex.token,
      }, renewTimeout);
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

  /**
   * 拉活。claimId 是本次“拉活意图”的幂等键：
   *  - 一次意图从首次请求到拿到明确 HTTP 响应（200/204/4xx）期间始终复用同一 claimId；
   *  - 若领活成功但回包丢失（连接被断开），换入口带着同一 claimId 重试，
   *    服务端返回同一条原租约（replay=true），mock 只开跑一次、让行最多扣一次；
   *  - 拿到明确响应后清空，下一轮拉活生成新的 claimId。
   */
  let pendingClaimId: string | null = null;

  async function claimOnce(): Promise<void> {
    const claimId = pendingClaimId ?? newClaimId();
    pendingClaimId = claimId;
    let r;
    try {
      // claim 超时压到 2.5s：最坏情况下本入口不可达也能在 3s 内换入口派出任务
      r = await httpCall(
        'POST',
        '/api/claim',
        { workerId: cfg.workerId, concurrency: cfg.concurrency, claimId },
        2500,
      );
    } catch (e) {
      if (!stopping) log(`领取任务失败（${errText(e)}），保留 claimId=${claimId} 换入口/下轮重试`);
      return; // pendingClaimId 保留：服务端可能已派发，重试必须拿回原租约
    }
    // 已拿到明确 HTTP 响应，本次意图结束
    pendingClaimId = null;
    if (r.status === 204) return;
    if (r.status !== 200) {
      log(`claim 异常 status=${r.status} ${JSON.stringify(r.json).slice(0, 200)}`);
      return;
    }
    const resp = r.json as ClaimResponse;
    if (resp.replay === true) {
      log(
        `claimId=${claimId} 幂等重放命中：拿回原租约 lease=${resp.lease.id} task=${resp.task.id} epoch=${resp.lease.epoch}（由入口 ${r.url} 返回，不重复开跑）`,
      );
    }
    startExecution(resp);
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
