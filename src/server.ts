/**
 * 队列服务进程：HTTP API + 持久化 + 租约超时扫描。
 *
 * 启动：node dist/src/server.js [--port 4100] [--data-file data/queue-state.json]
 * 配置也可用 QUEUE_* 环境变量，见 src/config.ts。
 */
import http, { type IncomingMessage, type ServerResponse } from 'node:http';
import { loadServerConfig, type ServerConfig } from './config';
import { StateStore } from './store';
import { QueueService, HttpError } from './queue';
import { publicTask } from './queue';
import { LongPollHub } from './long-poll';
import type { PublicTask, TaskResult } from './types';

const MAX_BODY_BYTES = 512 * 1024;

interface JsonApi {
  service: QueueService;
  config: ServerConfig;
  hub: LongPollHub;
}

export function createServer(service: QueueService, config: ServerConfig): http.Server {
  const hub = new LongPollHub(service.metrics);
  // 队列状态变化（提交/释放额度/新控制消息）立即唤醒所有挂起的长轮询
  service.onQueueChange(() => hub.pokeAll());

  const server = http.createServer((req, res) => {
    handleRequest({ service, config, hub }, req, res).catch((e) => {
      if (e instanceof HttpError) {
        sendJson(res, e.status, { error: { code: e.code, message: e.message, ...(e.extra ?? {}) } });
      } else {
        console.error('[server] 未处理错误:', e);
        if (!res.headersSent) {
          sendJson(res, 500, { error: { code: 'INTERNAL', message: String(e instanceof Error ? e.message : e) } });
        } else {
          res.destroy();
        }
      }
    });
  });

  // 暴露给 main() 的优雅退出逻辑
  (server as unknown as { __longPollHub: LongPollHub }).__longPollHub = hub;
  return server;
}

/** 解析长轮询等待时长：请求体 waitMs 或查询参数 waitMs/wait；缺省/0 表示立即短请求 */
function parseWaitMs(body: Record<string, unknown> | undefined, url: URL, config: ServerConfig): number {
  const raw = body?.waitMs ?? url.searchParams.get('waitMs') ?? url.searchParams.get('wait');
  const n = Number(raw);
  if (!Number.isFinite(n) || n <= 0) return 0;
  return Math.min(Math.floor(n), config.longPollMs);
}

function sendClaimResponse(res: ServerResponse, outcome: NonNullable<ReturnType<QueueService['claim']>>): void {
  sendJson(res, 200, {
    task: outcome.task,
    lease: {
      id: outcome.lease.id,
      epoch: outcome.lease.epoch,
      workerId: outcome.lease.workerId,
      token: outcome.lease.token,
      expiresAt: outcome.lease.expiresAt,
      ttlMs: outcome.lease.ttlMs,
    },
    heartbeatMs: outcome.heartbeatMs,
    yielded: outcome.yielded,
    headId: outcome.headId,
    headYieldCount: outcome.headYieldCount,
    serverTime: Date.now(),
  });
  if (outcome.yielded) {
    console.log(
      `[scheduler] 队首 ${outcome.headId} 额度不足，发出第 ${outcome.headYieldCount} 张让行许可 -> 派 ${outcome.task.id}(quota=${outcome.task.quota})`,
    );
  }
}

async function handleRequest(api: JsonApi, req: IncomingMessage, res: ServerResponse): Promise<void> {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const pathname = url.pathname.replace(/\/+$/, '') || '/';
  const method = req.method ?? 'GET';
  const { service, config, hub } = api;

  // 每个 HTTP 请求在路由入口计数（长轮询请求在整个挂起期间只计 1 次）
  service.metrics.recordRequest(method, pathname);

  if (method === 'GET' && (pathname === '/' || pathname === '/api')) {
    sendJson(res, 200, {
      service: 'quota-yield-queue',
      status: 'ok',
      serverTime: Date.now(),
      config: {
        host: config.host,
        port: config.port,
        capacity: config.capacity,
        leaseTtlMs: config.leaseTtlMs,
        heartbeatMs: config.heartbeatMs,
        reaperIntervalMs: config.reaperIntervalMs,
        longPollMs: config.longPollMs,
        dataFile: config.dataFile,
      },
      endpoints: [
        'GET  /health',
        'GET  /api/stats',
        'GET  /api/metrics            # 请求/选任务/长轮询计数',
        'POST /api/tasks            {input, quota}',
        'GET  /api/tasks',
        'GET  /api/tasks/:id',
        'POST /api/claim            {workerId, concurrency?, waitMs?}  # waitMs>0 时长轮询挂起',
        'POST /api/leases/:id/renew   {workerId, token}',
        'POST /api/leases/:id/complete {workerId, token, ok, result?, error?}',
        'POST /api/leases/:id/ended    {workerId, token, reason?, signal?, exitCode?, note?}',
        'GET  /api/workers/:workerId/controls?waitMs=...  # waitMs>0 时长轮询挂起',
      ],
    });
    return;
  }

  if (method === 'GET' && pathname === '/health') {
    sendJson(res, 200, { ok: true, serverTime: Date.now(), pid: process.pid });
    return;
  }

  if (method === 'GET' && pathname === '/api/stats') {
    sendJson(res, 200, service.stats());
    return;
  }

  if (method === 'GET' && pathname === '/api/metrics') {
    const snap = service.metrics.snapshot();
    sendJson(res, 200, { ok: true, ...snap, metrics: snap });
    return;
  }

  // POST /api/tasks
  if (method === 'POST' && pathname === '/api/tasks') {
    const body = await readJsonBody(req);
    const task = service.submit(body?.input, body?.quota);
    sendJson(res, 201, { task });
    return;
  }

  // GET /api/tasks
  if (method === 'GET' && pathname === '/api/tasks') {
    sendJson(res, 200, { tasks: service.listTasks() });
    return;
  }

  // GET /api/tasks/:id
  let m = pathname.match(/^\/api\/tasks\/([^/]+)$/);
  if (method === 'GET' && m) {
    sendJson(res, 200, { task: service.getPublicTask(decodeURIComponent(m[1])) });
    return;
  }

  // POST /api/claim（支持 waitMs 长轮询：空队列时挂起，状态变化事件立即唤醒）
  if (method === 'POST' && pathname === '/api/claim') {
    const body = await readJsonBody(req);
    await handleClaimLongPoll(req, res, api, body, url);
    return;
  }

  // POST /api/leases/:id/renew | complete | ended
  m = pathname.match(/^\/api\/leases\/([^/]+)\/(renew|complete|ended)$/);
  if (method === 'POST' && m) {
    const leaseId = decodeURIComponent(m[1]);
    const action = m[2];
    const body = await readJsonBody(req);
    const workerId = String(body?.workerId ?? '');
    const token = String(body?.token ?? '');

    if (action === 'renew') {
      const r = service.renew(leaseId, workerId, token);
      sendJson(res, 200, { ok: true, ...r, serverTime: Date.now() });
      return;
    }
    if (action === 'complete') {
      const task: PublicTask = service.complete(leaseId, workerId, token, {
        ok: body?.ok === true,
        result: body?.result as TaskResult | undefined,
        error: typeof body?.error === 'string' ? body.error : undefined,
      });
      console.log(
        `[api] 结果接受: task=${task.id} status=${task.status} lease=${leaseId} epoch=${task.leases.length}`,
      );
      sendJson(res, 200, { ok: true, task });
      return;
    }
    const r = service.confirmEnded(leaseId, workerId, token, {
      reason: typeof body?.reason === 'string' ? body.reason : undefined,
      signal: typeof body?.signal === 'string' ? body.signal : undefined,
      exitCode: typeof body?.exitCode === 'number' || body?.exitCode === null ? body.exitCode : undefined,
      note: typeof body?.note === 'string' ? body.note : undefined,
    });
    console.log(
      `[api] 旧执行结束确认: lease=${leaseId} signal=${r.lease.endSignal ?? '-'} exit=${r.lease.endExitCode ?? '-'} requeued=${r.requeued} task=${r.task.id}`,
    );
    sendJson(res, 200, { ok: true, ...r });
    return;
  }

  // GET /api/workers/:workerId/controls（支持 waitMs 长轮询：无控制消息时挂起）
  m = pathname.match(/^\/api\/workers\/([^/]+)\/controls$/);
  if (method === 'GET' && m) {
    const workerId = decodeURIComponent(m[1]);
    await handleControlsLongPoll(req, res, api, workerId, url);
    return;
  }

  sendJson(res, 404, { error: { code: 'NOT_FOUND', message: `无此路由: ${method} ${pathname}` } });
}

/**
 * claim 长轮询处理循环：
 *  - 每次循环先同步执行一次 service.claim（到达即选一次，事件唤醒后再选）；
 *  - 派到任务 -> 立即返回完整 claim 响应（含 token）；
 *  - 空结果且未要求等待 -> 204（保持旧的短轮询语义）；
 *  - 空结果且要求等待 -> 在 Hub 上挂起，直到队列变更唤醒 / 总等待上限到期 / 客户端断开；
 *  - 断开时直接返回：本次循环中 claim 只可能返回 null（未创建租约/让行），
 *    且唤醒后会先经过 park 的 closed 判定，绝不给死连接派发任务。
 */
async function handleClaimLongPoll(
  req: IncomingMessage,
  res: ServerResponse,
  api: JsonApi,
  body: Record<string, unknown>,
  url: URL,
): Promise<void> {
  const { service, config, hub } = api;
  const workerId = String(body?.workerId ?? '');
  const concurrency = body?.concurrency;
  const waitMs = parseWaitMs(body, url, config);
  if (waitMs > 0) service.metrics.longPollClaimOpened += 1;
  const deadline = waitMs > 0 ? Date.now() + waitMs : 0;

  for (;;) {
    // 唤醒续跑前再确认连接仍在（防御“唤醒与断开”的极小竞态）：
    // 已断开的等待绝不进入选择，也就不可能产生租约/让行副作用。
    if (res.destroyed) {
      service.metrics.longPollClaimAborts += 1;
      return;
    }
    const outcome = service.claim(workerId, concurrency);
    if (outcome) {
      sendClaimResponse(res, outcome);
      return;
    }
    if (waitMs === 0) {
      sendNoContent(res);
      return;
    }

    const remaining = deadline - Date.now();
    if (remaining <= 0) {
      service.metrics.longPollClaimTimeouts += 1;
      sendNoContent(res);
      return;
    }

    const reason = await hub.park(req, res, { channel: 'claim', workerId, waitMs: remaining });
    if (reason === 'closed') {
      service.metrics.longPollClaimAborts += 1;
      return; // 连接已断开：不写响应、不再选择
    }
    if (reason === 'timeout') {
      service.metrics.longPollClaimTimeouts += 1;
      sendNoContent(res);
      return;
    }
    service.metrics.longPollClaimWakeRuns += 1;
    // 'wake'：队列可能已变化，回到循环顶部重新执行调度选择
  }
}

/**
 * controls 长轮询：先立即取一次（兼容旧客户端/已有消息）；
 * 没有消息且要求等待时挂起，reaper/续租/结果路径产生 cancel 后由事件唤醒。
 */
async function handleControlsLongPoll(
  req: IncomingMessage,
  res: ServerResponse,
  api: JsonApi,
  workerId: string,
  url: URL,
): Promise<void> {
  const { service, config, hub } = api;

  let msgs = service.pollControls(workerId);
  if (msgs.length > 0) {
    service.metrics.controlMessagesDelivered += msgs.length;
    sendJson(res, 200, { controls: msgs });
    return;
  }

  const waitMs = parseWaitMs(undefined, url, config);
  if (waitMs === 0) {
    sendJson(res, 200, { controls: [] });
    return;
  }
  service.metrics.longPollControlOpened += 1;
  const deadline = Date.now() + waitMs;

  for (;;) {
    if (res.destroyed) {
      service.metrics.longPollControlAborts += 1;
      return;
    }
    const remaining = deadline - Date.now();
    if (remaining <= 0) {
      service.metrics.longPollControlTimeouts += 1;
      sendJson(res, 200, { controls: [] });
      return;
    }
    const reason = await hub.park(req, res, { channel: 'control', workerId, waitMs: remaining });
    if (reason === 'closed') {
      service.metrics.longPollControlAborts += 1;
      return;
    }
    if (reason === 'timeout') {
      service.metrics.longPollControlTimeouts += 1;
      sendJson(res, 200, { controls: [] });
      return;
    }
    msgs = service.pollControls(workerId);
    if (msgs.length > 0) {
      service.metrics.controlMessagesDelivered += msgs.length;
      sendJson(res, 200, { controls: msgs });
      return;
    }
    // 被无关变更唤醒但没有自己的控制消息：继续挂起，总时长受 deadline 约束
  }
}

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  // 唤醒选择与客户端断开存在极小竞态：连接已销毁时不要再写（也不要抛到外层）
  if (res.destroyed || res.writableEnded) return;
  const data = JSON.stringify(payload);
  try {
    res.writeHead(status, {
      'Content-Type': 'application/json; charset=utf-8',
      'Content-Length': Buffer.byteLength(data),
      'Cache-Control': 'no-store',
    });
    res.end(data);
  } catch (e) {
    console.error('[server] 写 JSON 响应失败（客户端可能已断开）:', e);
    try {
      res.destroy();
    } catch {
      /* ignore */
    }
  }
}

/** 204 空响应；连接已断开时静默放弃 */
function sendNoContent(res: ServerResponse): void {
  if (res.destroyed || res.writableEnded) return;
  try {
    res.writeHead(204);
    res.end();
  } catch (e) {
    console.error('[server] 写 204 响应失败:', e);
    try {
      res.destroy();
    } catch {
      /* ignore */
    }
  }
}

async function readJsonBody(req: IncomingMessage): Promise<Record<string, unknown>> {
  return await new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    req.on('data', (chunk: Buffer) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        reject(new HttpError(413, 'BODY_TOO_LARGE', '请求体超过 512KB'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (chunks.length === 0) {
        resolve({});
        return;
      }
      try {
        const parsed = JSON.parse(Buffer.concat(chunks).toString('utf8'));
        if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
          reject(new HttpError(400, 'BAD_JSON', '请求体必须是 JSON 对象'));
          return;
        }
        resolve(parsed as Record<string, unknown>);
      } catch (e) {
        reject(new HttpError(400, 'BAD_JSON', `JSON 解析失败: ${String(e)}`));
      }
    });
    req.on('error', reject);
  });
}

export function main(): void {
  const config = loadServerConfig();
  const store = new StateStore(config.dataFile);
  const service = new QueueService(store, config);

  // 重启恢复：立即扫描一次，把停机期间到期的租约转入 expired 并下发取消
  const recovered = service.recover();
  const server = createServer(service, config);

  const reaper = setInterval(() => {
    try {
      const n = service.reapExpired();
      if (n > 0) {
        console.log(`[reaper] 本轮发现 ${n} 个超时租约，已标记 expired 并下发取消`);
      }
    } catch (e) {
      console.error('[reaper] 扫描失败:', e);
    }
  }, config.reaperIntervalMs);
  reaper.unref();

  server.listen(config.port, config.host, () => {
    console.log(
      `[server] 队列服务已启动 http://${config.host}:${config.port}`,
    );
    console.log(
      `[server] 数据文件=${config.dataFile} 总额度=${config.capacity} 租约TTL=${config.leaseTtlMs}ms 续租间隔=${config.heartbeatMs}ms 扫描=${config.reaperIntervalMs}ms 长轮询=${config.longPollMs}ms`,
    );
    const s = service.stats();
    console.log(
      `[server] 恢复状态: 任务=${Object.keys(store.state.tasks).length} 排队=${s.queuedCount} 执行中=${s.runningCount} 已完成=${s.succeededCount + s.failedCount} 超时租约=${recovered}`,
    );
  });

  const shutdown = (sig: string) => {
    console.log(`[server] 收到 ${sig}，停止服务（状态已逐次同步落盘）`);
    clearInterval(reaper);
    const hub = (server as unknown as { __longPollHub?: LongPollHub }).__longPollHub;
    hub?.closeAll(); // 唤醒全部长轮询处理循环（按断开处理，不再产生调度）
    // 立即销毁存量连接（含挂起的长轮询），让 worker 快速感知并重连新服务
    try {
      server.closeAllConnections?.();
    } catch {
      /* 旧版 Node 无此方法时忽略 */
    }
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 800).unref();
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
}

// 直接运行时启动；被测试 import 时不自动启动
if (require.main === module) {
  main();
}

// 保持 publicTask 引用便于外部从 server 模块复用（避免 tree-shake 疑问）
export { publicTask };
