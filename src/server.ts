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
import {
  QUEUE_ID_HEADER,
  QUEUE_ID_REQUEST_HEADER,
  TARGET_ID_HEADER,
  TARGET_ID_REQUEST_HEADER,
  TARGET_MISMATCH_CODE,
} from './target';
import type { PublicTask, TaskResult } from './types';

const MAX_BODY_BYTES = 512 * 1024;

interface JsonApi {
  service: QueueService;
  config: ServerConfig;
}

export function createServer(service: QueueService, config: ServerConfig): http.Server {
  return http.createServer((req, res) => {
    handleRequest({ service, config }, req, res).catch((e) => {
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
}

async function handleRequest(api: JsonApi, req: IncomingMessage, res: ServerResponse): Promise<void> {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const pathname = url.pathname.replace(/\/+$/, '') || '/';
  const method = req.method ?? 'GET';
  const { service, config } = api;

  // 所有响应（含 204 与错误）都携带本队列身份，客户端据此识别“地址相同但
  // 谱系不同”的替换队列。setHeader 在 writeHead 之前调用，错误路径也会带上。
  res.setHeader(QUEUE_ID_HEADER, service.queueId);
  res.setHeader(TARGET_ID_HEADER, service.queueId);

  // 目标身份强制校验：绑定了 queueId/targetId 的客户端在每个 /api 请求上带
  // 身份头；与本队列不符时在任何业务处理（读 body/调度/落盘）之前拒绝，
  // 因此不会向“复用同一地址和状态路径的新队列”提交任务、领取任务或取控制消息。
  if (pathname.startsWith('/api/')) {
    const readReqHeader = (name: string): string | undefined => {
      const v = req.headers[name.toLowerCase()];
      return Array.isArray(v) ? v[0] : v;
    };
    const boundId =
      readReqHeader(QUEUE_ID_REQUEST_HEADER) ?? readReqHeader(TARGET_ID_REQUEST_HEADER);
    if (typeof boundId === 'string' && boundId.trim() !== '' && boundId !== service.queueId) {
      throw new HttpError(
        409,
        TARGET_MISMATCH_CODE,
        `队列目标不符：请求绑定的队列身份 ${boundId} 与当前队列 ${service.queueId} 不一致；` +
          `该地址(${config.host}:${config.port})或状态文件(${config.dataFile})可能已被另一个新队列复用，已拒绝本次操作`,
        {
          expectedQueueId: boundId,
          queueId: service.queueId,
          targetId: service.queueId,
          dataFile: config.dataFile,
          host: config.host,
          port: config.port,
        },
      );
    }
  }

  if (method === 'GET' && (pathname === '/' || pathname === '/api')) {
    sendJson(res, 200, {
      service: 'quota-yield-queue',
      status: 'ok',
      serverTime: Date.now(),
      queueId: service.queueId,
      targetId: service.queueId,
      target: service.targetInfo(),
      config: {
        host: config.host,
        port: config.port,
        capacity: config.capacity,
        leaseTtlMs: config.leaseTtlMs,
        heartbeatMs: config.heartbeatMs,
        reaperIntervalMs: config.reaperIntervalMs,
        dataFile: config.dataFile,
      },
      endpoints: [
        'GET  /health',
        'GET  /api/stats',
        'POST /api/tasks            {input, quota}',
        'GET  /api/tasks',
        'GET  /api/tasks/:id',
        'POST /api/claim            {workerId, concurrency?}',
        'POST /api/leases/:id/renew   {workerId, token}',
        'POST /api/leases/:id/complete {workerId, token, ok, result?, error?}',
        'POST /api/leases/:id/ended    {workerId, token, reason?, signal?, exitCode?, note?}',
        'GET  /api/workers/:workerId/controls',
      ],
    });
    return;
  }

  if (method === 'GET' && pathname === '/health') {
    sendJson(res, 200, {
      ok: true,
      serverTime: Date.now(),
      pid: process.pid,
      queueId: service.queueId,
      targetId: service.queueId,
      queueCreatedAt: service.state.queueCreatedAt,
      dataFile: config.dataFile,
      url: `http://${config.host}:${config.port}`,
    });
    return;
  }

  if (method === 'GET' && pathname === '/api/stats') {
    sendJson(res, 200, service.stats());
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

  // POST /api/claim
  if (method === 'POST' && pathname === '/api/claim') {
    const body = await readJsonBody(req);
    const outcome = service.claim(String(body?.workerId ?? ''), body?.concurrency);
    if (!outcome) {
      res.writeHead(204);
      res.end();
      return;
    }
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

  // GET /api/workers/:workerId/controls
  m = pathname.match(/^\/api\/workers\/([^/]+)\/controls$/);
  if (method === 'GET' && m) {
    const msgs = service.pollControls(decodeURIComponent(m[1]));
    sendJson(res, 200, { controls: msgs });
    return;
  }

  sendJson(res, 404, { error: { code: 'NOT_FOUND', message: `无此路由: ${method} ${pathname}` } });
}

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  const data = JSON.stringify(payload);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(data),
    'Cache-Control': 'no-store',
  });
  res.end(data);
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
      `[server] 队列身份 queueId=${service.queueId}（状态谱系稳定标识；客户端可用 --queue-id 绑定，替换队列将被识别为目标不符）`,
    );
    console.log(
      `[server] 数据文件=${config.dataFile} 总额度=${config.capacity} 租约TTL=${config.leaseTtlMs}ms 续租间隔=${config.heartbeatMs}ms 扫描=${config.reaperIntervalMs}ms`,
    );
    const s = service.stats();
    console.log(
      `[server] 恢复状态: 任务=${Object.keys(store.state.tasks).length} 排队=${s.queuedCount} 执行中=${s.runningCount} 已完成=${s.succeededCount + s.failedCount} 超时租约=${recovered}`,
    );
  });

  const shutdown = (sig: string) => {
    console.log(`[server] 收到 ${sig}，停止服务（状态已逐次同步落盘）`);
    clearInterval(reaper);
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
