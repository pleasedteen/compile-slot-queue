/**
 * 轻量运行计数（零依赖、纯内存）。
 *
 * 用途：让“空队列时 worker 反复拉活/取控制消息”的开销可观测、可测试：
 *  - recordRequest 在 HTTP 路由入口按归一化路由计数；
 *  - QueueService.claim 在真正执行调度选择时累计 selectionRuns；
 *  - LongPollHub 维护挂起等待数与断连/超时计数。
 *
 * 这些计数不参与持久化（重启归零），只用于观测与集成测试断言。
 */
import type { MetricsSnapshot } from './types';

/** 把具体路径归一化为稳定的路由键，避免按任务/租约 id 分散计数 */
export function routeKey(method: string, pathname: string): string {
  const p = pathname.replace(/\/+$/, '') || '/';
  if (p === '/health') return 'GET /health';
  if (p === '/api' || p === '/') return 'GET /api';
  if (p === '/api/stats') return 'GET /api/stats';
  if (p === '/api/metrics') return 'GET /api/metrics';
  if (p === '/api/tasks') return method === 'POST' ? 'POST /api/tasks' : 'GET /api/tasks';
  if (/^\/api\/tasks\/[^/]+$/.test(p)) return 'GET /api/tasks/:id';
  if (p === '/api/claim') return 'POST /api/claim';
  const leaseMatch = p.match(/^\/api\/leases\/[^/]+\/(renew|complete|ended)$/);
  if (leaseMatch) return `POST /api/leases/:id/${leaseMatch[1]}`;
  if (/^\/api\/workers\/[^/]+\/controls$/.test(p)) return 'GET /api/workers/:workerId/controls';
  return `${method} ${p}`;
}

export class QueueMetrics {
  readonly startedAt = Date.now();

  httpRequestsTotal = 0;
  readonly routeCounts: Record<string, number> = {};

  // 请求分类计数（与 routeCounts 同步维护，便于直接断言）
  claimRequests = 0;
  controlRequests = 0;
  tasksSubmitRequests = 0;
  tasksGetRequests = 0;
  statsRequests = 0;
  metricsRequests = 0;
  healthRequests = 0;
  leaseRequests = 0;

  // 调度选择计数
  selectionRuns = 0;
  dispatches = 0;
  emptySelections = 0;
  yieldsIssued = 0;

  // 长轮询等待状态
  claimWaiters = 0;
  controlWaiters = 0;
  longPollClaimOpened = 0;
  longPollClaimWakeRuns = 0;
  longPollClaimTimeouts = 0;
  longPollClaimAborts = 0;
  longPollControlOpened = 0;
  longPollControlTimeouts = 0;
  longPollControlAborts = 0;
  controlMessagesDelivered = 0;

  recordRequest(method: string, pathname: string): string {
    const key = routeKey(method, pathname);
    this.httpRequestsTotal += 1;
    this.routeCounts[key] = (this.routeCounts[key] ?? 0) + 1;
    switch (key) {
      case 'POST /api/claim':
        this.claimRequests += 1;
        break;
      case 'GET /api/workers/:workerId/controls':
        this.controlRequests += 1;
        break;
      case 'POST /api/tasks':
        this.tasksSubmitRequests += 1;
        break;
      case 'GET /api/tasks':
      case 'GET /api/tasks/:id':
        this.tasksGetRequests += 1;
        break;
      case 'GET /api/stats':
        this.statsRequests += 1;
        break;
      case 'GET /api/metrics':
        this.metricsRequests += 1;
        break;
      case 'GET /health':
        this.healthRequests += 1;
        break;
      default:
        if (key.startsWith('POST /api/leases/')) this.leaseRequests += 1;
        break;
    }
    return key;
  }

  snapshot(now: number = Date.now()): MetricsSnapshot {
    return {
      serverTime: now,
      startedAt: this.startedAt,
      uptimeMs: Math.max(0, now - this.startedAt),
      httpRequestsTotal: this.httpRequestsTotal,
      routeCounts: { ...this.routeCounts },
      requests: {
        total: this.httpRequestsTotal,
        claim: this.claimRequests,
        controls: this.controlRequests,
        tasksSubmit: this.tasksSubmitRequests,
        tasksGet: this.tasksGetRequests,
        stats: this.statsRequests,
        metrics: this.metricsRequests,
        health: this.healthRequests,
        leases: this.leaseRequests,
      },
      scheduler: {
        selectionRuns: this.selectionRuns,
        dispatches: this.dispatches,
        emptySelections: this.emptySelections,
        yieldsIssued: this.yieldsIssued,
        claimWaiters: this.claimWaiters,
        controlWaiters: this.controlWaiters,
        longPollClaimOpened: this.longPollClaimOpened,
        longPollClaimWakeRuns: this.longPollClaimWakeRuns,
        longPollClaimTimeouts: this.longPollClaimTimeouts,
        longPollClaimAborts: this.longPollClaimAborts,
        longPollControlOpened: this.longPollControlOpened,
        longPollControlTimeouts: this.longPollControlTimeouts,
        longPollControlAborts: this.longPollControlAborts,
        controlMessagesDelivered: this.controlMessagesDelivered,
      },
      // 扁平别名
      httpRequests: this.httpRequestsTotal,
      requestCount: this.httpRequestsTotal,
      claimRequests: this.claimRequests,
      controlRequests: this.controlRequests,
      selectionCount: this.selectionRuns,
      selectionRuns: this.selectionRuns,
      scheduleCount: this.selectionRuns,
    };
  }
}
