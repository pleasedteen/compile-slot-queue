/**
 * QueueService：队列的全部状态转移与调度规则。
 *
 * 线程模型：Node 单线程；HTTP 层在读完 body 后同步调用本类方法，
 * 每个方法内部完成“选择 -> 改状态 -> 落盘”，因此多个 claim/complete
 * 之间不会出现交错，无需额外锁。
 *
 * 配额记账（关键不变量）：
 *   heldQuota = Σ 持有中租约(active 或 expired)所属任务的 quota。
 *   租约只有在 completed（结果被接受）或 ended（旧执行确认结束）后才释放。
 *   租约过期并不立即释放配额——旧执行可能还在跑，必须等结束确认，
 *   这样任意时刻“实际/可能在跑”的任务额度之和不会超过 capacity。
 */
import type { ServerConfig } from './config';
import { StateStore } from './store';
import { QueueMetrics } from './metrics';
import {
  MAX_YIELDS_PER_HEAD,
  type ControlMessage,
  type LeaseRecord,
  type PublicTask,
  type QueueStats,
  type TaskRecord,
  type TaskResult,
} from './types';
import { newControlId, newLeaseId, newToken } from './util';

export class HttpError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: string,
    message: string,
    public readonly extra?: Record<string, unknown>,
  ) {
    super(message);
    this.name = 'HttpError';
  }
}

export interface ClaimOutcome {
  task: PublicTask;
  lease: LeaseRecord; // 含 token，仅通过 claim 响应返回给领取者
  heartbeatMs: number;
  /** 本次是否发生了让行（队首让路给后续任务） */
  yielded: boolean;
  headId?: string;
  headYieldCount?: number;
}

interface QuotaTotals {
  active: number;
  draining: number;
  held: number;
}

export class QueueService {
  /** 进程内运行计数（请求/选任务/长轮询），不持久化 */
  readonly metrics = new QueueMetrics();

  /**
   * 队列变更监听者（长轮询 Hub 订阅）。任何可能让挂起 claim 变得可派、
   * 或产生新控制消息的状态转移后都会同步发出通知；监听者只做唤醒，
   * 真正的选择仍在各请求自己的同步临界区里调用 claim 完成。
   */
  private readonly changeListeners = new Set<() => void>();

  constructor(
    readonly store: StateStore,
    readonly config: ServerConfig,
  ) {}

  get state() {
    return this.store.state;
  }

  /** 订阅队列变更通知；返回取消订阅函数 */
  onQueueChange(listener: () => void): () => void {
    this.changeListeners.add(listener);
    return () => {
      this.changeListeners.delete(listener);
    };
  }

  private emitQueueChange(): void {
    for (const listener of [...this.changeListeners]) {
      try {
        listener();
      } catch (e) {
        console.error('[queue] 变更通知监听者异常:', e);
      }
    }
  }

  // ---------------------------------------------------------------- 查询

  listTasks(): PublicTask[] {
    return Object.values(this.state.tasks)
      .sort((a, b) => a.seq - b.seq)
      .map(publicTask);
  }

  getTask(id: string): TaskRecord {
    const t = this.state.tasks[id];
    if (!t) throw new HttpError(404, 'TASK_NOT_FOUND', `任务不存在: ${id}`);
    return t;
  }

  getPublicTask(id: string): PublicTask {
    return publicTask(this.getTask(id));
  }

  stats(now: number = Date.now()): QueueStats {
    const totals = this.quotaTotals();
    const tasks = Object.values(this.state.tasks).sort((a, b) => a.seq - b.seq);
    const workers = Object.values(this.state.workers)
      .map((w) => ({
        id: w.id,
        concurrency: w.concurrency,
        activeSlots: this.workerOccupiedSlots(w.id),
        lastSeenAgoMs: Math.max(0, now - w.lastSeenAt),
      }))
      .sort((a, b) => a.id.localeCompare(b.id));

    return {
      serverTime: now,
      capacity: this.config.capacity,
      heldQuota: totals.held,
      activeQuota: totals.active,
      drainingQuota: totals.draining,
      queuedCount: tasks.filter((t) => t.status === 'queued').length,
      runningCount: tasks.filter((t) => t.status === 'running').length,
      succeededCount: tasks.filter((t) => t.status === 'succeeded').length,
      failedCount: tasks.filter((t) => t.status === 'failed').length,
      yieldPermitsUsed: tasks.reduce((n, t) => n + t.yieldCount, 0),
      workers,
      tasks: tasks.map((t) => {
        const cur = t.leases.find((l) => l.id === t.currentLeaseId) ?? t.leases[t.leases.length - 1];
        return {
          id: t.id,
          seq: t.seq,
          quota: t.quota,
          status: t.status,
          yieldCount: t.yieldCount,
          attempt: t.leases.length,
          leaseStatus: cur ? cur.status : null,
          workerId: cur ? cur.workerId : null,
        };
      }),
      metrics: this.metrics.snapshot(now),
    };
  }

  /** 服务启动时执行一次：把崩溃/重启期间已过期的 active 租约转入 expired 并下发取消 */
  recover(now: number = Date.now()): number {
    return this.reapExpired(now);
  }

  // ---------------------------------------------------------------- 提交

  submit(input: unknown, quotaRaw: unknown): PublicTask {
    if (typeof quotaRaw !== 'number' || !Number.isInteger(quotaRaw) || quotaRaw <= 0) {
      throw new HttpError(400, 'BAD_QUOTA', 'quota 必须是正整数');
    }
    const quota = quotaRaw;
    if (quota > this.config.capacity) {
      throw new HttpError(
        400,
        'QUOTA_EXCEEDS_CAPACITY',
        `任务所需额度 ${quota} 超过总额度 ${this.config.capacity}，永远无法调度`,
        { capacity: this.config.capacity },
      );
    }
    if (input === null || typeof input !== 'object' || Array.isArray(input)) {
      throw new HttpError(400, 'BAD_INPUT', 'input 必须是 JSON 对象（任务输入）');
    }

    const s = this.state;
    s.nextSeq += 1;
    const now = Date.now();
    const task: TaskRecord = {
      id: `T${s.nextSeq}`,
      seq: s.nextSeq,
      input: input as TaskRecord['input'],
      quota,
      status: 'queued',
      yieldCount: 0,
      createdAt: now,
      updatedAt: now,
      currentLeaseId: null,
      leases: [],
    };
    s.tasks[task.id] = task;
    this.store.save();
    this.emitQueueChange();
    return publicTask(task);
  }

  // ---------------------------------------------------------------- 领取 / 调度

  /**
   * 工作进程拉活。核心调度规则：
   * 1. 该 worker 必须还有空闲槽位（按其 concurrency 与名下未终结租约数）。
   * 2. 可用额度 = capacity - heldQuota（含已过期但未确认结束的租约）。
   * 3. 队列按 seq 排序，队首 H 优先：
   *    - H.quota 放得进 -> 直接派 H；
   *    - H 放不下且 H.yieldCount < 2 -> 在 H 之后找第一个放得进的任务，
   *      给 H 记一张让行许可（yieldCount+1，持久化）并派该后续任务；
   *    - H 放不下且让行已用完 -> 不绕过 H，本次 claim 返回空，等额度释放。
   */
  claim(workerId: string, concurrencyRaw: unknown): ClaimOutcome | null {
    if (!workerId || typeof workerId !== 'string') {
      throw new HttpError(400, 'BAD_WORKER', 'workerId 不能为空');
    }
    const concurrency =
      typeof concurrencyRaw === 'number' && Number.isInteger(concurrencyRaw) && concurrencyRaw > 0
        ? concurrencyRaw
        : 1;

    const s = this.state;
    const now = Date.now();
    const existingWorker = s.workers[workerId];
    s.workers[workerId] = {
      id: workerId,
      concurrency,
      registeredAt: existingWorker?.registeredAt ?? now,
      lastSeenAt: now,
    };

    const occupied = this.workerOccupiedSlots(workerId);
    if (occupied >= concurrency) {
      // 仅更新内存中的 lastSeen，避免空闲轮询每秒刷盘
      return null;
    }

    // 进入真正的调度选择段：计一次“服务端选任务”。
    // 长轮询下每个挂起请求在到达时选一次、被事件唤醒后再选一次；
    // 挂起等待本身不会在定时器里空转选择。
    this.metrics.selectionRuns += 1;

    const totals = this.quotaTotals();
    const available = this.config.capacity - totals.held;
    const queued = Object.values(s.tasks)
      .filter((t) => t.status === 'queued')
      .sort((a, b) => a.seq - b.seq);

    if (queued.length === 0 || available <= 0) {
      this.metrics.emptySelections += 1;
      return null;
    }

    const head = queued[0];
    let chosen: TaskRecord = head;
    let yielded = false;
    let headForYield: TaskRecord | undefined;

    if (head.quota > available) {
      if (head.yieldCount >= MAX_YIELDS_PER_HEAD) {
        // 让行额度已用尽：空出的额度留给队首，不允许后续任务插队
        this.metrics.emptySelections += 1;
        return null;
      }
      const bypass = queued.slice(1).find((t) => t.quota <= available);
      if (!bypass) {
        // 没有任何后续任务放得进，不发出让行许可
        this.metrics.emptySelections += 1;
        return null;
      }
      head.yieldCount += 1;
      head.updatedAt = now;
      this.metrics.yieldsIssued += 1;
      chosen = bypass;
      yielded = true;
      headForYield = head;
    }

    const lease = this.createLease(chosen, workerId, now);
    this.store.save();
    this.metrics.dispatches += 1;
    // 派发改变了额度占用，唤醒其他挂起等待者重新评估（它们大概率仍为空并继续挂起）
    this.emitQueueChange();

    return {
      task: publicTask(chosen),
      lease,
      heartbeatMs: this.config.heartbeatMs,
      yielded,
      headId: headForYield?.id,
      headYieldCount: headForYield?.yieldCount,
    };
  }

  private createLease(task: TaskRecord, workerId: string, now: number): LeaseRecord {
    const lease: LeaseRecord = {
      id: newLeaseId(),
      epoch: task.leases.length + 1,
      workerId,
      token: newToken(),
      status: 'active',
      createdAt: now,
      expiresAt: now + this.config.leaseTtlMs,
      ttlMs: this.config.leaseTtlMs,
      heartbeatMs: this.config.heartbeatMs,
      renewCount: 0,
    };
    task.leases.push(lease);
    task.status = 'running';
    task.currentLeaseId = lease.id;
    task.updatedAt = now;
    return lease;
  }

  // ---------------------------------------------------------------- 续租

  renew(leaseId: string, workerId: string, token: string): { expiresAt: number; heartbeatMs: number; ttlMs: number } {
    const { task, lease } = this.findLease(leaseId);
    this.authorize(lease, workerId, token);
    const now = Date.now();
    if (lease.status !== 'active') {
      throw new HttpError(409, 'LEASE_NOT_ACTIVE', `租约状态为 ${lease.status}，不能续租`, {
        leaseStatus: lease.status,
      });
    }
    if (now > lease.expiresAt) {
      // 扫描器还没来得及处理的边界情况：按超时处理
      lease.status = 'expired';
      lease.expiredAt = now;
      this.pushCancel(task, lease, 'lease-timeout-on-renew');
      this.store.save();
      this.emitQueueChange(); // 新控制消息已入队，唤醒 controls 长轮询
      throw new HttpError(409, 'LEASE_EXPIRED', '租约已超时，请停止本次执行并确认结束');
    }
    lease.expiresAt = now + lease.ttlMs;
    lease.renewCount += 1;
    lease.lastRenewedAt = now;
    task.updatedAt = now;
    this.store.save();
    return { expiresAt: lease.expiresAt, heartbeatMs: this.config.heartbeatMs, ttlMs: lease.ttlMs };
  }

  // ---------------------------------------------------------------- 结果提交（fencing）

  /**
   * 提交执行结果。只接受“仍有效的当次租约”：
   * token/worker 必须匹配，且租约 status=active 且未过 expiresAt。
   * 旧纪元租约（已超时/已被接手）的提交一律 409 拒绝。
   */
  complete(
    leaseId: string,
    workerId: string,
    token: string,
    payload: { ok: boolean; result?: TaskResult; error?: string },
  ): PublicTask {
    const { task, lease } = this.findLease(leaseId);
    this.authorize(lease, workerId, token);
    const now = Date.now();

    if (lease.status === 'expired') {
      throw new HttpError(409, 'LEASE_EXPIRED', '租约已超时，结果不予接受；请确认执行已结束');
    }
    if (lease.status !== 'active') {
      throw new HttpError(409, 'LEASE_FENCED', `租约已失效（${lease.status}），结果不予接受`, {
        leaseStatus: lease.status,
        epoch: lease.epoch,
      });
    }
    if (now > lease.expiresAt) {
      lease.status = 'expired';
      lease.expiredAt = now;
      this.pushCancel(task, lease, 'lease-timeout-on-complete');
      this.store.save();
      this.emitQueueChange();
      throw new HttpError(409, 'LEASE_EXPIRED', '租约已超时，结果不予接受；请确认执行已结束');
    }
    // 双重保险：当前指针必须仍是该租约
    if (task.currentLeaseId !== lease.id || task.status !== 'running') {
      throw new HttpError(409, 'LEASE_FENCED', '该租约已不是任务的当前租约');
    }

    lease.status = 'completed';
    lease.endedAt = now;
    lease.endReason = payload.ok ? 'result-accepted' : 'reported-failure';
    task.updatedAt = now;
    task.finishedAt = now;

    if (payload.ok) {
      // 以服务端租约纪元为准，覆盖 worker 自带的 attempt（fencing 的一部分）
      const incoming = payload.result;
      const result: TaskResult = {
        ...(incoming ?? {}),
        attempt: lease.epoch,
        output: incoming?.output ?? `task ${task.id} finished without output`,
        durationMs: incoming?.durationMs ?? Math.max(0, now - task.createdAt),
      };
      task.status = 'succeeded';
      task.result = result;
      task.error = undefined;
    } else {
      task.status = 'failed';
      task.error = payload.error ?? '工作进程报告执行失败';
    }
    this.store.save();
    // 结果被接受 -> 租约 completed、配额释放：立即唤醒挂起的 claim 等待者
    this.emitQueueChange();
    return publicTask(task);
  }

  /**
   * 旧执行结束确认（通常由工作进程杀死子进程并等待 exit 后调用）。
   * 即使租约已 expired，持有 token 的原 worker 仍可确认；确认后配额释放、
   * 任务重新进入队尾? —— 不，重新进入原队列位置（按原 seq 参与排序，
   * 即回到它被派发前的队首位置），yieldCount 保持不变。
   * 幂等：重复确认返回当前状态。
   */
  confirmEnded(
    leaseId: string,
    workerId: string,
    token: string,
    info: { reason?: string; signal?: string; exitCode?: number | null; note?: string },
  ): { task: PublicTask; lease: PublicLeaseLike; requeued: boolean; idempotent: boolean } {
    const { task, lease } = this.findLease(leaseId);
    this.authorize(lease, workerId, token);
    const now = Date.now();

    if (lease.status === 'ended') {
      return { task: publicTask(task), lease: stripToken(lease), requeued: false, idempotent: true };
    }
    if (lease.status === 'completed') {
      // 结果已被接受、任务已终态：结束确认是多余的，按幂等成功处理
      return { task: publicTask(task), lease: stripToken(lease), requeued: false, idempotent: true };
    }

    lease.status = 'ended';
    lease.endedAt = now;
    lease.endReason = info.reason ?? 'execution-ended-confirmed';
    lease.endSignal = info.signal ?? undefined;
    lease.endExitCode = info.exitCode ?? null;
    if (info.note) lease.endNote = info.note.slice(0, 1000);

    let requeued = false;
    if (task.status === 'running' && task.currentLeaseId === lease.id) {
      // 配额此刻才真正回收；任务以原 seq 重新排队，让行计数继续累计
      task.status = 'queued';
      task.currentLeaseId = null;
      task.updatedAt = now;
      requeued = true;
    }
    this.store.save();
    // 旧执行确认结束 -> 配额此刻才回收、任务按原 seq 重新排队：
    // 立即唤醒挂起的 claim 等待者，保证 500ms 内派发给有空槽的 worker
    this.emitQueueChange();
    return { task: publicTask(task), lease: stripToken(lease), requeued, idempotent: false };
  }

  // ---------------------------------------------------------------- 控制通道

  /** 工作进程拉取发给自己的控制消息（如租约超时后的 cancel-lease），取走即删 */
  pollControls(workerId: string): ControlMessage[] {
    const s = this.state;
    const mine = s.controls.filter((c) => c.workerId === workerId);
    if (mine.length > 0) {
      s.controls = s.controls.filter((c) => c.workerId !== workerId);
      this.store.save();
    }
    return mine;
  }

  // ---------------------------------------------------------------- Reaper

  /** 扫描超时的 active 租约：置 expired、下发取消控制。不释放配额、不重排。 */
  reapExpired(now: number = Date.now()): number {
    const s = this.state;
    let expired = 0;
    let changed = false;
    for (const task of Object.values(s.tasks)) {
      for (const lease of task.leases) {
        if (lease.status === 'active' && lease.expiresAt <= now) {
          lease.status = 'expired';
          lease.expiredAt = now;
          changed = true;
          expired += 1;
          this.pushCancel(task, lease, 'lease-timeout', false);
        }
      }
    }
    if (changed) {
      this.store.save();
      // 超时取消控制已入队：立即唤醒对应 worker 的 controls 长轮询
      this.emitQueueChange();
    }
    return expired;
  }

  private pushCancel(task: TaskRecord, lease: LeaseRecord, reason: string, saveAfter = true): void {
    const msg: ControlMessage = {
      id: newControlId(),
      workerId: lease.workerId,
      type: 'cancel-lease',
      leaseId: lease.id,
      epoch: lease.epoch,
      taskId: task.id,
      reason,
      createdAt: Date.now(),
    };
    this.state.controls.push(msg);
    if (saveAfter) this.store.save();
  }

  // ---------------------------------------------------------------- 记账 / 查找

  private quotaTotals(): QuotaTotals {
    let active = 0;
    let draining = 0;
    for (const task of Object.values(this.state.tasks)) {
      for (const lease of task.leases) {
        // 同一任务按构造至多有一个持有配额的租约（新租约只在重新入队后创建）
        if (lease.status === 'active') active += task.quota;
        else if (lease.status === 'expired') draining += task.quota;
      }
    }
    return { active, draining, held: active + draining };
  }

  /** 某 worker 名下尚未终结（active/expired）的租约数，用于并发槽位 */
  private workerOccupiedSlots(workerId: string): number {
    let n = 0;
    for (const task of Object.values(this.state.tasks)) {
      for (const lease of task.leases) {
        if (
          lease.workerId === workerId &&
          (lease.status === 'active' || lease.status === 'expired')
        ) {
          n += 1;
        }
      }
    }
    return n;
  }

  private findLease(leaseId: string): { task: TaskRecord; lease: LeaseRecord } {
    for (const task of Object.values(this.state.tasks)) {
      const lease = task.leases.find((l) => l.id === leaseId);
      if (lease) return { task, lease };
    }
    throw new HttpError(404, 'LEASE_NOT_FOUND', `租约不存在: ${leaseId}`);
  }

  private authorize(lease: LeaseRecord, workerId: string, token: string): void {
    if (typeof workerId !== 'string' || lease.workerId !== workerId) {
      throw new HttpError(403, 'WORKER_MISMATCH', '租约属于其他工作进程');
    }
    if (typeof token !== 'string' || token !== lease.token) {
      throw new HttpError(403, 'INVALID_LEASE_TOKEN', '租约令牌无效');
    }
  }
}

/** 查询视图：去掉 token */
export function publicTask(task: TaskRecord): PublicTask {
  const { ...rest } = task;
  return {
    ...rest,
    leases: task.leases.map(stripToken),
  };
}

type PublicLeaseLike = Omit<LeaseRecord, 'token'>;

function stripToken(lease: LeaseRecord): PublicLeaseLike {
  const { token: _token, ...pub } = lease;
  return pub;
}
