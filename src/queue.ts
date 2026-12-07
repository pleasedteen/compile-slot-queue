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
import {
  MAX_YIELDS_PER_HEAD,
  type ControlMessage,
  type LeaseRecord,
  type PublicTask,
  type QueueStats,
  type TaskEvent,
  type TaskRecord,
  type TaskResult,
  type TaskTimelineView,
  type WorkerObservationType,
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
  constructor(
    readonly store: StateStore,
    readonly config: ServerConfig,
  ) {}

  get state() {
    return this.store.state;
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

    const totals = this.quotaTotals();
    const available = this.config.capacity - totals.held;
    const queued = Object.values(s.tasks)
      .filter((t) => t.status === 'queued')
      .sort((a, b) => a.seq - b.seq);

    if (queued.length === 0 || available <= 0) {
      return null;
    }

    const head = queued[0];
    let chosen: TaskRecord = head;
    let yielded = false;
    let headForYield: TaskRecord | undefined;

    if (head.quota > available) {
      if (head.yieldCount >= MAX_YIELDS_PER_HEAD) {
        // 让行额度已用尽：空出的额度留给队首，不允许后续任务插队
        return null;
      }
      const bypass = queued.slice(1).find((t) => t.quota <= available);
      if (!bypass) {
        // 没有任何后续任务放得进，不发出让行许可
        return null;
      }
      head.yieldCount += 1;
      head.updatedAt = now;
      chosen = bypass;
      yielded = true;
      headForYield = head;
    }

    const lease = this.createLease(chosen, workerId, now);
    this.store.save();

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
    // 派发事件：确定性 id，与租约一一对应，重启/重放都不会重复
    this.appendEvent(
      {
        id: this.serverEventId(lease.id, 'dispatched'),
        taskId: task.id,
        leaseId: lease.id,
        epoch: lease.epoch,
        type: 'dispatched',
        occurredAt: now,
        recordedAt: now,
        source: 'server',
        workerId,
      },
      false,
    );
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
      this.rejectLateResult(task, lease, now, 'LEASE_EXPIRED', '租约已超时，结果不予接受；请确认执行已结束');
    }
    if (lease.status !== 'active') {
      this.rejectLateResult(
        task,
        lease,
        now,
        'LEASE_FENCED',
        `租约已失效（${lease.status}），结果不予接受`,
        { leaseStatus: lease.status, epoch: lease.epoch },
      );
    }
    if (now > lease.expiresAt) {
      lease.status = 'expired';
      lease.expiredAt = now;
      this.pushCancel(task, lease, 'lease-timeout-on-complete', false);
      this.rejectLateResult(task, lease, now, 'LEASE_EXPIRED', '租约已超时，结果不予接受；请确认执行已结束');
    }
    // 双重保险：当前指针必须仍是该租约
    if (task.currentLeaseId !== lease.id || task.status !== 'running') {
      this.rejectLateResult(task, lease, now, 'LEASE_FENCED', '该租约已不是任务的当前租约');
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
    // 结果实际接收事件（与状态转移同一次落盘，保证一致）
    this.appendEvent(
      {
        id: this.serverEventId(lease.id, 'result-accepted'),
        taskId: task.id,
        leaseId: lease.id,
        epoch: lease.epoch,
        type: 'result-accepted',
        occurredAt: now,
        recordedAt: now,
        source: 'server',
        workerId,
        detail: { ok: payload.ok },
      },
      false,
    );
    this.store.save();
    return publicTask(task);
  }

  /**
   * 迟到结果的统一拒绝路径：只记录 result-rejected 观测事件，
   * 不改变租约状态机与配额记账（expired 租约仍占额度，必须等 ended 确认）。
   */
  private rejectLateResult(
    task: TaskRecord,
    lease: LeaseRecord,
    now: number,
    code: string,
    message: string,
    extra?: Record<string, unknown>,
  ): never {
    this.appendEvent(
      {
        id: this.serverEventId(lease.id, 'result-rejected'),
        taskId: task.id,
        leaseId: lease.id,
        epoch: lease.epoch,
        type: 'result-rejected',
        occurredAt: now,
        recordedAt: now,
        source: 'server',
        workerId: lease.workerId,
        detail: { code, ...(extra ?? {}) },
      },
      true,
    );
    throw new HttpError(409, code, message, extra);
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
    return { task: publicTask(task), lease: stripToken(lease), requeued, idempotent: false };
  }

  // ---------------------------------------------------------------- 时间线观测

  /**
   * 接收 worker 对一次执行的实际启停观测（compile-started / compile-exited）。
   *
   * 关键语义：
   *  - 只记录“事实观测”，**不改变租约状态、不释放额度、不接受结果**：
   *    迟到的观测不能让过期结果被接收，也不能提前释放尚未确认结束的执行额度；
   *  - 仍校验 workerId + token，保证只有原租约持有者能写这条租约的时间线；
   *  - 即使租约已 expired/ended/completed 也照常记录（断连期间的事件会晚到）；
   *  - 幂等：同一 (leaseId,type) 的确定性 id 只落一次，重送返回 duplicate=true；
   *  - 事件归属原租约：乱序到达也只按 leaseId 归位，展示时按 occurredAt 排序。
   */
  recordObservation(
    leaseId: string,
    workerId: string,
    token: string,
    body: { eventId?: unknown; type?: unknown; occurredAt?: unknown; detail?: unknown },
  ): { event: TaskEvent; duplicate: boolean } {
    const { task, lease } = this.findLease(leaseId);
    this.authorize(lease, workerId, token);

    const type = body.type;
    if (type !== 'compile-started' && type !== 'compile-exited') {
      throw new HttpError(400, 'BAD_EVENT_TYPE', `不支持的观测事件类型: ${String(type)}`);
    }
    const occurredAt =
      typeof body.occurredAt === 'number' && Number.isFinite(body.occurredAt)
        ? Math.trunc(body.occurredAt)
        : Date.now();

    // 幂等键以租约+类型为准：同一执行纪元的同一实际事件只有一条记录；
    // 客户端自带 eventId 仅作为附带信息，不参与去重，避免伪造重复。
    const eventId = this.workerEventId(lease.id, type);
    const existing = this.state.events.find((e) => e.id === eventId);
    if (existing) {
      return { event: existing, duplicate: true };
    }

    const event: TaskEvent = {
      id: eventId,
      taskId: task.id,
      leaseId: lease.id,
      epoch: lease.epoch,
      type,
      occurredAt,
      recordedAt: Date.now(),
      source: `worker:${workerId}`,
      workerId,
      detail:
        body.detail && typeof body.detail === 'object' && !Array.isArray(body.detail)
          ? (body.detail as Record<string, unknown>)
          : undefined,
    };
    this.appendEvent(event, true);
    return { event, duplicate: false };
  }

  /** 任务时间线视图：按租约纪元分组，缺证据的时间点为 null（CLI 显示“待确认”） */
  timeline(taskId: string, now: number = Date.now()): TaskTimelineView {
    const task = this.getTask(taskId);
    const events = this.state.events
      .filter((e) => e.taskId === task.id)
      .sort((a, b) => a.occurredAt - b.occurredAt || a.id.localeCompare(b.id));

    const leases = task.leases.map((lease) => {
      const mine = events.filter((e) => e.leaseId === lease.id);
      const findTime = (type: TaskEvent['type']): number | null =>
        mine.find((e) => e.type === type)?.occurredAt ?? null;
      const view = {
        leaseId: lease.id,
        epoch: lease.epoch,
        workerId: lease.workerId,
        leaseStatus: lease.status,
        dispatchedAt: lease.createdAt,
        startedAt: findTime('compile-started'),
        exitedAt: findTime('compile-exited'),
        resultAcceptedAt: findTime('result-accepted'),
        resultRejectedAt: findTime('result-rejected'),
        events: mine,
      };
      return view;
    });

    return {
      taskId: task.id,
      seq: task.seq,
      status: task.status,
      quota: task.quota,
      serverTime: now,
      leases,
      events,
    };
  }

  // ---------------------------------------------------------------- 事件存储

  /** 追加事件并按 id 去重（幂等）。save=false 时由调用方合并到同一次落盘。 */
  private appendEvent(event: TaskEvent, save: boolean): void {
    const s = this.state;
    if (s.events.some((e) => e.id === event.id)) return;
    s.events.push(event);
    if (save) this.store.save();
  }

  private serverEventId(leaseId: string, type: string): string {
    return `srv:${leaseId}:${type}`;
  }

  private workerEventId(leaseId: string, type: WorkerObservationType): string {
    return `wkr:${leaseId}:${type}`;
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
    if (changed) this.store.save();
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
