/**
 * QueueService：队列的全部状态转移与调度规则。
 *
 * 线程/进程模型：
 *   Node 单线程；双入口高可用部署时，同一台执行机上的两个队列服务进程
 *   （两个 HTTP 入口）共用同一个状态文件。每个状态转移都通过
 *   StateStore.transact() 在跨进程文件锁内完成“重新加载 -> 改状态 ->
 *   原子落盘”，因此两个入口之间不会出现交错写或读到旧快照，
 *   队首顺序、让行计数、额度、租约在两个入口上严格一致。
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
  type ClaimRecord,
  type ClusterConfig,
  type ControlMessage,
  type LeaseRecord,
  type PersistentState,
  type PublicTask,
  type QueueStats,
  type TaskRecord,
  type TaskResult,
} from './types';
import { newClaimId, newControlId, newLeaseId, newToken } from './util';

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
  /** true 表示这是同一 claimId 的幂等重试，返回的是此前已派发的原租约 */
  replay: boolean;
  claimId: string;
}

interface QuotaTotals {
  active: number;
  draining: number;
  held: number;
}

/** 幂等 claim 记录的保留上限与最长保留时间 */
const MAX_CLAIM_RECORDS = 2000;
const CLAIM_RECORD_TTL_MS = 24 * 60 * 60 * 1000;

export class QueueService {
  constructor(
    readonly store: StateStore,
    readonly config: ServerConfig,
  ) {}

  // ------------------------------------------------ 生效配置（双入口共享）

  /**
   * 首个入口首次初始化状态文件时把集群配置持久化；之后任何入口都以
   * 文件中的值为准，保证两个入口共用同一 capacity/TTL/heartbeat。
   * 返回 true 表示本入口的启动参数与已持久化的集群配置不一致（仅告警）。
   */
  initClusterConfig(): { mismatched: boolean; persisted: ClusterConfig } {
    return this.store.transact((s) => {
      if (!s.cluster) {
        s.cluster = {
          capacity: this.config.capacity,
          leaseTtlMs: this.config.leaseTtlMs,
          heartbeatMs: this.config.heartbeatMs,
          killGraceMs: this.config.killGraceMs,
          createdAt: Date.now(),
        };
        return { mismatched: false, persisted: s.cluster };
      }
      const c = s.cluster;
      const mismatched =
        c.capacity !== this.config.capacity ||
        c.leaseTtlMs !== this.config.leaseTtlMs ||
        c.heartbeatMs !== this.config.heartbeatMs;
      return { mismatched, persisted: c };
    });
  }

  private effectiveCapacity(s: PersistentState): number {
    return s.cluster?.capacity ?? this.config.capacity;
  }

  private effectiveTtl(s: PersistentState): number {
    return s.cluster?.leaseTtlMs ?? this.config.leaseTtlMs;
  }

  private effectiveHeartbeat(s: PersistentState): number {
    return s.cluster?.heartbeatMs ?? this.config.heartbeatMs;
  }

  // ---------------------------------------------------------------- 查询

  listTasks(): PublicTask[] {
    return this.store.readView((s) =>
      Object.values(s.tasks)
        .sort((a, b) => a.seq - b.seq)
        .map(publicTask),
    );
  }

  getTask(id: string): TaskRecord {
    return this.store.readView((s) => {
      const t = s.tasks[id];
      if (!t) throw new HttpError(404, 'TASK_NOT_FOUND', `任务不存在: ${id}`);
      return t;
    });
  }

  getPublicTask(id: string): PublicTask {
    return publicTask(this.getTask(id));
  }

  stats(now: number = Date.now()): QueueStats {
    return this.store.readView((s) => {
      const totals = this.quotaTotals(s);
      const tasks = Object.values(s.tasks).sort((a, b) => a.seq - b.seq);
      const workers = Object.values(s.workers)
        .map((w) => ({
          id: w.id,
          concurrency: w.concurrency,
          activeSlots: this.workerOccupiedSlots(s, w.id),
          lastSeenAgoMs: Math.max(0, now - w.lastSeenAt),
        }))
        .sort((a, b) => a.id.localeCompare(b.id));

      return {
        serverTime: now,
        capacity: this.effectiveCapacity(s),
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
    });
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
    if (input === null || typeof input !== 'object' || Array.isArray(input)) {
      throw new HttpError(400, 'BAD_INPUT', 'input 必须是 JSON 对象（任务输入）');
    }

    return this.store.transact((s) => {
      if (quota > this.effectiveCapacity(s)) {
        throw new HttpError(
          400,
          'QUOTA_EXCEEDS_CAPACITY',
          `任务所需额度 ${quota} 超过总额度 ${this.effectiveCapacity(s)}，永远无法调度`,
          { capacity: this.effectiveCapacity(s) },
        );
      }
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
      return publicTask(task);
    });
  }

  // ---------------------------------------------------------------- 领取 / 调度

  /**
   * 工作进程拉活（幂等）。
   *
   * claimId 是 worker 为“一次拉活意图”生成的幂等键：
   *   - 首次见到 claimId：正常调度，派发结果（任务+租约）连同 claimId 持久化；
   *   - 同一 claimId 重试（典型场景：领活成功但 HTTP 回包丢失，worker 换入口
   *     重试同一次领取）：若原租约仍有效（active），原样返回同一条租约
   *     （replay=true），任务只开跑一次、让行最多记一次；
   *   - 若原租约已过期（回包丢失且一直无人续租的幻影派发），先把它结束并
   *     回收额度/重新排队，再把本次请求当作新的拉活处理。
   *
   * 核心调度规则：
   * 1. 该 worker 必须还有空闲槽位（按其 concurrency 与名下未终结租约数）。
   * 2. 可用额度 = capacity - heldQuota（含已过期但未确认结束的租约）。
   * 3. 队列按 seq 排序，队首 H 优先：
   *    - H.quota 放得进 -> 直接派 H；
   *    - H 放不下且 H.yieldCount < 2 -> 在 H 之后找第一个放得进的任务，
   *      给 H 记一张让行许可（yieldCount+1，持久化）并派该后续任务；
   *    - H 放不下且让行已用完 -> 不绕过 H，本次 claim 返回空，等额度释放。
   */
  claim(workerId: string, concurrencyRaw: unknown, claimIdRaw?: unknown): ClaimOutcome | null {
    if (!workerId || typeof workerId !== 'string') {
      throw new HttpError(400, 'BAD_WORKER', 'workerId 不能为空');
    }
    const concurrency =
      typeof concurrencyRaw === 'number' && Number.isInteger(concurrencyRaw) && concurrencyRaw > 0
        ? concurrencyRaw
        : 1;
    const claimId =
      typeof claimIdRaw === 'string' && claimIdRaw.length > 0 && claimIdRaw.length <= 200
        ? claimIdRaw
        : newClaimId();

    return this.store.transact((s) => {
      const now = Date.now();
      this.pruneClaimRecords(s, now);

      // ---- 幂等重放：同一 claimId 此前已成功派发 ----
      const prior = s.claims[claimId];
      if (prior) {
        const priorTask = s.tasks[prior.taskId];
        const priorLease = priorTask?.leases.find((l) => l.id === prior.leaseId);
        if (priorTask && priorLease && priorLease.workerId === workerId) {
          if (priorLease.status === 'active') {
            // 原租约仍有效：拿回同一条租约，绝不二次派发、不重复记让行
            return this.buildClaimOutcome(s, priorTask, priorLease, false, true, claimId);
          }
          if (priorLease.status === 'expired') {
            // 幻影派发：回包丢了且租约已超时。结束它、回收额度、任务重新排队，
            // 然后按新的拉活意图继续往下走（可能立刻重新派给该 worker）。
            this.closePhantomLease(s, priorTask, priorLease, now);
            delete s.claims[claimId];
          } else {
            // completed/ended：该 claim 已终结，删除旧记录后按新拉活意图处理
            delete s.claims[claimId];
          }
        } else {
          // 记录指向的任务/租约已不存在或 worker 不匹配：丢弃脏记录
          delete s.claims[claimId];
        }
      }

      // ---- worker 注册 / 心跳（空闲轮询不落盘：无变化时 transact 跳过 persist）----
      const existingWorker = s.workers[workerId];
      s.workers[workerId] = {
        id: workerId,
        concurrency,
        registeredAt: existingWorker?.registeredAt ?? now,
        lastSeenAt: now,
      };

      const occupied = this.workerOccupiedSlots(s, workerId);
      if (occupied >= concurrency) {
        return null;
      }

      const totals = this.quotaTotals(s);
      const available = this.effectiveCapacity(s) - totals.held;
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

      const lease = this.createLease(s, chosen, workerId, now);

      // 派发结果与 claimId 一起持久化：回包丢失后任意入口都能识别这次领取
      const record: ClaimRecord = {
        claimId,
        workerId,
        taskId: chosen.id,
        leaseId: lease.id,
        createdAt: now,
      };
      s.claims[claimId] = record;

      return this.buildClaimOutcome(s, chosen, lease, yielded, false, claimId, headForYield);
    });
  }

  private buildClaimOutcome(
    s: PersistentState,
    task: TaskRecord,
    lease: LeaseRecord,
    yielded: boolean,
    replay: boolean,
    claimId: string,
    headForYield?: TaskRecord,
  ): ClaimOutcome {
    return {
      task: publicTask(task),
      lease,
      heartbeatMs: this.effectiveHeartbeat(s),
      yielded,
      headId: headForYield?.id,
      headYieldCount: headForYield?.yieldCount,
      replay,
      claimId,
    };
  }

  /** 回包丢失导致的幻影租约超时收尾：置 ended、释放配额、任务按原 seq 重新排队 */
  private closePhantomLease(s: PersistentState, task: TaskRecord, lease: LeaseRecord, now: number): void {
    lease.status = 'ended';
    lease.endedAt = now;
    lease.endReason = 'claim-response-lost-reaper';
    lease.endNote = 'claim 回包丢失且租约超时，由幂等重试自动收尾';
    if (task.status === 'running' && task.currentLeaseId === lease.id) {
      task.status = 'queued';
      task.currentLeaseId = null;
      task.updatedAt = now;
    }
  }

  private pruneClaimRecords(s: PersistentState, now: number): void {
    for (const [id, rec] of Object.entries(s.claims)) {
      const task = s.tasks[rec.taskId];
      const lease = task?.leases.find((l) => l.id === rec.leaseId);
      const terminal = lease && (lease.status === 'completed' || lease.status === 'ended');
      const aged = now - rec.createdAt > CLAIM_RECORD_TTL_MS;
      if (terminal || aged || !task || !lease) {
        delete s.claims[id];
      }
    }
    const keys = Object.keys(s.claims);
    if (keys.length > MAX_CLAIM_RECORDS) {
      // 超上限时按创建时间淘汰最老的记录
      keys
        .sort((a, b) => s.claims[a].createdAt - s.claims[b].createdAt)
        .slice(0, keys.length - MAX_CLAIM_RECORDS)
        .forEach((k) => delete s.claims[k]);
    }
  }

  private createLease(s: PersistentState, task: TaskRecord, workerId: string, now: number): LeaseRecord {
    const ttl = this.effectiveTtl(s);
    const lease: LeaseRecord = {
      id: newLeaseId(),
      epoch: task.leases.length + 1,
      workerId,
      token: newToken(),
      status: 'active',
      createdAt: now,
      expiresAt: now + ttl,
      ttlMs: ttl,
      heartbeatMs: this.effectiveHeartbeat(s),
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
    return this.store.transact((s) => {
      const { task, lease } = this.findLease(s, leaseId);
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
        this.pushCancel(s, task, lease, 'lease-timeout-on-renew');
        throw new HttpError(409, 'LEASE_EXPIRED', '租约已超时，请停止本次执行并确认结束');
      }
      lease.expiresAt = now + lease.ttlMs;
      lease.renewCount += 1;
      lease.lastRenewedAt = now;
      task.updatedAt = now;
      return { expiresAt: lease.expiresAt, heartbeatMs: this.effectiveHeartbeat(s), ttlMs: lease.ttlMs };
    });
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
    return this.store.transact((s) => {
      const { task, lease } = this.findLease(s, leaseId);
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
        this.pushCancel(s, task, lease, 'lease-timeout-on-complete');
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
      this.forgetClaimsOf(s, lease.id);
      return publicTask(task);
    });
  }

  /**
   * 旧执行结束确认（通常由工作进程杀死子进程并等待 exit 后调用）。
   * 即使租约已 expired，持有 token 的原 worker 仍可确认；确认后配额释放、
   * 任务重新进入原队列位置（按原 seq 参与排序，即回到它被派发前的队首位置），
   * yieldCount 保持不变。
   * 幂等：重复确认返回当前状态。
   */
  confirmEnded(
    leaseId: string,
    workerId: string,
    token: string,
    info: { reason?: string; signal?: string; exitCode?: number | null; note?: string },
  ): { task: PublicTask; lease: PublicLeaseLike; requeued: boolean; idempotent: boolean } {
    return this.store.transact((s) => {
      const { task, lease } = this.findLease(s, leaseId);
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
      this.forgetClaimsOf(s, lease.id);
      return { task: publicTask(task), lease: stripToken(lease), requeued, idempotent: false };
    });
  }

  // ---------------------------------------------------------------- 控制通道

  /** 工作进程拉取发给自己的控制消息（如租约超时后的 cancel-lease），取走即删 */
  pollControls(workerId: string): ControlMessage[] {
    return this.store.transact((s) => {
      const mine = s.controls.filter((c) => c.workerId === workerId);
      if (mine.length > 0) {
        s.controls = s.controls.filter((c) => c.workerId !== workerId);
      }
      return mine;
    });
  }

  // ---------------------------------------------------------------- Reaper

  /** 扫描超时的 active 租约：置 expired、下发取消控制。不释放配额、不重排。 */
  reapExpired(now: number = Date.now()): number {
    return this.store.transact((s) => {
      let expired = 0;
      for (const task of Object.values(s.tasks)) {
        for (const lease of task.leases) {
          if (lease.status === 'active' && lease.expiresAt <= now) {
            lease.status = 'expired';
            lease.expiredAt = now;
            expired += 1;
            this.pushCancel(s, task, lease, 'lease-timeout');
          }
        }
      }
      return expired;
    });
  }

  private pushCancel(s: PersistentState, task: TaskRecord, lease: LeaseRecord, reason: string): void {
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
    s.controls.push(msg);
  }

  // ---------------------------------------------------------------- 记账 / 查找

  private quotaTotals(s: PersistentState): QuotaTotals {
    let active = 0;
    let draining = 0;
    for (const task of Object.values(s.tasks)) {
      for (const lease of task.leases) {
        // 同一任务按构造至多有一个持有配额的租约（新租约只在重新入队后创建）
        if (lease.status === 'active') active += task.quota;
        else if (lease.status === 'expired') draining += task.quota;
      }
    }
    return { active, draining, held: active + draining };
  }

  /** 某 worker 名下尚未终结（active/expired）的租约数，用于并发槽位 */
  private workerOccupiedSlots(s: PersistentState, workerId: string): number {
    let n = 0;
    for (const task of Object.values(s.tasks)) {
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

  private findLease(s: PersistentState, leaseId: string): { task: TaskRecord; lease: LeaseRecord } {
    for (const task of Object.values(s.tasks)) {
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

  /** 删除指向某条租约的幂等 claim 记录（终态后不再需要重放） */
  private forgetClaimsOf(s: PersistentState, leaseId: string): void {
    for (const [id, rec] of Object.entries(s.claims)) {
      if (rec.leaseId === leaseId) delete s.claims[id];
    }
  }
}

/** 查询视图：去掉 token */
export function publicTask(task: TaskRecord): PublicTask {
  return {
    ...task,
    leases: task.leases.map(stripToken),
  };
}

type PublicLeaseLike = Omit<LeaseRecord, 'token'>;

function stripToken(lease: LeaseRecord): PublicLeaseLike {
  const { token: _token, ...pub } = lease;
  return pub;
}
