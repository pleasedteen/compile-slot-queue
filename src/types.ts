/**
 * 持久化队列的核心领域模型。
 *
 * 所有状态都保存在 StateStore 的单个 JSON 快照中（原子替换落盘），
 * 队列服务重启后直接从该文件恢复：提交顺序(seq)、每个队首已用让行次数
 * (yieldCount)、租约(leases) 都会接着算。
 */

/** 任务生命周期：排队 -> 执行中 -> 终态 */
export type TaskStatus = 'queued' | 'running' | 'succeeded' | 'failed';

/**
 * 单次租约（一次执行纪元 epoch）的状态：
 * - active   : 租约有效，工作进程应续租
 * - expired  : 服务端 reaper 判定超时；旧执行仍占着配额，等待结束确认
 * - ended    : 旧执行已确认结束（被杀或自然退出），配额已回收，任务可重新入队
 * - completed: 租约内的执行成功/失败并提交了被接受的结果，任务进入终态
 */
export type LeaseStatus = 'active' | 'expired' | 'ended' | 'completed';

export interface CompileAttemptSpec {
  /** ok=正常编译完成；fail=编译失败（退出码非 0）；hang=卡住直到被结束 */
  mode?: 'ok' | 'fail' | 'hang';
  /** 模拟编译耗时（毫秒） */
  durationMs?: number;
  /** hang 时是否忽略 SIGTERM（用于演示必须 SIGKILL 才能结束的卡死编译） */
  ignoreTerm?: boolean;
  /** fail 时返回的错误信息 */
  message?: string;
}

/**
 * 模拟编译任务输入。除了普通字段，还支持按执行纪元(attempt/epoch)给出不同
 * 行为，便于集成测试确定性地构造“第一次卡死、接手后成功”。
 *
 * stallHeartbeatMs 是给 worker 的测试钩子：领取后暂停续租这么多毫秒，
 * 用来模拟工作进程无法续租（卡顿/网络分区）导致租约超时。
 */
export interface CompileInput extends CompileAttemptSpec {
  name?: string;
  memoryMb?: number;
  /** key 为执行纪元字符串，如 "1" / "2"，覆盖基础行为 */
  attempts?: Record<string, CompileAttemptSpec>;
  /** worker 测试钩子：领取后暂停续租的毫秒数 */
  stallHeartbeatMs?: number;
  /** 允许携带任意业务字段 */
  [key: string]: unknown;
}

export interface TaskResult {
  /** 产出结果的租约纪元（即第几次执行） */
  attempt: number;
  name?: string;
  output: string;
  durationMs: number;
  childPid?: number;
  memoryMb?: number;
  [key: string]: unknown;
}

export interface LeaseRecord {
  id: string;
  /** 同一任务内单调递增的执行纪元，每次派发 +1，也是 fencing 的一部分 */
  epoch: number;
  workerId: string;
  /** 随机密钥；只有领取该租约的工作进程知道，提交结果/结束确认必须携带 */
  token: string;
  status: LeaseStatus;
  createdAt: number;
  /** 绝对过期时间（epoch ms）；重启后依旧有效 */
  expiresAt: number;
  ttlMs: number;
  /** 服务端建议的续租间隔 */
  heartbeatMs: number;
  renewCount: number;
  lastRenewedAt?: number;
  expiredAt?: number;
  endedAt?: number;
  /** completed | lease-timeout-cancel | worker-abort | completed-after-expiry ... */
  endReason?: string;
  endSignal?: string;
  endExitCode?: number | null;
  endNote?: string;
}

export interface TaskRecord {
  id: string;
  /** 全局单调提交序号，决定排队顺序 */
  seq: number;
  input: CompileInput;
  /** 所需整数额度（内存配额单位），>= 1 且 <= 总额度 */
  quota: number;
  status: TaskStatus;
  /** 该任务作为队首等待期间已发出的让行许可次数（持久化，最多 MAX_YIELDS=2） */
  yieldCount: number;
  createdAt: number;
  updatedAt: number;
  /** 当前最新租约 id（终态任务指向已完成租约） */
  currentLeaseId: string | null;
  /** 全部租约历史：超时接手会产生多条，重启后保留 */
  leases: LeaseRecord[];
  result?: TaskResult;
  error?: string;
  finishedAt?: number;
}

export interface WorkerRecord {
  id: string;
  concurrency: number;
  registeredAt: number;
  lastSeenAt: number;
}

/**
 * 任务时间线上的事件类型。
 * - dispatched       : 服务端派发（租约创建）的时间
 * - compile-started  : worker 观测到模拟编译“实际启动”的时间（来自子进程启停信号）
 * - compile-exited   : worker 观测到模拟编译“实际退出”的时间（子进程 close 证据）
 * - result-accepted  : 服务端实际接收结果的时间
 * - result-rejected  : 结果被 fencing 拒绝的时间（过期/失效租约的迟到结果）
 */
export type TaskEventType =
  | 'dispatched'
  | 'compile-started'
  | 'compile-exited'
  | 'result-accepted'
  | 'result-rejected';

/** worker 允许上报的观测事件（只记录事实，不改变租约状态/额度） */
export type WorkerObservationType = 'compile-started' | 'compile-exited';

/**
 * 时间线事件。每个“实际事件”在全局只有一条记录：
 * id 是幂等键，重送/乱序/服务重启都不会产生重复，且始终归属到原租约。
 */
export interface TaskEvent {
  /** 幂等键：同一实际事件永久唯一（服务端事件确定性生成，worker 事件按租约+类型生成） */
  id: string;
  taskId: string;
  /** 归属的原租约 id：即使重送、乱序到达或队列服务重启，也归到这条租约 */
  leaseId: string;
  /** 租约执行纪元，冗余存储便于按纪元分组展示 */
  epoch: number;
  type: TaskEventType;
  /** 事件实际发生时间（epoch ms）；时间线展示按此排序，乱序到达也能还原 */
  occurredAt: number;
  /** 服务端收到并落盘的时间（晚到的观测记录 occurredAt 早于 recordedAt） */
  recordedAt: number;
  /** 事件来源：server 或 worker:<workerId> */
  source: string;
  workerId?: string;
  detail?: Record<string, unknown>;
}

export interface ControlMessage {
  id: string;
  workerId: string;
  type: 'cancel-lease';
  leaseId: string;
  epoch: number;
  taskId: string;
  reason: string;
  createdAt: number;
}

export interface PersistentState {
  version: 1;
  /** 下一个任务序号（同时作为任务 id 数字部分） */
  nextSeq: number;
  tasks: Record<string, TaskRecord>;
  workers: Record<string, WorkerRecord>;
  /** 尚未被工作进程取走确认的控制消息 */
  controls: ControlMessage[];
  /** 任务时间线事件（追加为主，按 id 幂等），重启后完整保留 */
  events: TaskEvent[];
}

/** 对外（查询 API）暴露的租约视图：绝不携带 token */
export type PublicLease = Omit<LeaseRecord, 'token'>;

export interface PublicTask {
  id: string;
  seq: number;
  input: CompileInput;
  quota: number;
  status: TaskStatus;
  yieldCount: number;
  createdAt: number;
  updatedAt: number;
  currentLeaseId: string | null;
  leases: PublicLease[];
  result?: TaskResult;
  error?: string;
  finishedAt?: number;
}

/** 单个执行纪元（租约）的时间线视图 */
export interface LeaseTimelineView {
  leaseId: string;
  epoch: number;
  workerId: string;
  leaseStatus: LeaseStatus;
  /** 派发时间（一定存在：有租约即有派发） */
  dispatchedAt: number;
  /** 编译实际启动时间；无证据（只派发未确认启动）时为 null，CLI 展示“待确认” */
  startedAt: number | null;
  /** 编译实际退出时间；无证据时为 null，CLI 展示“待确认” */
  exitedAt: number | null;
  /** 结果实际接收时间；未被接收时为 null */
  resultAcceptedAt: number | null;
  /** 结果被拒绝时间（迟到的过期结果等） */
  resultRejectedAt: number | null;
  events: TaskEvent[];
}

export interface TaskTimelineView {
  taskId: string;
  seq: number;
  status: TaskStatus;
  quota: number;
  serverTime: number;
  /** 按 epoch 顺序的每个租约的时间线 */
  leases: LeaseTimelineView[];
  /** 全部事件（按 occurredAt 排序，乱序到达也已还原） */
  events: TaskEvent[];
}

export interface StatsTaskLine {
  id: string;
  seq: number;
  quota: number;
  status: TaskStatus;
  yieldCount: number;
  attempt: number;
  leaseStatus: LeaseStatus | null;
  workerId: string | null;
}

export interface StatsWorkerLine {
  id: string;
  concurrency: number;
  activeSlots: number;
  lastSeenAgoMs: number;
}

export interface QueueStats {
  serverTime: number;
  capacity: number;
  heldQuota: number;
  activeQuota: number;
  drainingQuota: number;
  queuedCount: number;
  runningCount: number;
  succeededCount: number;
  failedCount: number;
  yieldPermitsUsed: number;
  workers: StatsWorkerLine[];
  tasks: StatsTaskLine[];
}

/** 每个队首最多发出的让行许可数 */
export const MAX_YIELDS_PER_HEAD = 2;
