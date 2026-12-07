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

/**
 * 双入口共享的集群配置：首个入口首次建状态文件时写入，
 * 之后所有入口（含重启后的入口）以文件中的持久化值为准，
 * 保证“两个入口共用同一总额度与租约 TTL”。
 */
export interface ClusterConfig {
  capacity: number;
  leaseTtlMs: number;
  heartbeatMs: number;
  killGraceMs: number;
  createdAt: number;
}

/**
 * 一次 claim 的幂等记录。worker 为每次“拉活意图”生成一个 claimId，
 * 领活成功但响应丢失时，带着同一 claimId 向另一个入口重试，
 * 必须拿回同一条仍有效的原租约（只开跑一次、让行最多记一次）。
 */
export interface ClaimRecord {
  claimId: string;
  workerId: string;
  taskId: string;
  leaseId: string;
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
  /** 双入口共享的集群配置（首个入口初始化，后续入口沿用） */
  cluster: ClusterConfig | null;
  /** claimId -> 派发结果，用于跨入口幂等重试 */
  claims: Record<string, ClaimRecord>;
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
