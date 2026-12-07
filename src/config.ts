/** 队列服务配置：可由命令行参数或 QUEUE_* 环境变量覆盖。 */

export interface ServerConfig {
  host: string;
  port: number;
  dataFile: string;
  /** 总额度上限（整数）。实际在跑任务的额度之和永远不得超过它 */
  capacity: number;
  /** 租约有效期（毫秒）；超时后可被接手 */
  leaseTtlMs: number;
  /** 建议工作进程的续租间隔（毫秒）；默认 ttl/3 */
  heartbeatMs: number;
  /** 超时扫描间隔（毫秒） */
  reaperIntervalMs: number;
  /** 工作进程结束卡住子进程时 SIGTERM -> SIGKILL 的宽限（毫秒）；服务端代为终止孤儿编译时也用同一宽限 */
  killGraceMs: number;
  /**
   * 租约过期后的孤儿宽限（毫秒）：宽限内等原 worker 自己结束编译并确认；
   * 超过宽限仍未确认，服务端才按 PID 探测/代为终止并回收占用。
   */
  orphanGraceMs: number;
  /**
   * worker 僵硬上限（毫秒）：过期超过该时长且编译仍在跑，即使 worker 进程
   * 还活着也视为已失去响应，由服务端代为终止编译并回收（兜底防泄漏）。
   */
  workerStaleMs: number;
}

function intFromEnvOrArg(
  args: string[],
  flag: string,
  envName: string,
  fallback: number,
): number {
  const argIdx = args.indexOf(flag);
  if (argIdx !== -1 && args[argIdx + 1] !== undefined) {
    const v = Number(args[argIdx + 1]);
    if (Number.isInteger(v) && v > 0) return v;
    throw new Error(`参数 ${flag} 需要正整数，收到: ${args[argIdx + 1]}`);
  }
  const envV = process.env[envName];
  if (envV !== undefined && envV !== '') {
    const v = Number(envV);
    if (Number.isInteger(v) && v > 0) return v;
    throw new Error(`环境变量 ${envName} 需要正整数，收到: ${envV}`);
  }
  return fallback;
}

function strFromEnvOrArg(
  args: string[],
  flag: string,
  envName: string,
  fallback: string,
): string {
  const argIdx = args.indexOf(flag);
  if (argIdx !== -1 && args[argIdx + 1] !== undefined) return args[argIdx + 1];
  return process.env[envName] ?? fallback;
}

export function loadServerConfig(argv: string[] = process.argv): ServerConfig {
  const args = argv.slice(2);
  const leaseTtlMs = intFromEnvOrArg(args, '--lease-ttl-ms', 'QUEUE_LEASE_TTL_MS', 10_000);
  const heartbeatDefault = Math.max(200, Math.floor(leaseTtlMs / 3));
  const cfg: ServerConfig = {
    host: strFromEnvOrArg(args, '--host', 'QUEUE_HOST', '127.0.0.1'),
    port: intFromEnvOrArg(args, '--port', 'QUEUE_PORT', 4100),
    dataFile: strFromEnvOrArg(args, '--data-file', 'QUEUE_DATA_FILE', 'data/queue-state.json'),
    capacity: intFromEnvOrArg(args, '--capacity', 'QUEUE_CAPACITY', 4),
    leaseTtlMs,
    heartbeatMs: intFromEnvOrArg(args, '--heartbeat-ms', 'QUEUE_HEARTBEAT_MS', heartbeatDefault),
    reaperIntervalMs: intFromEnvOrArg(
      args,
      '--reaper-interval-ms',
      'QUEUE_REAPER_INTERVAL_MS',
      250,
    ),
    killGraceMs: intFromEnvOrArg(args, '--kill-grace-ms', 'QUEUE_KILL_GRACE_MS', 800),
    orphanGraceMs: intFromEnvOrArg(args, '--orphan-grace-ms', 'QUEUE_ORPHAN_GRACE_MS', 3000),
    workerStaleMs: intFromEnvOrArg(args, '--worker-stale-ms', 'QUEUE_WORKER_STALE_MS', 15_000),
  };
  if (cfg.heartbeatMs >= cfg.leaseTtlMs) {
    throw new Error('heartbeat-ms 必须小于 lease-ttl-ms，否则租约来不及续租');
  }
  return cfg;
}

/** worker 进程配置 */
export interface WorkerConfig {
  serverUrl: string;
  workerId: string;
  concurrency: number;
  pollMs: number;
  killGraceMs: number;
  verbose: boolean;
  /**
   * 测试钩子（一次性）：把下一次成功的领活响应延迟这么多毫秒再处理，
   * 模拟“领活响应迟到/丢失后又被补投”。处理过一次后自动归零。
   */
  claimResponseDelayMs: number;
  /** 启动编译前的安全余量：租约剩余有效期不足该值时不启动编译（迟到的许可不得启动） */
  startSafetyMs: number;
}

export function loadWorkerConfig(argv: string[] = process.argv): WorkerConfig {
  const args = argv.slice(2);
  const getStr = (flag: string, envName: string, fallback: string): string => {
    const i = args.indexOf(flag);
    if (i !== -1 && args[i + 1] !== undefined) return args[i + 1];
    return process.env[envName] ?? fallback;
  };
  const getInt = (flag: string, envName: string, fallback: number, min = 1): number => {
    const i = args.indexOf(flag);
    if (i !== -1 && args[i + 1] !== undefined) {
      const v = Number(args[i + 1]);
      if (Number.isInteger(v) && v >= min) return v;
      throw new Error(`参数 ${flag} 需要 >= ${min} 的整数`);
    }
    const envV = process.env[envName];
    if (envV !== undefined && envV !== '') {
      const v = Number(envV);
      if (Number.isInteger(v) && v >= min) return v;
      throw new Error(`环境变量 ${envName} 需要 >= ${min} 的整数`);
    }
    return fallback;
  };
  const host = getStr('--server', 'QUEUE_URL', 'http://127.0.0.1:4100').replace(/\/+$/, '');
  const defaultId = `worker-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
  return {
    serverUrl: host,
    workerId: getStr('--id', 'QUEUE_WORKER_ID', defaultId),
    concurrency: getInt('--concurrency', 'QUEUE_WORKER_CONCURRENCY', 1),
    pollMs: getInt('--poll-ms', 'QUEUE_POLL_MS', 200),
    killGraceMs: getInt('--kill-grace-ms', 'QUEUE_KILL_GRACE_MS', 800),
    verbose: args.includes('--verbose') || process.env.QUEUE_WORKER_VERBOSE === '1',
    claimResponseDelayMs: getInt('--claim-response-delay-ms', 'QUEUE_WORKER_CLAIM_DELAY_MS', 0, 0),
    startSafetyMs: getInt('--start-safety-ms', 'QUEUE_WORKER_START_SAFETY_MS', 500, 0),
  };
}
