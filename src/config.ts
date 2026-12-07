/** 队列服务配置：可由命令行参数或 QUEUE_* 环境变量覆盖。 */

export interface ServerConfig {
  host: string;
  port: number;
  dataFile: string;
  /** 本入口 id（日志/健康检查区分双入口用），默认取端口 */
  entryId: string;
  /**
   * 总额度上限（整数）。双入口共用同一状态文件时，首个入口把该值持久化，
   * 后续入口一律以文件中的集群配置为准（见 QueueService.effective*）。
   */
  capacity: number;
  /** 租约有效期（毫秒）；超时后可被接手 */
  leaseTtlMs: number;
  /** 建议工作进程的续租间隔（毫秒）；默认 ttl/3 */
  heartbeatMs: number;
  /** 超时扫描间隔（毫秒） */
  reaperIntervalMs: number;
  /** 工作进程结束卡住子进程时 SIGTERM -> SIGKILL 的宽限（毫秒） */
  killGraceMs: number;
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
  const port = intFromEnvOrArg(args, '--port', 'QUEUE_PORT', 4100);
  const cfg: ServerConfig = {
    host: strFromEnvOrArg(args, '--host', 'QUEUE_HOST', '127.0.0.1'),
    port,
    dataFile: strFromEnvOrArg(args, '--data-file', 'QUEUE_DATA_FILE', 'data/queue-state.json'),
    entryId: strFromEnvOrArg(args, '--entry-id', 'QUEUE_ENTRY_ID', `entry-${port}`),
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
  };
  if (cfg.heartbeatMs >= cfg.leaseTtlMs) {
    throw new Error('heartbeat-ms 必须小于 lease-ttl-ms，否则租约来不及续租');
  }
  return cfg;
}

/** worker 进程配置 */
export interface WorkerConfig {
  /** 全部队列入口地址（双入口高可用：两个入口共用同一条队列） */
  serverUrls: string[];
  /** 兼容旧代码的首选入口地址（serverUrls[0]） */
  serverUrl: string;
  workerId: string;
  concurrency: number;
  pollMs: number;
  killGraceMs: number;
  verbose: boolean;
}

/** 拆分逗号/分号/空白分隔的入口列表，去重并去掉结尾斜杠 */
export function parseServerUrls(raw: string): string[] {
  const out: string[] = [];
  for (const part of raw.split(/[,\s;]+/)) {
    const u = part.trim().replace(/\/+$/, '');
    if (u && !out.includes(u)) out.push(u);
  }
  if (out.length === 0) throw new Error('至少需要一个队列服务入口地址');
  return out;
}

export function loadWorkerConfig(argv: string[] = process.argv): WorkerConfig {
  const args = argv.slice(2);
  const getStr = (flag: string, envName: string, fallback: string): string => {
    const i = args.indexOf(flag);
    if (i !== -1 && args[i + 1] !== undefined) return args[i + 1];
    return process.env[envName] ?? fallback;
  };
  const getInt = (flag: string, envName: string, fallback: number): number => {
    const i = args.indexOf(flag);
    if (i !== -1 && args[i + 1] !== undefined) {
      const v = Number(args[i + 1]);
      if (Number.isInteger(v) && v > 0) return v;
      throw new Error(`参数 ${flag} 需要正整数`);
    }
    const envV = process.env[envName];
    if (envV !== undefined && envV !== '') {
      const v = Number(envV);
      if (Number.isInteger(v) && v > 0) return v;
      throw new Error(`环境变量 ${envName} 需要正整数`);
    }
    return fallback;
  };
  // --servers / QUEUE_URLS 支持逗号分隔的多入口；旧的 --server / QUEUE_URL 仍兼容
  const multi = getStr('--servers', 'QUEUE_URLS', '');
  const single = getStr('--server', 'QUEUE_URL', 'http://127.0.0.1:4100');
  const serverUrls = parseServerUrls(multi || single);
  const defaultId = `worker-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
  return {
    serverUrls,
    serverUrl: serverUrls[0],
    workerId: getStr('--id', 'QUEUE_WORKER_ID', defaultId),
    concurrency: getInt('--concurrency', 'QUEUE_WORKER_CONCURRENCY', 1),
    pollMs: getInt('--poll-ms', 'QUEUE_POLL_MS', 200),
    killGraceMs: getInt('--kill-grace-ms', 'QUEUE_KILL_GRACE_MS', 800),
    verbose: args.includes('--verbose') || process.env.QUEUE_WORKER_VERBOSE === '1',
  };
}
