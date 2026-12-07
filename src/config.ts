/** 队列服务配置：可由命令行参数或 QUEUE_* 环境变量覆盖。 */

import { resolveTarget } from './target';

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
  /** 绑定的队列身份（--queue-id / QUEUE_QUEUE_ID / target.json）；null=不校验 */
  queueId: string | null;
  /** 目标绑定文件路径（--target-file / QUEUE_TARGET_FILE） */
  targetFile: string | null;
  /** 绑定文件中记录的状态文件路径（仅用于信息展示/可选比对） */
  expectedDataFile: string | null;
}

function flagValue(args: string[], flag: string): string | undefined {
  const i = args.indexOf(flag);
  if (i !== -1 && args[i + 1] !== undefined) return args[i + 1];
  return undefined;
}

export function loadWorkerConfig(argv: string[] = process.argv): WorkerConfig {
  const args = argv.slice(2);
  const getStr = (flag: string, envName: string, fallback: string): string => {
    const v = flagValue(args, flag);
    if (v !== undefined) return v;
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
  const explicitUrl = flagValue(args, '--server') ?? process.env.QUEUE_URL;
  // --target-id 是 --queue-id 的同义别名；QUEUE_TARGET_ID 在 resolveTarget 中兜底
  const queueIdArg = flagValue(args, '--queue-id') ?? flagValue(args, '--target-id');
  const targetFile = flagValue(args, '--target-file') ?? process.env.QUEUE_TARGET_FILE ?? null;

  // 目标解析：显式 --server/QUEUE_URL 优先，其次 target.json，最后默认地址；
  // queueId 同样按 命令行 > 环境变量 > 绑定文件 取值。
  const target = resolveTarget({
    urlArg: explicitUrl ?? null,
    queueIdArg: queueIdArg ?? null,
    targetFileArg: targetFile,
    env: process.env,
    defaultUrl: 'http://127.0.0.1:4100',
  });

  const defaultId = `worker-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
  return {
    serverUrl: target.url,
    workerId: getStr('--id', 'QUEUE_WORKER_ID', defaultId),
    concurrency: getInt('--concurrency', 'QUEUE_WORKER_CONCURRENCY', 1),
    pollMs: getInt('--poll-ms', 'QUEUE_POLL_MS', 200),
    killGraceMs: getInt('--kill-grace-ms', 'QUEUE_KILL_GRACE_MS', 800),
    verbose: args.includes('--verbose') || process.env.QUEUE_WORKER_VERBOSE === '1',
    queueId: target.queueId,
    targetFile,
    expectedDataFile: target.dataFile,
  };
}
