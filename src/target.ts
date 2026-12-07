/**
 * 队列目标身份（target identity）与“目标不符”防护。
 *
 * 背景：演示/运维中可能出现“新队列复用了原地址（host:port）和状态文件路径”
 * 的情况——例如默认端口 4100 上已有一个常用队列，或原队列被一个全新队列替换。
 * 仅靠 URL 无法区分“同一个队列重启恢复”与“地址相同但谱系不同的新队列”。
 *
 * 因此每个队列在状态文件首次创建时生成稳定的 queueId（随状态快照持久化，
 * 同一份状态文件的服务重启后保持不变；只有状态被全新初始化才会换 id）。
 * 客户端（CLI / worker）在启动演示时把该 id 作为“绑定目标”：
 *   - 每个请求带 `X-Queue-Id: <绑定 id>`；服务端发现与自身 queueId 不符时
 *     直接 409 TARGET_MISMATCH，不执行任何提交/领取/控制操作；
 *   - 每个响应带 `X-Queue-Id: <服务 id>`，客户端再做一次比对，
 *     防止遇到不做强制校验的旧服务/其他队列实现时误投；
 *   - 绑定信息也可写入 target.json（--target-file / QUEUE_TARGET_FILE），
 *     供 demo 编排脚本与 CLI/worker 共享同一份目标描述。
 *
 * 原队列（同一状态谱系）恢复后 queueId 不变，worker 会自动解除不符状态，
 * 沿用同一条 epoch 租约继续续租并提交结果。
 */
import { existsSync, readFileSync } from 'node:fs';

export const TARGET_MISMATCH_CODE = 'TARGET_MISMATCH';
export const QUEUE_ID_HEADER = 'x-queue-id';
export const QUEUE_ID_REQUEST_HEADER = 'X-Queue-Id';
/** “目标身份”术语的兼容别名头 */
export const TARGET_ID_HEADER = 'x-target-id';
export const TARGET_ID_REQUEST_HEADER = 'X-Target-Id';

/** 客户端检测到目标身份不一致时抛出；调用方必须把它与“租约失效(fencing)”区分开：
 *  目标不符是环境/寻址问题，不能据此杀掉仍在运行的编译子进程。 */
export class TargetMismatchError extends Error {
  constructor(
    readonly expectedQueueId: string | null,
    readonly actualQueueId: string | null,
    message?: string,
  ) {
    super(
      message ??
        `队列目标不符：绑定的队列身份 ${expectedQueueId ?? '(未绑定)'} 与当前服务 ` +
          `${actualQueueId ?? '(响应未提供身份)'} 不一致（地址或状态文件路径可能已被新队列复用）`,
    );
    this.name = 'TargetMismatchError';
  }
}

/** target.json 绑定文件：demo 编排器启动队列后写出，CLI/worker 可用 --target-file 读取 */
export interface TargetBinding {
  url?: string;
  /** 队列谱系身份（规范字段名 queueId；targetId 为同义别名） */
  queueId?: string;
  targetId?: string;
  /** 队列状态文件的绝对路径（仅作记录/可选比对） */
  dataFile?: string;
  /** 可选：绑定创建时间、演示名等元信息 */
  name?: string;
  createdAt?: number;
}

export interface ResolvedTarget {
  url: string;
  /** 期望绑定的队列身份；null 表示不做身份校验（保持旧用法兼容） */
  queueId: string | null;
  dataFile: string | null;
}

export function loadTargetBinding(file: string): TargetBinding | null {
  if (!file || !existsSync(file)) return null;
  try {
    const parsed = JSON.parse(readFileSync(file, 'utf8')) as TargetBinding;
    if (parsed && typeof parsed === 'object') return parsed;
    return null;
  } catch (e) {
    throw new Error(`目标绑定文件无法解析 ${file}: ${String(e)}`);
  }
}

function cleanId(v: unknown): string | null {
  if (typeof v === 'string' && v.trim().length > 0) return v.trim();
  return null;
}

/** 从响应头读取队列身份（优先规范头 X-Queue-Id，兼容别名 X-Target-Id） */
export function readIdentityHeader(
  headers: Headers | Record<string, string | string[] | undefined>,
): string | null {
  if (typeof (headers as Headers).get === 'function') {
    const h = headers as Headers;
    return h.get(QUEUE_ID_HEADER) ?? h.get(TARGET_ID_HEADER) ?? null;
  }
  const rec = headers as Record<string, string | string[] | undefined>;
  return readHeader(rec, QUEUE_ID_HEADER) ?? readHeader(rec, TARGET_ID_HEADER);
}

/**
 * 汇总目标配置。优先级：显式命令行参数 > QUEUE_* 环境变量 > target.json 绑定文件 > 默认值。
 * queueId / targetId 两种命名互通（QUEUE_QUEUE_ID 与 QUEUE_TARGET_ID、--queue-id 与 --target-id）。
 * 各调用方先自行解析 argv 中的 flag 值再传入；env 由调用方传入 process.env 以便测试。
 */
export function resolveTarget(opts: {
  urlArg?: string | null;
  queueIdArg?: string | null;
  targetFileArg?: string | null;
  env?: NodeJS.ProcessEnv;
  defaultUrl?: string;
}): ResolvedTarget {
  const env = opts.env ?? process.env;
  const binding = opts.targetFileArg ? loadTargetBinding(opts.targetFileArg) : null;

  const url =
    (opts.urlArg && opts.urlArg.length > 0 ? opts.urlArg : null) ??
    (env.QUEUE_URL && env.QUEUE_URL.length > 0 ? env.QUEUE_URL : null) ??
    (binding?.url ?? null) ??
    opts.defaultUrl ??
    'http://127.0.0.1:4100';

  const queueId =
    cleanId(opts.queueIdArg) ??
    cleanId(env.QUEUE_QUEUE_ID) ??
    cleanId(env.QUEUE_TARGET_ID) ??
    cleanId(binding?.queueId) ??
    cleanId(binding?.targetId);

  const dataFile = cleanId(binding?.dataFile) ?? cleanId(env.QUEUE_DATA_FILE);

  return { url: url.replace(/\/+$/, ''), queueId, dataFile };
}

/** 需要随请求发送的身份头（未绑定 id 时为空对象，完全向后兼容；两个别名头都发） */
export function identityRequestHeaders(expectedQueueId: string | null): Record<string, string> {
  return expectedQueueId
    ? { [QUEUE_ID_REQUEST_HEADER]: expectedQueueId, [TARGET_ID_REQUEST_HEADER]: expectedQueueId }
    : {};
}

/**
 * 校验响应携带的队列身份。服务端对所有响应（含 204/错误）都回身份头；
 * 若响应没有身份头（例如旧版本服务），客户端无法判定，保持放行以兼容。
 */
export function verifyResponseIdentity(
  headers: Headers | Record<string, string | string[] | undefined>,
  expectedQueueId: string | null,
): string | null {
  if (!expectedQueueId) return null;
  const actual = readIdentityHeader(headers);
  if (actual && actual !== expectedQueueId) {
    throw new TargetMismatchError(expectedQueueId, actual);
  }
  return actual;
}

function readHeader(
  headers: Record<string, string | string[] | undefined>,
  name: string,
): string | null {
  const hit = headers[name] ?? headers[name.toLowerCase()];
  if (Array.isArray(hit)) return hit[0] ?? null;
  return hit ?? null;
}

/** 从 /health 或 /api 的 JSON 体中读取 queueId/targetId（兜底头信息） */
export function identityFromBodyOrHeaders(
  body: { queueId?: unknown; targetId?: unknown } | null | undefined,
  headers: Headers | Record<string, string | string[] | undefined>,
): string | null {
  return cleanId(body?.queueId) ?? cleanId(body?.targetId) ?? readIdentityHeader(headers);
}
