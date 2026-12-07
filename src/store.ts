/**
 * 本地文件持久化存储（支持双入口共享同一状态文件）。
 *
 * 单入口时代只有一个服务进程读写状态文件；双入口高可用部署下，同一台
 * 执行机上的两个队列服务进程（两个 HTTP 入口）共用同一个数据文件，
 * 因此每次“读状态 -> 改状态 -> 落盘”都必须在一把跨进程互斥锁内完成：
 *
 *   withLock():
 *     1. 排他创建 <file>.lock（O_EXCL）即获得锁；锁文件内写 owner 身份；
 *     2. 重新从磁盘读取最新快照（另一个入口可能刚刚写过）；
 *     3. 执行临界区；
 *     4. tmp 文件 + fsync + rename 原子替换状态文件；
 *     5. 释放锁（仅当锁文件仍是自己的 owner）。
 *
 * 锁文件属主信息（pid + hostname + uuid + 启动时间）用于识别陈旧锁：
 * 持锁进程已不存在（kill -9 后未来得及释放）时，新入口可安全接管。
 *
 * 每个进程的临时文件带 pid 后缀，两个入口同时写也不会互相覆盖 tmp。
 */
import {
  existsSync,
  mkdirSync,
  openSync,
  fsyncSync,
  closeSync,
  writeFileSync,
  readFileSync,
  renameSync,
  rmSync,
  readdirSync,
  statSync,
} from 'node:fs';
import { dirname, basename } from 'node:path';
import { hostname } from 'node:os';
import { randomUUID } from 'node:crypto';
import { constants } from 'node:fs';
import type { PersistentState } from './types';

export function freshState(): PersistentState {
  return { version: 1, nextSeq: 0, tasks: {}, workers: {}, controls: [], cluster: null, claims: {} };
}

interface LockOwner {
  uuid: string;
  pid: number;
  host: string;
  startedAt: number;
  /** 锁文件创建时刻的 inode，用于“只删自己认识的那把锁” */
  ino: number;
  /** 锁文件创建时刻的 size/mtime 指纹，配合 ino 双重确认 */
  birthtimeMs: number;
}

/**
 * 跨进程排他文件锁（同一状态文件同一时刻只允许一个入口写）。
 *
 * 机制：O_CREAT|O_EXCL 原子创建锁文件即持锁；释放时再次核对锁文件的
 * inode + owner 指纹与自己持有的一致才删除（只删自己创建的那把锁）。
 *
 * 陈旧锁接管（关键）：持锁进程被 SIGKILL 时锁文件会残留。判定陈旧**不依赖
 * pid 活性**——高并发短生命周期进程下 pid 会被复用，pid 探测到“仍存活”
 * 可能其实是另一个不相干进程，会导致残留锁永远无法接管、存活入口被卡死。
 * 这里以**锁文件年龄**为主判据：正常临界区只持锁毫秒级，因此年龄超过
 * STALE_LOCK_AGE_MS 的锁只可能来自崩溃/被强杀的持锁者，可安全接管；
 * ESRCH（同机 pid 确认不存在）作为快速路径让刚崩溃的锁立即被接管。
 */
class FileLock {
  /** 锁文件超过该年龄即视为陈旧（远大于正常临界区耗时，远小于租约 TTL） */
  private static readonly STALE_LOCK_AGE_MS = 5000;
  readonly lockFile: string;
  private readonly owner: Omit<LockOwner, 'ino' | 'birthtimeMs'>;
  private heldIdentity: { ino: number; birthtimeMs: number } | null = null;

  constructor(readonly dataFile: string) {
    this.lockFile = `${dataFile}.lock`;
    this.owner = { uuid: randomUUID(), pid: process.pid, host: hostname(), startedAt: Date.now() };
  }

  /** 自旋获取排他锁 */
  acquire(timeoutMs = 10_000): void {
    if (this.heldIdentity !== null) return;
    mkdirSync(dirname(this.lockFile), { recursive: true });
    const deadline = Date.now() + timeoutMs;
    let warnedStale = false;
    for (;;) {
      try {
        const fd = openSync(this.lockFile, constants.O_CREAT | constants.O_EXCL | constants.O_RDWR, 0o600);
        try {
          fsyncSync(fd);
        } finally {
          closeSync(fd);
        }
        const st = statSync(this.lockFile);
        const full: LockOwner = { ...this.owner, ino: st.ino, birthtimeMs: st.birthtimeMs };
        writeFileSync(this.lockFile, JSON.stringify(full), 'utf8');
        this.heldIdentity = { ino: st.ino, birthtimeMs: st.birthtimeMs };
        return;
      } catch (e) {
        if ((e as NodeJS.ErrnoException).code !== 'EEXIST') throw e;
        if (this.isStale()) {
          if (!warnedStale) {
            console.warn(`[store] 检测到陈旧锁 ${basename(this.lockFile)}（崩溃残留或已超时），接管该锁`);
            warnedStale = true;
          }
          // 接管前再次确认仍是同一把陈旧锁（期间未被别人换走）
          if (this.isStale()) {
            try {
              rmSync(this.lockFile, { force: true });
            } catch {
              /* 与其他接管者竞争，下一轮重试 */
            }
          }
          continue;
        }
        if (Date.now() >= deadline) {
          throw new Error(`获取状态文件锁超时: ${this.lockFile}`);
        }
        const wait = new Int32Array(new SharedArrayBuffer(4));
        Atomics.wait(wait, 0, 0, 20); // 锁竞争极短（包住一次内存修改+一次同步写），忙等 20ms
      }
    }
  }

  release(): void {
    if (this.heldIdentity === null) return;
    const mine = this.heldIdentity;
    this.heldIdentity = null;
    try {
      // 只删除“自己创建且 inode/出生时间未变”的锁，绝不误删别人的活锁
      const st = statSync(this.lockFile);
      if (st.ino !== mine.ino || st.birthtimeMs !== mine.birthtimeMs) return;
      const info = JSON.parse(readFileSync(this.lockFile, 'utf8')) as Partial<LockOwner>;
      if (info.uuid === this.owner.uuid && info.pid === this.owner.pid) {
        rmSync(this.lockFile, { force: true });
      }
    } catch {
      /* 锁文件已不存在或不可读，忽略 */
    }
  }

  /**
   * 陈旧锁判定（满足任一即陈旧）：
   *   1. 锁文件年龄超过 STALE_LOCK_AGE_MS（主判据，与 pid 复用无关）；
   *   2. 同机属主 pid 经 ESRCH 确认不存在（快速路径）。
   * 异机属主且未超龄时保守等待，绝不接管。
   */
  private isStale(): boolean {
    let st: { mtimeMs: number };
    let info: Partial<LockOwner> | null = null;
    try {
      st = statSync(this.lockFile);
    } catch {
      return false; // 文件刚被删/替换，下一轮重新 O_EXCL 判定
    }
    try {
      info = JSON.parse(readFileSync(this.lockFile, 'utf8')) as Partial<LockOwner>;
    } catch {
      info = null; // 内容暂不可读：退化为纯年龄判据
    }

    // 主判据：年龄足够老，只可能来自崩溃/强杀的持锁者（正常临界区仅毫秒级）
    if (Date.now() - st.mtimeMs >= FileLock.STALE_LOCK_AGE_MS) {
      if (info && info.host && info.host !== this.owner.host) {
        // 异机老锁：本地无法确证对方死活，保守不接管（本项目双入口设计为同机）
        return false;
      }
      return true;
    }

    // 快速路径：同机 pid 确认已不存在（ESRCH），无需等到年龄阈值
    if (info && typeof info.pid === 'number' && info.host === this.owner.host) {
      try {
        process.kill(info.pid, 0);
        return false; // 仍存活（可能是 pid 复用）：不删，交给年龄判据兜底
      } catch (e) {
        return (e as NodeJS.ErrnoException).code === 'ESRCH';
      }
    }
    return false;
  }
}

export class StateStore {
  readonly file: string;
  readonly tmpFile: string;
  private readonly lock: FileLock;
  state: PersistentState;

  constructor(file: string) {
    this.file = file;
    this.tmpFile = `${file}.tmp.${process.pid}`;
    this.lock = new FileLock(file);
    mkdirSync(dirname(file), { recursive: true });

    // 构造期同样走锁：双入口同时冷启动时，状态文件初始化也互斥
    this.lock.acquire();
    try {
      if (existsSync(file)) {
        try {
          const parsed = JSON.parse(readFileSync(file, 'utf8')) as PersistentState;
          this.state = normalize(parsed);
        } catch (e) {
          // 快照损坏（极少见，例如写入期间磁盘故障）：保留现场并从空队列启动，
          // 避免服务彻底不可用。
          const backup = `${file}.corrupt.${Date.now()}`;
          try {
            renameSync(file, backup);
          } catch {
            /* ignore */
          }
          console.error(`[store] 状态文件解析失败，已备份到 ${backup}：${String(e)}`);
          this.state = freshState();
          this.persist();
        }
      } else {
        this.state = freshState();
        this.persist();
      }
    } finally {
      this.lock.release();
    }

    this.cleanupTmpFiles();
  }

  /**
   * 读临界区：持锁并从磁盘重新加载最新快照后执行只读逻辑。
   * 双入口部署下，查询接口也必须经此读到另一个入口刚落盘的状态。
   * 持锁期间状态文件不可能被删除/改名（rename 是原子替换，路径始终存在），
   * 因此读取失败属于真实 IO 故障：直接抛出，绝不用陈旧内存态冒充最新状态。
   */
  readView<T>(fn: (s: PersistentState) => T): T {
    this.lock.acquire();
    try {
      this.reloadOrThrow();
      return fn(this.state);
    } finally {
      this.lock.release();
    }
  }

  /**
   * 写临界区：持锁 -> 重新加载 -> 改状态 -> 落盘 -> 释放。
   * fn 必须操作传入的快照（即重新加载后的 this.state）。
   * 若序列化结果与磁盘内容一致则跳过落盘（保留单入口时代的空闲轮询不刷盘优化）。
   */
  transact<T>(fn: (s: PersistentState) => T): T {
    this.lock.acquire();
    try {
      this.reloadOrThrow();
      const before = JSON.stringify(this.state);
      const result = fn(this.state);
      const after = JSON.stringify(this.state);
      if (after !== before) this.persist();
      return result;
    } finally {
      this.lock.release();
    }
  }

  /** 仅供兼容旧调用方；新代码请使用 transact/readView */
  save(): void {
    this.lock.acquire();
    try {
      this.persist();
    } finally {
      this.lock.release();
    }
  }

  /** 持锁状态下从磁盘加载最新快照；失败则抛出（调用方释放锁后整体失败，不写旧数据） */
  private reloadOrThrow(): void {
    if (!existsSync(this.file)) {
      // 持锁却没有文件：极端情况下磁盘被清理，回到空状态而不是沿用旧内存
      this.state = freshState();
      return;
    }
    const parsed = JSON.parse(readFileSync(this.file, 'utf8')) as Partial<PersistentState>;
    this.state = normalize(parsed);
  }

  /** 原子、同步、落盘地保存当前状态（调用方必须已持锁） */
  private persist(): void {
    const data = JSON.stringify(this.state);
    writeFileSync(this.tmpFile, data, 'utf8');
    const fd = openSync(this.tmpFile, 'r');
    try {
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
    renameSync(this.tmpFile, this.file);
    // fsync 目录，保证 rename 本身持久化
    try {
      const dirFd = openSync(dirname(this.file), 'r');
      try {
        fsyncSync(dirFd);
      } finally {
        closeSync(dirFd);
      }
    } catch {
      /* 某些文件系统不支持目录 fsync，忽略 */
    }
  }

  /** 清理历次进程残留的临时文件（本进程的 tmp 由自己复用） */
  private cleanupTmpFiles(): void {
    try {
      const prefix = `${basename(this.file)}.tmp.`;
      for (const name of readdirSync(dirname(this.file))) {
        if (name.startsWith(prefix) && name !== basename(this.tmpFile)) {
          rmSync(`${dirname(this.file)}/${name}`, { force: true });
        }
      }
    } catch {
      /* ignore */
    }
  }
}

/** 容忍旧版本/缺字段的状态文件 */
function normalize(s: Partial<PersistentState> | null | undefined): PersistentState {
  const base = freshState();
  if (!s || typeof s !== 'object') return base;
  return {
    version: 1,
    nextSeq: Number.isInteger(s.nextSeq) ? (s.nextSeq as number) : 0,
    tasks: (s.tasks as PersistentState['tasks']) ?? {},
    workers: (s.workers as PersistentState['workers']) ?? {},
    controls: Array.isArray(s.controls) ? (s.controls as PersistentState['controls']) : [],
    cluster: (s.cluster as PersistentState['cluster']) ?? null,
    claims: (s.claims as PersistentState['claims']) ?? {},
  };
}
