/**
 * 本地文件持久化存储。
 *
 * 设计：整个队列状态是一个小 JSON 文档。每次状态变更后同步写入
 * `<file>.tmp` -> fsync -> rename 原子替换目标文件（并 fsync 目录）。
 * 因此：
 *  - 服务进程被 SIGKILL / 断电式退出时，最近一次已完成的 save() 不丢；
 *  - 重启后从文件恢复 seq 顺序、yieldCount、租约与控制消息；
 *  - 只有队列服务进程访问该文件，不存在多写者竞争。
 */
import { randomUUID } from 'node:crypto';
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
} from 'node:fs';
import { dirname } from 'node:path';
import type { PersistentState } from './types';

export function newQueueId(): string {
  return `q_${randomUUID()}`;
}

export function freshState(queueId: string = newQueueId(), now: number = Date.now()): PersistentState {
  return {
    version: 1,
    queueId,
    targetId: queueId,
    queueCreatedAt: now,
    nextSeq: 0,
    tasks: {},
    workers: {},
    controls: [],
  };
}

export class StateStore {
  readonly file: string;
  readonly tmpFile: string;
  state: PersistentState;

  constructor(file: string) {
    this.file = file;
    this.tmpFile = `${file}.tmp.${process.pid}`;
    mkdirSync(dirname(file), { recursive: true });

    if (existsSync(file)) {
      try {
        const parsed = JSON.parse(readFileSync(file, 'utf8')) as Partial<PersistentState>;
        this.state = normalize(parsed);
        // 旧版本快照没有 queueId：补生成一个并立即落盘完成迁移，
        // 保证之后任何客户端绑定到的都是稳定身份。
        if (typeof parsed?.queueId !== 'string' || parsed.queueId.trim() === '') {
          this.state.queueId = newQueueId();
          this.state.targetId = this.state.queueId;
          this.state.queueCreatedAt = Date.now();
          this.save();
          console.error(`[store] 状态文件 ${file} 缺少队列身份，已迁移生成 queueId=${this.state.queueId}`);
        } else if (this.state.targetId !== this.state.queueId) {
          this.state.targetId = this.state.queueId;
          this.save();
        }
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
        this.save();
      }
    } else {
      this.state = freshState();
      this.save();
    }

    // 清理上次进程残留的临时文件
    try {
      if (existsSync(this.tmpFile)) rmSync(this.tmpFile, { force: true });
    } catch {
      /* ignore */
    }
  }

  /** 原子、同步、落盘地保存当前状态。 */
  save(): void {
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
}

/** 容忍旧版本/缺字段的状态文件 */
function normalize(s: Partial<PersistentState> | null | undefined): PersistentState {
  const base = freshState();
  if (!s || typeof s !== 'object') return base;
  const queueId = typeof s.queueId === 'string' && s.queueId.trim() !== '' ? s.queueId : base.queueId;
  const targetId =
    typeof s.targetId === 'string' && s.targetId.trim() !== '' ? s.targetId : queueId;
  return {
    version: 1,
    queueId,
    targetId,
    queueCreatedAt: Number.isFinite(s.queueCreatedAt) ? (s.queueCreatedAt as number) : base.queueCreatedAt,
    nextSeq: Number.isInteger(s.nextSeq) ? (s.nextSeq as number) : 0,
    tasks: (s.tasks as PersistentState['tasks']) ?? {},
    workers: (s.workers as PersistentState['workers']) ?? {},
    controls: Array.isArray(s.controls) ? (s.controls as PersistentState['controls']) : [],
  };
}
