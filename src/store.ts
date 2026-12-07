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

export function freshState(): PersistentState {
  return { version: 1, nextSeq: 0, tasks: {}, workers: {}, controls: [], events: [] };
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
  return {
    version: 1,
    nextSeq: Number.isInteger(s.nextSeq) ? (s.nextSeq as number) : 0,
    tasks: (s.tasks as PersistentState['tasks']) ?? {},
    workers: (s.workers as PersistentState['workers']) ?? {},
    controls: Array.isArray(s.controls) ? (s.controls as PersistentState['controls']) : [],
    // 旧版本状态文件没有 events 字段：按空时间线恢复，之后的事件正常追加
    events: Array.isArray(s.events) ? (s.events as PersistentState['events']) : [],
  };
}
