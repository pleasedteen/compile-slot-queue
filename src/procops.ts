/**
 * 本机进程存活探测（供服务端回收孤儿编译使用）。
 *
 * 队列服务与 worker/编译进程同机运行，因此服务端可以用 PID 判断：
 *  - 旧编译子进程是否真的已经退出（配额只有在确认退出后才回收）；
 *  - 领取租约的 worker 进程是否还活着（活着就等它自己走结束确认流程，
 *    死了/僵硬了才由服务端代为终止孤儿编译）。
 *
 * 防 PID 复用：登记编译进程时同时记录 /proc/<pid>/stat 的 starttime
 * （同一 PID 被系统复用后 starttime 必然不同），探测时比对，不一致即视为
 * 原进程已退出；发信号前再次校验身份，绝不向疑似复用的 PID 发信号。
 *
 * 僵尸进程（父进程已死、尚未被 init 回收）state 为 Z，一律视为已退出。
 * 非 Linux 平台没有 /proc 时退化为 kill(pid, 0) 存活探测，且不会主动发信号
 * （无法确认身份，保守起见不杀）。
 */
import { readFileSync } from 'node:fs';

export type ProbeResult = 'alive' | 'dead';

interface ProcStat {
  state: string;
  /** 进程启动时间（jiffies），同一 PID 复用后不同，作为身份指纹 */
  startKey: string;
}

function readProcStat(pid: number): ProcStat | null {
  let raw: string;
  try {
    // 同步读取：/proc 是小文件，且 reaper 在定时器里同步执行
    raw = readFileSync(`/proc/${pid}/stat`, 'utf8');
  } catch {
    return null;
  }
  // comm 字段可能含空格/括号，必须从最后一个 ')' 之后解析
  const idx = raw.lastIndexOf(')');
  if (idx === -1) return null;
  const fields = raw.slice(idx + 2).split(' ');
  // fields[0]=state(第 3 列) … fields[19]=starttime(第 22 列)
  if (fields.length < 20) return null;
  return { state: fields[0], startKey: fields[19] };
}

/** 读取进程的启动时间指纹；进程不存在或 /proc 不可读时返回 undefined */
export function pidStartKey(pid: number): string | undefined {
  return readProcStat(pid)?.startKey;
}

/**
 * 探测进程是否存活。
 * - startKey 提供时：不匹配 => 原进程已退出、PID 已被复用 => 'dead'；
 * - 僵尸（Z/X）=> 'dead'；
 * - /proc 不可用：kill(pid,0) 兜底（EPERM 视为存活）。
 */
export function probePid(pid: number, startKey?: string): ProbeResult {
  const st = readProcStat(pid);
  if (st) {
    if (startKey !== undefined && st.startKey !== startKey) return 'dead';
    if (st.state === 'Z' || st.state === 'X' || st.state === 'x') return 'dead';
    return 'alive';
  }
  try {
    process.kill(pid, 0);
    return 'alive';
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === 'EPERM') return 'alive';
    return 'dead';
  }
}

/** 用 /proc/<pid>/cmdline 兜底确认这是本系统的 mock-compile 进程 */
function cmdlineLooksLikeMockCompile(pid: number): boolean {
  try {
    const cmd = readFileSync(`/proc/${pid}/cmdline`, 'utf8');
    return cmd.includes('mock-compile');
  } catch {
    return false;
  }
}

/**
 * 仅当确认 pid 仍是当初登记的那个编译进程时才发信号。
 * startKey 匹配即视为身份确认（登记时记录的就是 worker 拉起的 mock-compile）；
 * 没有 startKey 时用 cmdline 兜底确认。身份无法确认则一律不动手。
 */
export function trySignalMockCompile(pid: number, signal: 'SIGTERM' | 'SIGKILL', startKey?: string): boolean {
  if (probePid(pid, startKey) !== 'alive') return false;
  if (startKey === undefined && !cmdlineLooksLikeMockCompile(pid)) return false;
  try {
    process.kill(pid, signal);
    return true;
  } catch {
    return false;
  }
}
