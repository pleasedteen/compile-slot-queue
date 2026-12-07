/**
 * 长轮询等待注册表（仅内存，不持久化）。
 *
 * 空队列时 worker 的 claim / controls 请求不再以 100ms 节奏反复短轮询，
 * 而是挂在本注册表上：
 *  - 队列状态发生任何可能影响调度/控制的变化时，QueueService 发出变更通知，
 *    hub.pokeAll() 唤醒所有挂起请求，由各自的 HTTP 处理循环重新选择/取控制；
 *  - 到达客户端约定的等待上限时返回 'timeout'，处理层回 204/空控制，worker 立即重挂；
 *  - 客户端在任务可派前断开（进程退出、AbortController、连接重置）时返回 'closed'，
 *    处理层直接结束——绝不会为已断开的等待创建租约、占用额度或消耗让行次数。
 *
 * Node 单线程 + QueueService 的同步临界区保证：唤醒后的重新选择不会交错。
 */
import type { IncomingMessage, ServerResponse } from 'node:http';
import type { QueueMetrics } from './metrics';

export type ParkReason = 'wake' | 'timeout' | 'closed';
export type ParkChannel = 'claim' | 'control';

export interface ParkOptions {
  channel: ParkChannel;
  workerId: string;
  /** 本次挂起最多等待毫秒数（>0） */
  waitMs: number;
}

interface ParkedWaiter {
  id: number;
  channel: ParkChannel;
  workerId: string;
  timer: NodeJS.Timeout;
  settled: boolean;
  settle: (reason: ParkReason) => void;
}

export class LongPollHub {
  private readonly waiters = new Set<ParkedWaiter>();
  private nextId = 1;

  constructor(private readonly metrics: QueueMetrics) {}

  get claimWaiterCount(): number {
    let n = 0;
    for (const w of this.waiters) if (w.channel === 'claim') n += 1;
    return n;
  }

  get controlWaiterCount(): number {
    let n = 0;
    for (const w of this.waiters) if (w.channel === 'control') n += 1;
    return n;
  }

  get size(): number {
    return this.waiters.size;
  }

  /**
   * 挂起一个 HTTP 请求直到被唤醒/超时/断开。
   * 注意：调用方在 park 返回 'wake' 后应重新执行服务端选择；
   * 返回 'closed' 时连接已不可写，不要再写响应或调用会产生副作用的调度。
   */
  park(req: IncomingMessage, res: ServerResponse, opts: ParkOptions): Promise<ParkReason> {
    return new Promise<ParkReason>((resolve) => {
      const id = this.nextId += 1;
      const waitMs = Math.max(1, Math.floor(opts.waitMs));
      let timer: NodeJS.Timeout;

      const finish = (reason: ParkReason): void => {
        if (w.settled) return;
        w.settled = true;
        clearTimeout(timer);
        req.off('aborted', onAborted);
        res.off('close', onResClose);
        this.waiters.delete(w);
        if (opts.channel === 'claim') this.metrics.claimWaiters = Math.max(0, this.metrics.claimWaiters - 1);
        else this.metrics.controlWaiters = Math.max(0, this.metrics.controlWaiters - 1);
        resolve(reason);
      };

      const onAborted = (): void => finish('closed');
      // 正常 res.end() 后也会触发 close，但那时我们已移除监听；
      // 这里只把“响应未正常结束就关闭”视为客户端断开。
      const onResClose = (): void => {
        if (!res.writableFinished) finish('closed');
      };

      const w: ParkedWaiter = {
        id,
        channel: opts.channel,
        workerId: opts.workerId,
        timer: undefined as unknown as NodeJS.Timeout,
        settled: false,
        settle: (reason) => finish(reason),
      };

      req.on('aborted', onAborted);
      res.on('close', onResClose);
      timer = setTimeout(() => finish('timeout'), waitMs);
      // 挂起计时器不阻止进程退出（HTTP 监听句柄本身保持事件循环）
      timer.unref?.();
      w.timer = timer;

      this.waiters.add(w);
      if (opts.channel === 'claim') this.metrics.claimWaiters += 1;
      else this.metrics.controlWaiters += 1;

      // 注意：POST body 读完后 IncomingMessage 在 Node 22 下可能已 autoDestroy
      // （req.destroyed=true），但底层连接与响应仍可正常写入——绝不能据此判定断开。
      // 只以响应对象是否已销毁为准；客户端中途断开会触发 res 'close'。
      if (res.destroyed) {
        finish('closed');
      }
    });
  }

  /** 队列状态变化时唤醒全部挂起等待者（它们会重新检查自己的调度/控制条件） */
  pokeAll(): void {
    for (const w of [...this.waiters]) {
      w.settle('wake');
    }
  }

  /** 服务关闭时释放全部挂起请求（处理层按 closed 退出，或由 shutdown 先回 204） */
  closeAll(): void {
    for (const w of [...this.waiters]) {
      w.settle('closed');
    }
  }
}
