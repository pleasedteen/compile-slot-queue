#!/usr/bin/env node
/**
 * 本地模拟编译任务（由 worker 作为子进程拉起）。
 *
 * 输入来自环境变量 TASK_INPUT（JSON，结构见 CompileInput），
 * MOCK_ATTEMPT 为当前执行纪元（1 起）。
 *
 * 行为：
 *  - mode=ok   等待 durationMs 后输出 MOCK_RESULT 并以 0 退出；
 *  - mode=fail 等待后输出失败标记并以 1 退出；
 *  - mode=hang 一直卡住（安全上限 durationMs 或 60s），可选择忽略 SIGTERM，
 *    用于验证 worker 必须 SIGKILL 才能结束卡死的旧执行。
 *
 * worker 从 stdout 中解析最后一行 `MOCK_RESULT {...}` 作为结果。
 *
 * 观测钩子：设置环境变量 MOCK_EVENT_LOG 时，把 start/exit 等生命周期事件
 * 以 JSON 行追加到该文件（位于队列账本之外，供集成测试独立验证启停顺序）。
 */

import { appendFileSync } from 'node:fs';

/** 父进程（worker）可能已死：stdout 管道断裂时写日志不能拖垮编译进程本身 */
process.stdout.on('error', () => undefined);
process.stderr.on('error', () => undefined);

const EVENT_LOG = process.env.MOCK_EVENT_LOG;

function appendEvent(event: string, extra: Record<string, unknown> = {}): void {
  if (!EVENT_LOG) return;
  try {
    appendFileSync(
      EVENT_LOG,
      `${JSON.stringify({
        t: Date.now(),
        src: 'mock',
        event,
        taskId: process.env.MOCK_TASK_ID,
        epoch: Number(process.env.MOCK_ATTEMPT ?? '1') || 1,
        pid: process.pid,
        ...extra,
      })}\n`,
    );
  } catch {
    /* 观测通道失败不影响编译 */
  }
}

interface AttemptSpec {
  mode?: 'ok' | 'fail' | 'hang';
  durationMs?: number;
  ignoreTerm?: boolean;
  message?: string;
}

function parseInput(): AttemptSpec & { name?: string; memoryMb?: number; attempts?: Record<string, AttemptSpec> } {
  try {
    return JSON.parse(process.env.TASK_INPUT ?? '{}');
  } catch {
    return {};
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * 输出最终 MOCK_RESULT 信封并在 stdout 刷盘后退出。
 * 信封协议与 worker -> 服务端的提交体一致：{ ok:true, result:{...} }
 * 或 { ok:false, error:'...' }。
 * 注意：子进程的 stdout 是管道，console.log/process.stdout.write 是异步的；
 * 若写完立刻 process.exit，最后一行（正是 worker 要解析的结果）可能被截断。
 */
function emitEnvelopeAndExit(
  envelope: { ok: boolean; result?: Record<string, unknown>; error?: string },
  exitCode: number,
): void {
  const line = `MOCK_RESULT ${JSON.stringify(envelope)}\n`;
  appendEvent('exit', { code: exitCode, ok: envelope.ok === true });
  process.stdout.write(line, () => {
    process.exit(exitCode);
  });
  // 兜底：极端情况下回调未触发也不允许任务永久挂住
  setTimeout(() => process.exit(exitCode), 2000).unref();
}

function main(): void {
  const input = parseInput();
  const attempt = Number(process.env.MOCK_ATTEMPT ?? '1') || 1;
  const base: Required<Omit<AttemptSpec, 'message'>> & { message?: string } = {
    mode: input.mode ?? 'ok',
    durationMs: input.durationMs ?? 800,
    ignoreTerm: input.ignoreTerm ?? false,
    message: input.message,
  };
  const override = input.attempts?.[String(attempt)] ?? input.attempts?.[attempt as unknown as string];
  const spec: AttemptSpec = {
    mode: override?.mode ?? base.mode,
    durationMs: override?.durationMs ?? base.durationMs,
    ignoreTerm: override?.ignoreTerm ?? base.ignoreTerm,
    message: override?.message ?? base.message,
  };

  const name = input.name ?? 'mock-compile';
  const startedAt = Date.now();
  const log = (msg: string) => {
    console.log(`[mock ${name}#attempt${attempt} pid=${process.pid}] ${msg}`);
  };

  log(
    `start mode=${spec.mode} durationMs=${spec.durationMs} ignoreTerm=${spec.ignoreTerm} memoryMb=${input.memoryMb ?? '-'}`,
  );
  appendEvent('start', { name, mode: spec.mode });

  process.on('SIGTERM', () => {
    log('received SIGTERM');
    if (spec.ignoreTerm) {
      log('SIGTERM ignored by stuck compile (will need SIGKILL)');
      appendEvent('sigterm-ignored');
      return; // 不退出：模拟不可中断的卡死编译
    }
    log('terminating on SIGTERM');
    appendEvent('exit', { code: 143, signal: 'SIGTERM' });
    process.exit(143);
  });
  process.on('SIGINT', () => {
    log('received SIGINT, exiting');
    process.exit(130);
  });

  const run = async () => {
    if (spec.mode === 'hang') {
      const hangMs = spec.durationMs && spec.durationMs > 0 ? spec.durationMs : 60_000;
      log(`hanging for up to ${hangMs}ms (waiting to be killed)`);
      await sleep(hangMs);
      // 安全网：即使没有被 kill，也不会永远占用
      const result = {
        ok: true,
        attempt,
        name,
        output: `mock compile ${name} ended after hang timeout`,
        durationMs: Date.now() - startedAt,
        childPid: process.pid,
        memoryMb: input.memoryMb,
      };
      emitEnvelopeAndExit({ ok: true, result }, 0);
      return;
    }

    await sleep(Math.max(0, spec.durationMs ?? 0));

    if (spec.mode === 'fail') {
      const errMsg = spec.message ?? `mock compile "${name}" failed at attempt ${attempt}`;
      console.error(`[mock ${name}#attempt${attempt}] ERROR ${errMsg}`);
      emitEnvelopeAndExit({ ok: false, error: errMsg }, 1);
      return;
    }

    const modules = 128 + (attempt % 7) * 16;
    const result = {
      ok: true,
      attempt,
      name,
      output: `compiled ${name}: ${modules} modules, 0 errors, 0 warnings in ${Date.now() - startedAt}ms`,
      durationMs: Date.now() - startedAt,
      childPid: process.pid,
      memoryMb: input.memoryMb ?? null,
    };
    log(`done: ${result.output}`);
    emitEnvelopeAndExit({ ok: true, result }, 0);
  };

  run().catch((e) => {
    console.error('[mock] fatal:', e);
    process.exit(2);
  });
}

main();
