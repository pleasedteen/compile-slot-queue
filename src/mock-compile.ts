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
 */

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
  process.stdout.write(line, () => {
    process.exit(exitCode);
  });
  // 兜底：极端情况下回调未触发也不允许任务永久挂住
  setTimeout(() => process.exit(exitCode), 2000).unref();
}

/**
 * 发出启停信号行（worker 采集为时间线的“实际启动/实际退出”证据）。
 * 行格式：MOCK_EVENT {"type":"...","ts":<epoch ms>,...}
 *  - compile-started：进程真正开始执行模拟编译时立即发出；
 *  - compile-stopping：收到信号或自然运行结束、即将退出前发出（SIGKILL 无法
 *    捕获时该行可能缺失，worker 以 close 事件作为实际退出的最终证据）。
 */
function emitEvent(type: 'compile-started' | 'compile-stopping', extra?: Record<string, unknown>): void {
  try {
    process.stdout.write(`MOCK_EVENT ${JSON.stringify({ type, ts: Date.now(), pid: process.pid, ...(extra ?? {}) })}\n`);
  } catch {
    /* 管道已关闭等极端情况：忽略，worker 还有 close 兜底证据 */
  }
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
  // 实际启动信号：worker 据此上报 compile-started（与派发时间区分，排查“派了没跑”）
  emitEvent('compile-started', { mode: spec.mode });

  process.on('SIGTERM', () => {
    log('received SIGTERM');
    if (spec.ignoreTerm) {
      log('SIGTERM ignored by stuck compile (will need SIGKILL)');
      return; // 不退出：模拟不可中断的卡死编译
    }
    log('terminating on SIGTERM');
    emitEvent('compile-stopping', { signal: 'SIGTERM' });
    process.exit(143);
  });
  process.on('SIGINT', () => {
    log('received SIGINT, exiting');
    emitEvent('compile-stopping', { signal: 'SIGINT' });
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
      emitEvent('compile-stopping', { reason: 'hang-timeout' });
      emitEnvelopeAndExit({ ok: true, result }, 0);
      return;
    }

    await sleep(Math.max(0, spec.durationMs ?? 0));

    if (spec.mode === 'fail') {
      const errMsg = spec.message ?? `mock compile "${name}" failed at attempt ${attempt}`;
      console.error(`[mock ${name}#attempt${attempt}] ERROR ${errMsg}`);
      emitEvent('compile-stopping', { reason: 'compile-failed' });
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
    emitEvent('compile-stopping', { reason: 'natural-exit' });
    emitEnvelopeAndExit({ ok: true, result }, 0);
  };

  run().catch((e) => {
    console.error('[mock] fatal:', e);
    process.exit(2);
  });
}

main();
