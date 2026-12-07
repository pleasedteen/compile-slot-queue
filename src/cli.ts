#!/usr/bin/env node
/**
 * 队列命令行客户端。
 *
 * 用法（先 npm run build）：
 *   QUEUE_URL=http://127.0.0.1:4100 node dist/src/cli.js submit --quota 2 \
 *       --input '{"name":"web-build","durationMs":1500}'
 *   node dist/src/cli.js submit --quota 1 --input-file examples/tasks/ok.json
 *   node dist/src/cli.js status T1
 *   node dist/src/cli.js result T1
 *   node dist/src/cli.js list
 *   node dist/src/cli.js stats
 *   node dist/src/cli.js wait T1 --timeout-ms 60000
 *
 * 连接地址: --url http://host:port 或环境变量 QUEUE_URL（默认 http://127.0.0.1:4100）。
 * 目标身份防护（防止把任务投到复用同一地址/状态路径的新队列）：
 *   --queue-id <queueId> 或环境变量 QUEUE_QUEUE_ID，或 --target-file target.json
 *   （也可用 QUEUE_TARGET_FILE）。绑定后每个请求带 X-Queue-Id 并校验响应身份；
 *   不符时打印“目标不符”并以退出码 1 拒绝操作（提交不会被错误队列接受）。
 */
import { readFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import {
  identityRequestHeaders,
  resolveTarget,
  TargetMismatchError,
  TARGET_MISMATCH_CODE,
  verifyResponseIdentity,
} from './target';
import type { PublicTask } from './types';

interface CliOpts {
  url: string;
  queueId: string | null;
}

let urlOverride: string | undefined;
let queueIdOverride: string | undefined;
let targetFileOverride: string | undefined;

/** 从 argv 中抽出全局目标参数（--url/--queue-id/--target-id/--target-file，
 *  可位于子命令前后，支持 --flag=value），返回剩余参数。
 *  --target-id 是 --queue-id 的同义别名（“目标身份”术语）。 */
function extractGlobalTargetArgs(argv: string[]): string[] {
  const rest: string[] = [];
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--url' || a === '--queue-id' || a === '--target-id' || a === '--target-file') {
      const value = argv[++i];
      if (a === '--url') urlOverride = value;
      else if (a === '--queue-id' || a === '--target-id') queueIdOverride = value;
      else targetFileOverride = value;
      continue;
    }
    if (a.startsWith('--url=')) {
      urlOverride = a.slice('--url='.length);
      continue;
    }
    if (a.startsWith('--queue-id=')) {
      queueIdOverride = a.slice('--queue-id='.length);
      continue;
    }
    if (a.startsWith('--target-id=')) {
      queueIdOverride = a.slice('--target-id='.length);
      continue;
    }
    if (a.startsWith('--target-file=')) {
      targetFileOverride = a.slice('--target-file='.length);
      continue;
    }
    rest.push(a);
  }
  return rest;
}

function target(): CliOpts {
  const t = resolveTarget({
    urlArg: urlOverride ?? null,
    queueIdArg: queueIdOverride ?? null,
    targetFileArg: targetFileOverride ?? process.env.QUEUE_TARGET_FILE ?? null,
    env: process.env,
    defaultUrl: 'http://127.0.0.1:4100',
  });
  return { url: t.url, queueId: t.queueId };
}

async function api(method: string, path: string, body?: unknown): Promise<{ status: number; json: any }> {
  const t = target();
  const res = await fetch(`${t.url}${path}`, {
    method,
    headers: {
      ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}),
      ...identityRequestHeaders(t.queueId),
    },
    body: body !== undefined ? JSON.stringify(body) : undefined,
    signal: AbortSignal.timeout(10_000),
  });
  // 客户端侧身份复核：即使服务端不强制请求头，响应头暴露了不同 queueId 也拒绝。
  verifyResponseIdentity(res.headers, t.queueId);
  let json: any = null;
  try {
    json = await res.json();
  } catch {
    /* ignore */
  }
  // 服务端强制校验返回的 TARGET_MISMATCH：转成带“目标不符”的可读错误。
  if (res.status === 409 && json?.error?.code === TARGET_MISMATCH_CODE) {
    const actualId =
      typeof json.error?.queueId === 'string'
        ? json.error.queueId
        : typeof json.error?.extra?.queueId === 'string'
          ? json.error.extra.queueId
          : null;
    throw new TargetMismatchError(
      t.queueId,
      actualId,
      typeof json.error?.message === 'string' ? json.error.message : undefined,
    );
  }
  return { status: res.status, json };
}

function fail(message: string): never {
  console.error(`错误: ${message}`);
  process.exit(1);
}

/** 把目标不符错误转成可读的中文失败信息（主 catch 使用） */
function describeFatal(e: unknown): string {
  if (e instanceof TargetMismatchError) {
    return `目标不符，已拒绝本次操作：${e.message}（code=${TARGET_MISMATCH_CODE}；请确认 --url/--queue-id/--target-file 指向的是同一个队列，而不是复用了相同地址或状态文件路径的新队列）`;
  }
  return String(e instanceof Error ? e.message : e);
}

function fmtTime(ts?: number): string {
  if (!ts) return '-';
  return new Date(ts).toLocaleString('zh-CN', { hour12: false });
}

function printTask(t: PublicTask, asJson: boolean): void {
  if (asJson) {
    console.log(JSON.stringify(t, null, 2));
    return;
  }
  const cur = t.leases[t.leases.length - 1];
  const statusText: Record<string, string> = {
    queued: '排队中',
    running: '执行中',
    succeeded: '已成功',
    failed: '已失败',
  };
  console.log(`任务 ${t.id}  (seq=${t.seq})`);
  console.log(`  状态:     ${statusText[t.status] ?? t.status}`);
  console.log(`  额度:     ${t.quota}`);
  console.log(`  让行次数: ${t.yieldCount} / 2`);
  console.log(`  输入:     ${JSON.stringify(t.input)}`);
  console.log(`  提交时间: ${fmtTime(t.createdAt)}`);
  if (cur) {
    console.log(`  执行纪元: #${cur.epoch} 租约=${cur.status} worker=${cur.workerId}`);
    console.log(`  租约到期: ${fmtTime(cur.expiresAt)} 续租次数=${cur.renewCount}`);
    if (cur.endReason) console.log(`  结束原因: ${cur.endReason}${cur.endSignal ? ` signal=${cur.endSignal}` : ''}`);
    if (t.leases.length > 1) {
      console.log(`  租约历史: ${t.leases.map((l) => `#${l.epoch}:${l.status}@${l.workerId}`).join(' -> ')}`);
    }
  }
  if (t.status === 'succeeded' && t.result) {
    console.log(`  结果:     ${JSON.stringify(t.result, null, 2)}`);
  }
  if (t.status === 'failed' && t.error) {
    console.log(`  错误:     ${t.error}`);
  }
  if (t.finishedAt) console.log(`  完成时间: ${fmtTime(t.finishedAt)}`);
}

async function cmdSubmit(args: string[]): Promise<void> {
  const { values } = parseArgs({
    args,
    options: {
      quota: { type: 'string' },
      input: { type: 'string' },
      'input-file': { type: 'string' },
      json: { type: 'boolean', default: false },
    },
    strict: true,
    allowPositionals: true,
  });
  const quota = Number(values.quota);
  if (!Number.isInteger(quota) || quota <= 0) fail('必须用 --quota 指定正整数额度');

  let inputText: string | undefined = values.input;
  if (values['input-file']) {
    inputText = readFileSync(String(values['input-file']), 'utf8');
  }
  if (inputText === undefined) {
    // 给一个开箱即用的默认模拟编译输入
    inputText = JSON.stringify({ name: 'demo-mock-compile', durationMs: 1000, memoryMb: 512 });
    console.error('未提供 --input/--input-file，使用默认模拟编译输入');
  }
  let input: unknown;
  try {
    input = JSON.parse(inputText);
  } catch (e) {
    fail(`输入不是合法 JSON: ${String(e)}`);
  }

  const r = await api('POST', '/api/tasks', { input, quota });
  if (r.status !== 201) fail(`${r.json?.error?.code ?? r.status}: ${r.json?.error?.message ?? '提交失败'}`);
  if (values.json) {
    console.log(JSON.stringify(r.json.task, null, 2));
  } else {
    console.log(`已提交 ${r.json.task.id}（seq=${r.json.task.seq}, quota=${quota}）`);
    console.log(`查询: node dist/src/cli.js status ${r.json.task.id}`);
  }
}

async function cmdStatus(args: string[]): Promise<void> {
  const { values, positionals } = parseArgs({
    args,
    options: { json: { type: 'boolean', default: false } },
    strict: false,
    allowPositionals: true,
  });
  const id = positionals[0];
  if (!id) fail('用法: status <任务ID>');
  const r = await api('GET', `/api/tasks/${encodeURIComponent(id)}`);
  if (r.status === 404) fail(`任务不存在: ${id}`);
  if (r.status !== 200) fail(`查询失败: ${r.status}`);
  printTask(r.json.task as PublicTask, values.json === true);
}

async function cmdResult(args: string[]): Promise<void> {
  const { positionals } = parseArgs({ args, options: {}, strict: false, allowPositionals: true });
  const id = positionals[0];
  if (!id) fail('用法: result <任务ID>');
  const r = await api('GET', `/api/tasks/${encodeURIComponent(id)}`);
  if (r.status !== 200) fail(`查询失败: ${r.status}`);
  const t = r.json.task as PublicTask;
  if (t.status === 'succeeded') {
    console.log(JSON.stringify(t.result ?? { output: '(无结果)' }, null, 2));
  } else if (t.status === 'failed') {
    console.log(JSON.stringify({ ok: false, error: t.error }, null, 2));
    process.exitCode = 2;
  } else {
    console.log(`任务 ${id} 当前状态: ${t.status}，尚无最终结果`);
  }
}

async function cmdList(): Promise<void> {
  const r = await api('GET', '/api/tasks');
  if (r.status !== 200) fail(`列表查询失败: ${r.status}`);
  const tasks = r.json.tasks as PublicTask[];
  if (tasks.length === 0) {
    console.log('(队列中没有任务)');
    return;
  }
  const header = ['ID', 'SEQ', 'QUOTA', '状态', '让行', '纪元', 'WORKER', '输入名'];
  const rows = tasks.map((t) => {
    const cur = t.leases[t.leases.length - 1];
    return [
      t.id,
      String(t.seq),
      String(t.quota),
      t.status,
      `${t.yieldCount}/2`,
      String(t.leases.length),
      cur?.workerId ?? '-',
      String(t.input?.name ?? '-'),
    ];
  });
  const widths = header.map((h, i) => Math.max(h.length, ...rows.map((r) => r[i].length)));
  console.log(header.map((h, i) => h.padEnd(widths[i])).join('  '));
  console.log(widths.map((w) => '-'.repeat(w)).join('  '));
  for (const row of rows) console.log(row.map((c, i) => c.padEnd(widths[i])).join('  '));
}

async function cmdStats(): Promise<void> {
  const r = await api('GET', '/api/stats');
  if (r.status !== 200) fail(`统计查询失败: ${r.status}`);
  const s = r.json;
  console.log(`总额度=${s.capacity} 已占用=${s.heldQuota}（活跃 ${s.activeQuota} + 超时回收中 ${s.drainingQuota}）`);
  console.log(`任务: 排队 ${s.queuedCount} / 执行中 ${s.runningCount} / 成功 ${s.succeededCount} / 失败 ${s.failedCount}；累计让行许可 ${s.yieldPermitsUsed}`);
  console.log('工作进程:');
  for (const w of s.workers) {
    console.log(`  - ${w.id} concurrency=${w.concurrency} 占用槽位=${w.activeSlots} 最近心跳 ${w.lastSeenAgoMs}ms 前`);
  }
}

async function cmdWait(args: string[]): Promise<void> {
  const { values, positionals } = parseArgs({
    args,
    options: { 'timeout-ms': { type: 'string', default: '60000' } },
    strict: false,
    allowPositionals: true,
  });
  const id = positionals[0];
  if (!id) fail('用法: wait <任务ID> [--timeout-ms 60000]');
  const timeout = Number(values['timeout-ms']);
  const deadline = Date.now() + (Number.isFinite(timeout) ? timeout : 60000);
  for (;;) {
    const r = await api('GET', `/api/tasks/${encodeURIComponent(id)}`);
    if (r.status === 200) {
      const t = r.json.task as PublicTask;
      if (t.status === 'succeeded' || t.status === 'failed') {
        printTask(t, false);
        process.exit(t.status === 'succeeded' ? 0 : 2);
      }
      process.stdout.write(`\r等待 ${id} ... status=${t.status} yield=${t.yieldCount}        `);
    }
    if (Date.now() > deadline) fail(`等待 ${id} 超时`);
    await new Promise((r) => setTimeout(r, 500));
  }
}

async function main(): Promise<void> {
  const argv = extractGlobalTargetArgs(process.argv.slice(2));
  const [cmd, ...rest] = argv;
  if (!cmd || cmd === 'help' || cmd === '--help' || cmd === '-h') {
    console.log(`配额感知持久化队列 CLI
用法:
  cli submit --quota <整数额度> (--input '<JSON>' | --input-file <path>) [--json]
  cli status <任务ID> [--json]
  cli result <任务ID>
  cli list
  cli stats
  cli wait <任务ID> [--timeout-ms <毫秒>]

连接地址: --url <url> 或环境变量 QUEUE_URL（默认 http://127.0.0.1:4100）
目标绑定: --queue-id <queueId>（同义 --target-id）或 QUEUE_QUEUE_ID（同义 QUEUE_TARGET_ID），
          或 --target-file <target.json>（也可用 QUEUE_TARGET_FILE）；身份不符时拒绝一切操作并报“目标不符”。`);
    return;
  }
  switch (cmd) {
    case 'submit':
      await cmdSubmit(rest);
      break;
    case 'status':
      await cmdStatus(rest);
      break;
    case 'result':
      await cmdResult(rest);
      break;
    case 'list':
      await cmdList();
      break;
    case 'stats':
      await cmdStats();
      break;
    case 'wait':
      await cmdWait(rest);
      break;
    default:
      fail(`未知命令: ${cmd}（用 help 查看用法）`);
  }
}

main().catch((e) => fail(describeFatal(e)));
