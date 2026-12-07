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
 * 也可用 --url http://host:port 或环境变量 QUEUE_URL。
 */
import { readFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import type { PublicTask } from './types';

interface CliOpts {
  url: string;
}

let urlOverride: string | undefined;

/** 从 argv 中抽出全局 --url（可位于子命令前后，支持 --url=xxx），返回剩余参数 */
function extractGlobalUrl(argv: string[]): string[] {
  const rest: string[] = [];
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--url') {
      urlOverride = argv[++i];
      continue;
    }
    if (a.startsWith('--url=')) {
      urlOverride = a.slice('--url='.length);
      continue;
    }
    rest.push(a);
  }
  return rest;
}

function baseUrl(): string {
  return (urlOverride ?? process.env.QUEUE_URL ?? 'http://127.0.0.1:4100').replace(/\/+$/, '');
}

async function api(method: string, path: string, body?: unknown): Promise<{ status: number; json: any }> {
  const res = await fetch(`${baseUrl()}${path}`, {
    method,
    headers: body !== undefined ? { 'Content-Type': 'application/json' } : undefined,
    body: body !== undefined ? JSON.stringify(body) : undefined,
    signal: AbortSignal.timeout(10_000),
  });
  let json: any = null;
  try {
    json = await res.json();
  } catch {
    /* ignore */
  }
  return { status: res.status, json };
}

function fail(message: string): never {
  console.error(`错误: ${message}`);
  process.exit(1);
}

function fmtTime(ts?: number | null): string {
  if (!ts) return '-';
  return new Date(ts).toLocaleString('zh-CN', { hour12: false });
}

/** HH:MM:SS.mmm 格式，便于在同一时间线里比对毫秒级先后 */
function fmtClock(ts: number | null | undefined): string {
  if (ts === null || ts === undefined) return '待确认';
  const d = new Date(ts);
  const p = (n: number, l = 2) => String(n).padStart(l, '0');
  return `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}.${p(d.getMilliseconds(), 3)}`;
}

/** 相对基准的毫秒偏移，如 +0.000s / +1.234s；无值时显示待确认 */
function fmtOffset(ts: number | null | undefined, base: number): string {
  if (ts === null || ts === undefined) return '待确认';
  const delta = (ts - base) / 1000;
  const sign = delta > 0 ? '+' : '';
  return `${sign}${delta.toFixed(3)}s`;
}

interface LeaseTimelineLike {
  leaseId: string;
  epoch: number;
  workerId: string;
  leaseStatus: string;
  dispatchedAt: number;
  startedAt: number | null;
  exitedAt: number | null;
  resultAcceptedAt: number | null;
  resultRejectedAt: number | null;
  events: Array<{ id: string; type: string; occurredAt: number; recordedAt: number; source: string }>;
}

interface TimelineLike {
  taskId: string;
  seq: number;
  status: string;
  quota: number;
  serverTime: number;
  leases: LeaseTimelineLike[];
  events: Array<{ id: string; type: string; occurredAt: number; recordedAt: number; source: string; leaseId: string; epoch: number }>;
}

const EVENT_LABELS: Record<string, string> = {
  dispatched: '派发',
  'compile-started': '编译实际启动',
  'compile-exited': '编译实际退出',
  'result-accepted': '结果接收',
  'result-rejected': '结果被拒',
};

function printTimeline(tl: TimelineLike, asJson: boolean): void {
  if (asJson) {
    console.log(JSON.stringify(tl, null, 2));
    return;
  }
  const statusText: Record<string, string> = {
    queued: '排队中',
    running: '执行中',
    succeeded: '已成功',
    failed: '已失败',
  };
  console.log(`任务 ${tl.taskId}  (seq=${tl.seq})  状态: ${statusText[tl.status] ?? tl.status}  额度: ${tl.quota}`);
  if (tl.leases.length === 0) {
    console.log('  （尚未派发：无租约、无时间线）');
    return;
  }
  for (const l of tl.leases) {
    const base = l.dispatchedAt;
    console.log('');
    console.log(
      `执行纪元 #${l.epoch}  worker=${l.workerId} 租约=${l.leaseStatus}  leaseId=${l.leaseId}`,
    );
    const rows: Array<[string, number | null, string]> = [
      ['派发时间      ', l.dispatchedAt, '服务端派发租约'],
      ['实际启动      ', l.startedAt, '模拟编译启动信号'],
      ['实际退出      ', l.exitedAt, '子进程 close 证据'],
      ['结果接收      ', l.resultAcceptedAt, '服务端接受结果'],
    ];
    for (const [label, ts, note] of rows) {
      const pending = ts === null ? '  << 待确认' : '';
      console.log(`  ${label}: ${fmtClock(ts)}  (${fmtOffset(ts, base)})  ${note}${pending}`);
    }
    if (l.resultRejectedAt !== null) {
      console.log(
        `  结果被拒      : ${fmtClock(l.resultRejectedAt)}  (${fmtOffset(l.resultRejectedAt, base)})  迟到/失效结果未被接收`,
      );
    }
    // 事件明细：按实际发生时间排序（乱序到达也已还原），标注晚到的观测
    console.log('  事件明细（每个实际事件仅一条，按发生时间排序）:');
    for (const e of l.events) {
      const lag = e.recordedAt - e.occurredAt;
      const late = lag > 500 ? `  晚到${(lag / 1000).toFixed(2)}s` : '';
      console.log(
        `    - ${fmtClock(e.occurredAt)} (${fmtOffset(e.occurredAt, base)}) ${EVENT_LABELS[e.type] ?? e.type} [${e.source}]${late}`,
      );
    }
  }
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

async function cmdTimeline(args: string[]): Promise<void> {
  const { values, positionals } = parseArgs({
    args,
    options: { json: { type: 'boolean', default: false } },
    strict: false,
    allowPositionals: true,
  });
  const id = positionals[0];
  if (!id) fail('用法: timeline <任务ID> [--json]');
  const r = await api('GET', `/api/tasks/${encodeURIComponent(id)}/timeline`);
  if (r.status === 404) fail(`任务不存在: ${id}`);
  if (r.status !== 200) fail(`时间线查询失败: ${r.status} ${JSON.stringify(r.json?.error ?? '').slice(0, 200)}`);
  printTimeline(r.json.timeline as TimelineLike, values.json === true);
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
  const argv = extractGlobalUrl(process.argv.slice(2));
  const [cmd, ...rest] = argv;
  if (!cmd || cmd === 'help' || cmd === '--help' || cmd === '-h') {
    console.log(`配额感知持久化队列 CLI
用法:
  cli submit --quota <整数额度> (--input '<JSON>' | --input-file <path>) [--json]
  cli status <任务ID> [--json]
  cli timeline <任务ID> [--json]   按任务查时间线：派发/实际启动/实际退出/结果接收（缺证据显示待确认）
  cli result <任务ID>
  cli list
  cli stats
  cli wait <任务ID> [--timeout-ms <毫秒>]

连接地址: --url <url> 或环境变量 QUEUE_URL（默认 http://127.0.0.1:4100）`);
    return;
  }
  switch (cmd) {
    case 'submit':
      await cmdSubmit(rest);
      break;
    case 'status':
      await cmdStatus(rest);
      break;
    case 'timeline':
      await cmdTimeline(rest);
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

main().catch((e) => fail(String(e instanceof Error ? e.message : e)));
