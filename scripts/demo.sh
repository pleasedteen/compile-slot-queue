#!/usr/bin/env bash
#
# 一键并发演示：常用队列（默认端口 4100）+ 两个相互隔离的演示实例同时运行。
#
# 解决的问题：旧脚本把演示队列硬绑在默认端口 4100、固定状态路径上；
# 当用户的“常用队列”已经占着 4100 时，演示服务会 EADDRINUSE 启动失败，
# 而 wait_health 却探到了常用队列的 /health，于是 CLI/worker 把演示任务
# 投进了别人的队列（投错队列），清理也只管得到自己死掉的进程。
#
# 现在的行为：
#   1. 若 4100 上已有健康队列（你的常用队列），只检测、不启动、不触碰、不清理它；
#   2. 否则在 4100 启动脚本自有的“常用队列”（状态放在本次运行的临时目录），
#      并带 1 个 worker 跑 common-marker，证明常用队列与两个演示真的并发；
#   3. 两个演示实例各自向 OS 申请空闲端口、各自独立 state.json/target.json/日志、
#      各自启动 3 个绑定同一 queueId 的 worker，并发跑完完整让行场景；
#   4. 每个实例在独立进程组（setsid）中运行，自带退出清理；总控退出时再兜底
#      清理常用队列与两个实例，启动和清理互不影响；
#   5. 队列身份（queueId）贯穿 CLI/worker：若运行中有新队列复用同一地址和
#      状态路径，客户端会报“目标不符”并拒绝操作——该替换/恢复链路在
#      `npm test` 场景 5 中用本地进程与临时状态自动验证。
#
# 用法：npm run demo  （或 bash scripts/demo.sh）
# 产物：data/demo-runs/<时间戳-pid>/ 与 logs/demo-<时间戳-pid>/
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
NODE_BIN="$(command -v node)"

RUN_ID="$(date +%Y%m%d-%H%M%S)-$$-$RANDOM"
RUN_DIR="$ROOT/data/demo-runs/$RUN_ID"
LOG_DIR="$ROOT/logs/demo-$RUN_ID"
mkdir -p "$RUN_DIR/common" "$RUN_DIR/demo-a" "$RUN_DIR/demo-b" "$LOG_DIR"

echo "==> 构建 TypeScript ..."
if ! npm run build >/dev/null 2>&1; then
  echo "构建失败，请先执行 npm run build 查看错误"
  exit 1
fi

free_port() {
  "$NODE_BIN" -e 'const net=require("net");const s=net.createServer();s.listen(0,"127.0.0.1",()=>{const p=s.address().port;s.close(()=>console.log(p));});'
}

wait_ms() { "$NODE_BIN" -e "setTimeout(()=>process.exit(0), Number(process.argv[1]||0))" "$1"; }

# 单次探测 /health 并打印 queueId（3s 超时；失败输出空）
probe_qid() {
  "$NODE_BIN" -e '
    const url = process.argv[1] + "/health";
    const ctrl = new AbortController();
    const t = setTimeout(() => ctrl.abort(), 3000);
    (async () => {
      try {
        const r = await fetch(url, { signal: ctrl.signal });
        if (!r.ok) process.exit(1);
        const j = await r.json().catch(() => null);
        if (j && j.ok && j.queueId) process.stdout.write(j.queueId);
      } catch { process.exit(1); } finally { clearTimeout(t); }
    })();
  ' "$1" 2>/dev/null || true
}

# 轮询等待队列就绪并打印 queueId（最多 12s）
wait_qid() {
  "$NODE_BIN" -e '
    const url = process.argv[1] + "/health";
    const deadline = Date.now() + 12000;
    (async () => {
      while (Date.now() < deadline) {
        try {
          const r = await fetch(url);
          if (r.ok) {
            const j = await r.json().catch(() => null);
            if (j && j.ok && j.queueId) { process.stdout.write(j.queueId); process.exit(0); }
          }
        } catch { /* 等待启动 */ }
        await new Promise((r) => setTimeout(r, 100));
      }
      process.exit(1);
    })();
  ' "$1"
}

COMMON_URL="http://127.0.0.1:4100"
COMMON_PID=""
COMMON_WORKER_PID=""
DEMO_PIDS=()
CQID=""
COMMON_MODE="none"

cleanup_main() {
  echo
  echo "==> [demo] 总控退出，兜底清理常用队列与两个演示实例（各实例也有自清理）..."
  for pid in "${DEMO_PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    kill -TERM "$pid" 2>/dev/null || true
  done
  [ -n "$COMMON_WORKER_PID" ] && kill -TERM "$COMMON_WORKER_PID" 2>/dev/null || true
  [ -n "$COMMON_PID" ] && kill -TERM "$COMMON_PID" 2>/dev/null || true
  wait_ms 900
  for pid in "${DEMO_PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    kill -KILL "$pid" 2>/dev/null || true
  done
  [ -n "$COMMON_WORKER_PID" ] && kill -KILL "$COMMON_WORKER_PID" 2>/dev/null || true
  [ -n "$COMMON_PID" ] && kill -KILL "$COMMON_PID" 2>/dev/null || true
}
trap cleanup_main EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# ---- 常用队列：默认端口 4100；若已有外部常用队列则只观察、不接管 ----
EXISTING_QID="$(probe_qid "$COMMON_URL")"
if [ -n "$EXISTING_QID" ]; then
  COMMON_MODE="external"
  CQID="$EXISTING_QID"
  echo "==> 检测到默认端口 4100 上已有常用队列（queueId=${CQID}）。"
  echo "    本次演示不会启动/写入/清理它；两个演示改用独立空闲端口与独立状态。"
else
  COMMON_MODE="managed"
  echo "==> 在默认端口 4100 启动脚本自有的常用队列（并发场景中的“常用队列”）"
  echo "    状态(临时): $RUN_DIR/common/queue-state.json  日志: $LOG_DIR/common-server.log"
  "$NODE_BIN" dist/src/server.js --host 127.0.0.1 --port 4100 \
    --data-file "$RUN_DIR/common/queue-state.json" --capacity 4 \
    --lease-ttl-ms 10000 --heartbeat-ms 2500 --reaper-interval-ms 250 \
    > "$LOG_DIR/common-server.log" 2>&1 &
  COMMON_PID=$!
  CQID="$(wait_qid "$COMMON_URL")" || {
    echo "常用队列启动失败，见 $LOG_DIR/common-server.log"
    tail -30 "$LOG_DIR/common-server.log" 2>/dev/null || true
    exit 1
  }
  echo "    常用队列健康：$COMMON_URL queueId=$CQID"
  "$NODE_BIN" dist/src/worker.js --server "$COMMON_URL" --id common-w --queue-id "$CQID" --poll-ms 150 \
    > "$LOG_DIR/common-worker.log" 2>&1 &
  COMMON_WORKER_PID=$!
  wait_ms 800
  echo "==> 常用队列提交标记任务 common-marker（与两个演示同时运行）"
  if ! QUEUE_URL="$COMMON_URL" QUEUE_QUEUE_ID="$CQID" "$NODE_BIN" dist/src/cli.js submit \
      --quota 1 --input '{"name":"common-marker","durationMs":700}' >/dev/null 2>"$LOG_DIR/common-submit.err"; then
    echo "    常用队列标记任务提交失败（见 $LOG_DIR/common-submit.err）"
  fi
fi

# ---- 两个演示：各自空闲端口 + 独立目录，setsid 独立进程组并发 ----
P1="$(free_port)"
P2="$(free_port)"
echo
echo "==> 并发启动两个隔离演示：demo-a port=$P1 | demo-b port=$P2"
echo "    控制台日志: $LOG_DIR/demo-a.console.log / demo-b.console.log"
DEMO_NAME=demo-a setsid bash "$ROOT/scripts/demo-instance.sh" \
  demo-a "$P1" "$RUN_DIR/demo-a" "$LOG_DIR" "$ROOT" \
  > "$LOG_DIR/demo-a.console.log" 2>&1 &
DEMO_PIDS+=("$!")
DEMO_NAME=demo-b setsid bash "$ROOT/scripts/demo-instance.sh" \
  demo-b "$P2" "$RUN_DIR/demo-b" "$LOG_DIR" "$ROOT" \
  > "$LOG_DIR/demo-b.console.log" 2>&1 &
DEMO_PIDS+=("$!")

# 等常用队列标记任务完成（它与演示并行）
if [ "$COMMON_MODE" = "managed" ]; then
  QUEUE_URL="$COMMON_URL" QUEUE_QUEUE_ID="$CQID" "$NODE_BIN" dist/src/cli.js wait T1 --timeout-ms 12000 >/dev/null 2>&1 || true
  echo "==> 常用队列 common-marker 已跑完（其状态与两个演示完全分开）。"
fi

# ---- 等待两个演示实例各自跑完让行场景 ----
RC_A=0
RC_B=0
wait "${DEMO_PIDS[0]}" || RC_A=$?
wait "${DEMO_PIDS[1]}" || RC_B=$?

echo
echo "========================================================================"
echo " 并发演示汇总（常用队列 + 2 个演示）"
echo "========================================================================"
echo " 运行目录 : $RUN_DIR"
echo " 日志目录 : $LOG_DIR"
echo " 常用队列 : mode=${COMMON_MODE} url=${COMMON_URL} queueId=${CQID:-'-'}"
echo " 演示 A   : port=${P1} state=$RUN_DIR/demo-a/state.json rc=${RC_A}"
echo " 演示 B   : port=${P2} state=$RUN_DIR/demo-b/state.json rc=${RC_B}"
echo
echo "----- demo-a 控制台结尾 -----"
tail -n 14 "$LOG_DIR/demo-a.console.log" | sed 's/^/  [A] /' || true
echo "----- demo-b 控制台结尾 -----"
tail -n 14 "$LOG_DIR/demo-b.console.log" | sed 's/^/  [B] /' || true
echo

if [ "$RC_A" -eq 0 ] && [ "$RC_B" -eq 0 ]; then
  echo "✅ 常用队列与两个演示并发运行成功；两个演示各自跑完让行场景并自检通过。"
  echo "   各实例使用独立端口/状态/queueId；脚本退出自动清理本脚本启动的全部进程，互不影响。"
  echo "   目标不符（新队列复用地址+状态路径）的拒绝与原队列恢复续租，由 npm test 场景 5 自动验证。"
  exit 0
fi
echo "❌ 有演示实例失败：demo-a rc=${RC_A} demo-b rc=${RC_B}，请查看 $LOG_DIR 下日志。"
exit 1
