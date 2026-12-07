#!/usr/bin/env bash
#
# 本地演示：启动 1 个队列服务 + 3 个独立工作进程，提交一组模拟编译任务，
# 直观展示“队首优先 + 最多两次让行 + 让行用尽后额度留给队首”。
#
# 用法：npm run demo        （或 bash scripts/demo.sh）
# 可选：QUEUE_PORT=4100 QUEUE_CAPACITY=4 bash scripts/demo.sh
#
# 脚本退出时会自动结束它启动的服务与工作进程；日志在 logs/ 下。
# 完整的手动多终端操作见 README.md。
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PORT="${QUEUE_PORT:-4100}"
CAPACITY="${QUEUE_CAPACITY:-4}"
URL="http://127.0.0.1:${PORT}"
export QUEUE_URL="$URL"
DATA="$ROOT/data/demo-state.json"
LOGDIR="$ROOT/logs"
mkdir -p "$(dirname "$DATA")" "$LOGDIR"
rm -f "$DATA" "$DATA".tmp.* 2>/dev/null || true

echo "==> 构建 TypeScript ..."
npm run build >/dev/null 2>&1

SERVER_PID=""
WORKER_PIDS=()

cleanup() {
  echo
  echo "==> 演示结束，清理工作进程与队列服务 ..."
  for pid in "${WORKER_PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    kill -TERM "$pid" 2>/dev/null || true
  done
  [ -n "$SERVER_PID" ] && kill -TERM "$SERVER_PID" 2>/dev/null || true
  node -e "setTimeout(()=>process.exit(0), 800)"
  for pid in "${WORKER_PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    kill -KILL "$pid" 2>/dev/null || true
  done
  [ -n "$SERVER_PID" ] && kill -KILL "$SERVER_PID" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

wait_health() {
  node -e '
    const url = process.argv[1] + "/health";
    const deadline = Date.now() + 8000;
    (async () => {
      while (Date.now() < deadline) {
        try { const r = await fetch(url); if (r.ok) process.exit(0); } catch {}
        await new Promise((r) => setTimeout(r, 100));
      }
      process.exit(1);
    })();
  ' "$URL"
}

wait_ms() { node -e "setTimeout(()=>process.exit(0), Number(process.argv[1]||0))" "$1"; }

submit() { # $1=quota $2=json-input -> 打印任务 id
  local quota="$1" input="$2" out
  out="$(node dist/src/cli.js submit --quota "$quota" --input "$input" --json)"
  printf '%s' "$out" | node -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>console.log(JSON.parse(s).id))'
}

show_status_head() { # $1=任务id 只打印状态/让行/租约前 8 行
  echo "--- status $1 ---"
  node dist/src/cli.js status "$1" | sed -n '1,8p'
}

echo "==> 启动队列服务 port=$PORT capacity=$CAPACITY data=$DATA"
node dist/src/server.js --port "$PORT" --data-file "$DATA" --capacity "$CAPACITY" \
  --lease-ttl-ms 8000 --heartbeat-ms 2000 --reaper-interval-ms 250 \
  > "$LOGDIR/demo-server.log" 2>&1 &
SERVER_PID=$!
if ! wait_health; then
  echo "队列服务启动失败，见 $LOGDIR/demo-server.log"
  tail -30 "$LOGDIR/demo-server.log" || true
  exit 1
fi
echo "    服务健康: $URL/health （日志 logs/demo-server.log）"

echo "==> 启动 3 个独立工作进程 demo-w1/demo-w2/demo-w3"
for i in 1 2 3; do
  node dist/src/worker.js --server "$URL" --id "demo-w$i" --poll-ms 150 \
    > "$LOGDIR/demo-worker-$i.log" 2>&1 &
  WORKER_PIDS+=("$!")
done
wait_ms 800
node dist/src/cli.js stats

echo
echo "==> 提交 A=T1：quota=2，编译 9s（先占住 2/4 额度）"
A="$(submit 2 '{"name":"A-long","durationMs":9000}')"
echo "    -> $A"
wait_ms 400

echo "==> 提交 H=T2（队首）：quota=3 > 剩余 2，放不下，且暂无后续任务 -> 让行次数 0"
H="$(submit 3 '{"name":"H-head","durationMs":1500}')"
echo "    -> $H"
wait_ms 400
show_status_head "$H"

echo "==> 提交 L=T3：quota=1 放得进剩余 2 -> 队首发出第 1 张让行许可，L 先跑"
L="$(submit 1 '{"name":"L-small","durationMs":2200}')"
echo "    -> $L"
wait_ms 500
show_status_head "$H"

echo "==> 提交 M=T4：quota=1 放得进剩余 1 -> 第 2 张让行许可（上限），M 先跑"
M="$(submit 1 '{"name":"M-small","durationMs":2200}')"
echo "    -> $M"
wait_ms 500
show_status_head "$H"
echo "--- stats（应见 heldQuota=4/4，累计让行许可=2）---"
node dist/src/cli.js stats | head -3

echo "==> 提交 N=T5：quota=2。此时 L/M 陆续完成，A 仍占 2；"
echo "    即便剩余额度恰好够 N，H 的两次让行已用完 -> N 不得插队"
N="$(submit 2 '{"name":"N-late","durationMs":800}')"
echo "    -> $N"
wait_ms 1600
show_status_head "$N"
show_status_head "$H"

echo
echo "==> 等待 A(9s) 完成释放额度：之后队首 H(quota3) 优先派发，"
echo "    H 跑完后 N(quota2) 才被派发（顺序：A -> L/M(让行) -> H -> N）"
node dist/src/cli.js wait "$A" --timeout-ms 15000 >/dev/null 2>&1 || true
node dist/src/cli.js wait "$H" --timeout-ms 8000 >/dev/null 2>&1 || true
node dist/src/cli.js wait "$N" --timeout-ms 8000 >/dev/null 2>&1 || true
# L/M 此时应早已完成，顺手等一下确保列表稳定
node dist/src/cli.js wait "$L" --timeout-ms 5000 >/dev/null 2>&1 || true
node dist/src/cli.js wait "$M" --timeout-ms 5000 >/dev/null 2>&1 || true

echo
echo "==> 最终队列列表："
node dist/src/cli.js list
echo
node dist/src/cli.js stats | head -3
echo
echo "==> 演示完成（脚本退出会自动停止本演示的服务与 worker；日志在 logs/）。"
echo "    想手动多终端体验：见 README.md「快速开始」。"
