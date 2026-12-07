#!/usr/bin/env bash
#
# 单个隔离演示实例：一个队列服务 + 3 个 worker，跑完完整的
# “队首优先 + 最多两次让行 + 让行用尽后额度留给队首”场景，并做终态自检。
#
# 与旧版 demo.sh 的关键区别：
#  - 端口由总控脚本分配为空闲端口（绝不硬占默认 4100，避免与常用队列抢端口/投错队列）；
#  - 状态文件、日志、target.json 全部在本实例独立目录，两个实例互不共享；
#  - 启动后从 /health 读取本队列稳定 queueId，并通过 QUEUE_QUEUE_ID / --queue-id
#    绑定给所有 CLI 与 worker；若地址/状态路径被“新队列”复用且身份不同，
#    CLI/worker 会报“目标不符”并拒绝操作（该替换/恢复链路由 npm test 场景 5 验证）；
#  - 退出时只清理本实例启动的进程（server + 3 worker 及其编译子进程组）。
#
# 通常由 scripts/demo.sh 以 setsid 独立进程组并发拉起；也可单独运行：
#   bash scripts/demo-instance.sh <name> <port> <state-dir> <log-dir> [root]
set -uo pipefail

NAME="${1:?usage: demo-instance.sh NAME PORT STATE_DIR LOG_DIR [ROOT]}"
PORT="${2:?missing PORT}"
STATE_DIR="${3:?missing STATE_DIR}"
LOG_DIR="${4:?missing LOG_DIR}"
ROOT="${5:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
cd "$ROOT"

NODE_BIN="$(command -v node)"
URL="http://127.0.0.1:${PORT}"
DATA="$STATE_DIR/state.json"
mkdir -p "$STATE_DIR" "$LOG_DIR"
rm -f "$DATA" "$DATA".tmp.* 2>/dev/null || true

SERVER_PID=""
WORKER_PIDS=()

log() { echo "[demo:${NAME}] $*"; }

wait_ms() { "$NODE_BIN" -e "setTimeout(()=>process.exit(0), Number(process.argv[1]||0))" "$1"; }

# 轮询 /health，成功时打印 queueId（最多 12s）
wait_queue_id() {
  "$NODE_BIN" -e '
    const url = process.argv[1] + "/health";
    const deadline = Date.now() + 12000;
    (async () => {
      while (Date.now() < deadline) {
        try {
          const r = await fetch(url);
          if (r.ok) {
            const j = await r.json().catch(() => null);
            if (j && j.ok && typeof j.queueId === "string" && j.queueId) {
              process.stdout.write(j.queueId);
              process.exit(0);
            }
          }
        } catch { /* 服务还没起来 */ }
        await new Promise((r) => setTimeout(r, 100));
      }
      process.exit(1);
    })();
  ' "$URL"
}

cleanup() {
  local rc=$?
  echo
  log "实例结束（rc=$rc），清理本实例 server 与 ${#WORKER_PIDS[@]} 个 worker ..."
  for pid in "${WORKER_PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    kill -TERM "$pid" 2>/dev/null || true
  done
  [ -n "$SERVER_PID" ] && kill -TERM "$SERVER_PID" 2>/dev/null || true
  wait_ms 700
  for pid in "${WORKER_PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    kill -KILL "$pid" 2>/dev/null || true
  done
  [ -n "$SERVER_PID" ] && kill -KILL "$SERVER_PID" 2>/dev/null || true
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

submit() { # $1=quota $2=json-input -> 打印任务 id
  local quota="$1" input="$2" out
  out="$(QUEUE_URL="$URL" QUEUE_QUEUE_ID="$QID" "$NODE_BIN" dist/src/cli.js submit \
    --quota "$quota" --input "$input" --json)"
  printf '%s' "$out" | "$NODE_BIN" -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>console.log(JSON.parse(s).id))'
}

show_status_head() { # $1=任务id
  echo "--- status $1 ---"
  QUEUE_URL="$URL" QUEUE_QUEUE_ID="$QID" "$NODE_BIN" dist/src/cli.js status "$1" | sed -n '1,8p'
}

echo "========================================================================"
log "启动演示实例 name=${NAME} port=${PORT}"
log "地址=${URL} 状态文件=${DATA} 日志=${LOG_DIR}/${NAME}-*.log"
echo "========================================================================"

"$NODE_BIN" dist/src/server.js --port "$PORT" --data-file "$DATA" --capacity 4 \
  --lease-ttl-ms 8000 --heartbeat-ms 2000 --reaper-interval-ms 250 \
  > "$LOG_DIR/${NAME}-server.log" 2>&1 &
SERVER_PID=$!

QID="$(wait_queue_id)" || {
  log "队列服务启动或身份获取失败，见 $LOG_DIR/${NAME}-server.log"
  tail -30 "$LOG_DIR/${NAME}-server.log" 2>/dev/null || true
  exit 1
}
export QUEUE_URL="$URL"
export QUEUE_QUEUE_ID="$QID"
cat > "$STATE_DIR/target.json" <<EOF
{
  "name": "${NAME}",
  "url": "${URL}",
  "queueId": "${QID}",
  "targetId": "${QID}",
  "dataFile": "${DATA}",
  "createdAt": $(date +%s)000
}
EOF
log "队列就绪：queueId=${QID}（CLI/worker 均绑定该身份，替换队列会被识别为目标不符）"

log "启动 3 个独立工作进程 ${NAME}-w1/w2/w3（带 --queue-id 绑定）"
for i in 1 2 3; do
  "$NODE_BIN" dist/src/worker.js --server "$URL" --id "${NAME}-w$i" --queue-id "$QID" --poll-ms 150 \
    > "$LOG_DIR/${NAME}-worker-$i.log" 2>&1 &
  WORKER_PIDS+=("$!")
done
wait_ms 800
QUEUE_URL="$URL" QUEUE_QUEUE_ID="$QID" "$NODE_BIN" dist/src/cli.js stats

echo
log "提交 A=T1：quota=2，编译 9s（先占住 2/4 额度）"
A="$(submit 2 '{"name":"'"${NAME}"'-A-long","durationMs":9000}')"
log "    -> $A"
wait_ms 400

log "提交 H=T2（队首）：quota=3 > 剩余 2，暂无后续 -> 让行次数 0"
H="$(submit 3 '{"name":"'"${NAME}"'-H-head","durationMs":1500}')"
log "    -> $H"
wait_ms 400
show_status_head "$H"

log "提交 L=T3：quota=1 放得进剩余 2 -> 第 1 张让行许可，L 先跑"
L="$(submit 1 '{"name":"'"${NAME}"'-L-small","durationMs":2200}')"
log "    -> $L"
wait_ms 500
show_status_head "$H"

log "提交 M=T4：quota=1 放得进剩余 1 -> 第 2 张让行许可（上限），M 先跑"
M="$(submit 1 '{"name":"'"${NAME}"'-M-small","durationMs":2200}')"
log "    -> $M"
wait_ms 500
show_status_head "$H"
echo "--- stats（应见 heldQuota=4/4，累计让行许可=2）---"
QUEUE_URL="$URL" QUEUE_QUEUE_ID="$QID" "$NODE_BIN" dist/src/cli.js stats | head -3

log "提交 N=T5：quota=2。H 两次让行已用尽 -> N 不得插队"
N="$(submit 2 '{"name":"'"${NAME}"'-N-late","durationMs":800}')"
log "    -> $N"
wait_ms 1600
show_status_head "$N"
show_status_head "$H"

echo
log "等待全部任务终态（顺序：A -> L/M(让行) -> H -> N）"
QUEUE_URL="$URL" QUEUE_QUEUE_ID="$QID" "$NODE_BIN" dist/src/cli.js wait "$A" --timeout-ms 16000 >/dev/null 2>&1 || true
QUEUE_URL="$URL" QUEUE_QUEUE_ID="$QID" "$NODE_BIN" dist/src/cli.js wait "$H" --timeout-ms 9000 >/dev/null 2>&1 || true
QUEUE_URL="$URL" QUEUE_QUEUE_ID="$QID" "$NODE_BIN" dist/src/cli.js wait "$N" --timeout-ms 9000 >/dev/null 2>&1 || true
QUEUE_URL="$URL" QUEUE_QUEUE_ID="$QID" "$NODE_BIN" dist/src/cli.js wait "$L" --timeout-ms 6000 >/dev/null 2>&1 || true
QUEUE_URL="$URL" QUEUE_QUEUE_ID="$QID" "$NODE_BIN" dist/src/cli.js wait "$M" --timeout-ms 6000 >/dev/null 2>&1 || true

echo
log "最终队列列表："
QUEUE_URL="$URL" QUEUE_QUEUE_ID="$QID" "$NODE_BIN" dist/src/cli.js list
echo
QUEUE_URL="$URL" QUEUE_QUEUE_ID="$QID" "$NODE_BIN" dist/src/cli.js stats | head -3

# 权威自检：5 个任务全部 succeeded，H 的 yieldCount=2，且都只有 epoch1 一条租约
"$NODE_BIN" - "$URL" "$QID" "$A" "$H" "$L" "$M" "$N" <<'NODE_CHECK'
const [url, qid, A, H, L, M, N] = process.argv.slice(2);
(async () => {
  const r = await fetch(`${url}/api/tasks`, { headers: { 'X-Queue-Id': qid } });
  if (!r.ok) { console.error(`[check] 拉取任务列表失败 status=${r.status}`); process.exit(1); }
  const tasks = (await r.json()).tasks;
  const byId = Object.fromEntries(tasks.map((t) => [t.id, t]));
  const need = { A, H, L, M, N };
  let ok = true;
  for (const [k, id] of Object.entries(need)) {
    const t = byId[id];
    const good = t && t.status === 'succeeded';
    console.log(`[check] ${k}=${id} status=${t?.status ?? 'MISSING'} ${good ? 'OK' : 'FAIL'}`);
    if (!good) ok = false;
  }
  const h = byId[H];
  const yieldOk = h && h.yieldCount === 2 && h.leases.length === 1 && h.result?.attempt === 1;
  console.log(`[check] H=${H} yieldCount=${h?.yieldCount} leases=${h?.leases.length} attempt=${h?.result?.attempt} ${yieldOk ? 'OK' : 'FAIL'}`);
  if (!yieldOk) ok = false;
  const order = tasks.map((t) => t.id).join(',');
  if (order !== `${A},${H},${L},${M},${N}`) {
    console.error(`[check] 提交顺序异常: ${order}`);
    ok = false;
  }
  if (ok) {
    console.log(`DEMO_INSTANCE_OK ${process.env.DEMO_NAME ?? ''} queueId=${qid}`);
    process.exit(0);
  }
  process.exit(1);
})();
NODE_CHECK
CHECK_RC=$?
if [ "$CHECK_RC" -ne 0 ]; then
  log "场景自检失败（rc=$CHECK_RC），日志见 $LOG_DIR/${NAME}-*.log"
  exit "$CHECK_RC"
fi
log "让行场景跑完且自检通过 ✅（本实例状态: $DATA）"
