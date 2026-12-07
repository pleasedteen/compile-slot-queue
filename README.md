# Quota-Yield-Queue —— 带额度让行与租约接手的持久化任务队列

用 **TypeScript + Node.js（零运行时依赖）** 从零实现的持久化队列，面向“共享执行机上编译任务内存开销差别大”的场景：

- 总额度可配置，提交任务时必须带**任务输入**和**所需整数额度**；
- 多个**独立工作进程**从同一个队列 HTTP 服务拉活，提交方可查询排队状态、执行状态和最终结果；
- 调度严格保证：**有空闲 worker 且额度够 → 先派队首**；队首放不下时，才允许放得进剩余额度的后续任务先跑（让行）；
- 同一任务在队首等待期间**最多发出 2 次让行许可**，之后空出的额度一律留给队首；
- 队列状态持久化到**本地 JSON 文件（原子替换 + fsync）**，服务重启后排队顺序、已用让行次数、租约历史全部接着算；
- worker 可续租；租约超时后任务可由其他进程**接手重跑**；结果只接受**仍有效的当次租约令牌**（fencing）；
- 配额记账把“已超时但旧执行尚未确认结束”的额度仍计入占用，**确认旧执行真正结束后才回收额度**，任意时刻在跑任务额度之和不超过上限；
- 单独重启队列服务时，租约仍有效的执行不受影响，服务恢复后可继续提交结果；已确认完成的任务重启后仍可查、不会重复派发；
- **队列目标身份（queueId）防护**：每个队列在状态文件首次创建时生成稳定 `queueId` 并随快照持久化，服务通过 `/health`、`/api`、`/api/stats` 与每个响应的 `X-Queue-Id` 头广播身份；CLI/worker 可用 `--queue-id`/`QUEUE_QUEUE_ID`/`--target-file` 绑定目标。运行中若**新队列复用了原地址和状态文件路径**（全新谱系），绑定旧身份的 CLI 会报“目标不符”并拒绝提交，已启动的 worker 会报“目标不符”并拒绝领取任务、取走控制消息（也不把目标不符误判成租约失效而杀掉在跑编译）；**原队列（同一 queueId、同一状态文件）恢复后，仍有效的编译沿用原执行、原 epoch 租约继续续租并提交结果**；
- `npm run demo` 改为**常用队列（默认 4100）与两个演示实例并发**：两个演示各自申请空闲端口、各自独立状态/日志/target.json 与 queueId，并发跑完让行场景，启动与清理按进程组/目录互不影响；若 4100 上已有外部常用队列则只检测、不接管、不清理；
- 内置**本地模拟编译任务**（可模拟正常编译、失败、卡死且忽略 SIGTERM、按执行纪元切换行为）；
- 一条命令运行的集成测试约 **54 秒、109 项断言全部通过**（`npm test` 墙钟约 56s，要求 80 秒内），覆盖额度让行、超时接手、队列服务重启与租约 fencing，以及**并发启动 / 目标替换拒绝 / 原队列恢复续租**。

---

## 1. 目录结构

```
.
├── package.json            # 脚本与 devDependencies（仅 typescript + @types/node）
├── tsconfig.json
├── README.md
├── src/
│   ├── types.ts            # 领域模型：Task / Lease / Control / Stats 与常量 MAX_YIELDS_PER_HEAD=2
│   ├── config.ts           # 服务端/worker 配置（CLI 参数 + QUEUE_* 环境变量）
│   ├── store.ts            # 本地文件持久化（临时文件 + fsync + rename 原子落盘）
│   ├── queue.ts            # 核心：调度/让行算法、租约、fencing、配额记账、reaper
│   ├── server.ts           # HTTP API 服务 + 超时扫描定时器 + 优雅退出 + 目标身份校验
│   ├── worker.ts           # 独立工作进程：拉活、续租、控制通道、子进程监管、结果上报、目标不符防护
│   ├── mock-compile.ts     # 本地模拟编译任务（worker 的子进程）
│   ├── target.ts           # 队列目标身份：queueId 绑定/target.json、X-Queue-Id 校验、TARGET_MISMATCH
│   ├── cli.ts              # 提交/状态/结果/列表/统计/等待 命令行客户端（支持 --queue-id/--target-file）
│   └── util.ts
├── test/
│   └── integration.ts      # 端到端集成测试（自己拉起服务与 worker，五场景）
├── scripts/
│   ├── demo.sh             # 一键并发演示总控：常用队列(4100) + 两个隔离演示并发、统一清理
│   └── demo-instance.sh    # 单个演示实例：独立端口/状态/身份跑完整让行场景并自检
└── examples/tasks/         # 示例任务输入
    ├── ok.json             # 普通模拟编译
    ├── heavy.json          # 大额度长编译
    └── stuck-takeover.json # 第一次卡死、第二次成功（超时接手演示）
```

运行后还会产生：

- `data/queue-state.json`：默认持久化状态（可用 `--data-file` 改路径；删除即清空队列）；
- `data/demo-runs/<时间戳-pid>/`：`npm run demo` 每次运行的独立目录，含
  `common/queue-state.json`（脚本自有的常用队列）与 `demo-a|demo-b/state.json`、`target.json`（两个演示各自的状态与身份绑定）；
- `logs/`：`npm run demo` 的总控/实例控制台与各服务、worker 日志（`logs/demo-<run-id>/`）。

---

## 2. 环境与构建

需要 Node.js ≥ 20（开发验证环境为 Node v22.23）。

```bash
npm install        # 安装 TypeScript 工具链（无运行时依赖）
npm run build      # tsc 编译到 dist/
```

> 不依赖 SQLite 原生模块：持久化采用本地文件（题目允许 “SQLite 或本地文件”）。
> 只有队列服务进程读写状态文件，每次状态变更同步原子落盘，无多写者竞争。

---

## 3. 快速开始（三个终端）

默认地址 `http://127.0.0.1:4100`，状态文件 `data/queue-state.json`，总额度 `4`，租约 TTL `10s`。

### 终端 A：启动队列服务

```bash
npm run server
# 等价于：node dist/src/server.js
#
# 自定义（参数或环境变量二选一）：
node dist/src/server.js \
  --host 127.0.0.1 --port 4100 \
  --data-file data/queue-state.json \
  --capacity 4 \          # 总额度（整数）
  --lease-ttl-ms 10000 \  # 租约有效期
  --heartbeat-ms 3000 \   # 建议 worker 续租间隔（必须 < TTL，默认 TTL/3）
  --reaper-interval-ms 250
# 也可用 QUEUE_PORT / QUEUE_CAPACITY / QUEUE_DATA_FILE / QUEUE_LEASE_TTL_MS 等环境变量
```

启动后 `curl http://127.0.0.1:4100/health` 返回 `{"ok":true,...}`。

### 终端 B、C：启动多个独立工作进程

每个 worker 是一个独立 OS 进程，用不同 `--id`，从同一个队列抢活：

```bash
# 终端 B
npm run worker -- --id worker-1
# 或：node dist/src/worker.js --server http://127.0.0.1:4100 --id worker-1
```

```bash
# 终端 C
node dist/src/worker.js --server http://127.0.0.1:4100 --id worker-2
# 终端 D（可选）
node dist/src/worker.js --server http://127.0.0.1:4100 --id worker-3 --poll-ms 100
```

worker 每个任务会拉起一个 `node dist/src/mock-compile.js` 子进程执行模拟编译，
并按 `heartbeatMs` 续租；日志会打印领取、续租失败、杀进程、结果接受等关键事件。
`Ctrl-C` 停止 worker 时会一并结束它的编译子进程。

> 想让局域网内其他机器上的 worker 接入：服务端加 `--host 0.0.0.0`，
> worker 用 `--server http://<本机IP>:4100`。本项目按共享执行机本机使用设计。

### 提交任务（带输入和整数额度）

```bash
# 用 CLI（额度必须显式给正整数，且不能超过 --capacity）
node dist/src/cli.js submit --quota 2 \
  --input '{"name":"web-build","durationMs":1500,"memoryMb":512}'

# 或用示例文件
node dist/src/cli.js submit --quota 2 --input-file examples/tasks/ok.json

# 也可以用 curl 直接调 HTTP
curl -s -X POST http://127.0.0.1:4100/api/tasks \
  -H 'Content-Type: application/json' \
  -d '{"quota":2,"input":{"name":"web-build","durationMs":1500}}'
```

返回 `201` 与任务对象，任务 id 形如 `T1`、`T2`（序号即排队顺序）。

### 查询排队 / 执行 / 结果

```bash
node dist/src/cli.js list                 # 全队列表格：ID/SEQ/额度/状态/让行/纪元/worker
node dist/src/cli.js status T1             # 单个任务完整状态（含租约历史、让行次数）
node dist/src/cli.js result T1             # 只看最终结果 JSON（失败时打印 error，退出码 2）
node dist/src/cli.js stats                # 额度占用、各状态计数、在线 worker 槽位
node dist/src/cli.js wait T1 --timeout-ms 60000   # 阻塞到终态
```

`status` 输出示例（让行与租约历史是排查调度/接手的关键）：

```
任务 T2  (seq=2)
  状态:     已成功
  额度:     3
  让行次数: 2 / 2
  输入:     {"name":"H-head",...}
  执行纪元: #1 租约=completed worker=demo-w2
  租约到期: ... 续租次数=5
  结果:     { "attempt": 1, "output": "compiled H-head: 144 modules ...", ... }
```

也可直接 `curl http://127.0.0.1:4100/api/tasks/T1`（查询视图不含租约 token）。

### 一键并发演示：常用队列 + 两个演示（`npm run demo`）

```bash
npm run demo
```

旧版脚本把演示队列硬绑在默认端口 4100：当你的**常用队列已经占着 4100** 时，
演示服务会 `EADDRINUSE` 启动失败，而健康探测却探到了常用队列，导致 CLI/worker
把演示任务投进常用队列（“投错队列”），清理也会漏掉真正在跑的任务。

新版脚本彻底隔离，并把“并发”本身作为演示内容：

1. **常用队列**：先探测 `http://127.0.0.1:4100/health`——
   - 若已有健康队列（你的常用队列，返回 `queueId`）：只记录其身份，
     **不启动、不提交、不清理**它；
   - 若 4100 空闲：在 4100 启动脚本自有的常用队列（状态写入本次运行的
     `data/demo-runs/<run>/common/queue-state.json`，不碰默认的 `data/queue-state.json`），
     带 1 个绑定同一 `queueId` 的 worker 跑 `common-marker`；
2. **两个演示并发**：`demo-a` / `demo-b` 各向操作系统申请一个空闲端口，
   各自拥有独立 `state.json`、`target.json`、日志目录与 3 个 worker，
   并发按 `A(q2,9s) → H(q3 队首) → L(q1) → M(q1) → N(q2)` 提交，
   实时打印 H 的让行次数 `0→1→2`、`heldQuota=4/4`、N 不得插队，
   最后按 `A → L/M(让行) → H → N` 全部成功；实例脚本末尾用 HTTP 自检
   5 个任务终态、H 的 `yieldCount=2` 与 epoch=1，输出 `DEMO_INSTANCE_OK`；
3. **身份绑定**：每个实例从 `/health` 取本队列 `queueId`，写入
   `target.json`，并通过 `QUEUE_QUEUE_ID`（CLI）与 `--queue-id`（worker）
   绑定；所有请求带 `X-Queue-Id`，响应头也回带身份；
4. **互不影响的启动与清理**：两个实例以 `setsid` 独立进程组运行，
   各自的 `demo-instance.sh` 陷阱只清理本实例 server/worker；总控退出时
   再按 PID/进程组兜底清理常用队列与两个实例。脚本约 **17 秒**完成
   （两个演示并发，墙钟取最慢的一个），结束后 4100 与所有演示端口均释放、
   无残留 node 进程。

> 替换/恢复（新队列复用同一地址与状态路径 → 目标不符拒绝 → 原队列恢复沿用
> 原租约）是破坏性编排，不放在人工演示里，而由 `npm test` 场景 5 全自动验证。
> 想单独跑某个实例：`bash scripts/demo-instance.sh demo-x <port> <state-dir> <log-dir>`。

---

## 4. 模拟编译任务输入格式

`input` 是任意 JSON 对象，模拟编译脚本认识以下字段（其余字段原样保留并随结果回传）：

| 字段 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `name` | string | `mock-compile` | 编译名，出现在日志与结果里 |
| `durationMs` | number | `800` | 正常/失败模式的模拟编译耗时 |
| `memoryMb` | number | 无 | 仅作业务标注；**真正参与调度的是提交时的 `quota` 整数** |
| `mode` | `ok` \| `fail` \| `hang` | `ok` | 成功 / 编译失败（退出码 1）/ 卡住直到被杀 |
| `ignoreTerm` | boolean | `false` | `hang` 时是否忽略 SIGTERM（用来逼出 SIGKILL） |
| `message` | string | 自动 | `fail` 时的错误信息 |
| `attempts` | object | 无 | 按执行纪元覆盖行为，key 为 `"1"`/`"2"`…，用于确定性构造“第一次卡死、接手后成功” |
| `stallHeartbeatMs` | number | 无 | **测试钩子（worker 侧）**：领取后暂停续租这么多毫秒，模拟 worker 无法续租 |
| `workerExitAfterEnded` | boolean | 无 | **测试/运维钩子（worker 侧）**：旧 worker 确认结束旧执行后自行退出，便于由全新进程接手 |

示例 `examples/tasks/stuck-takeover.json`：

```json
{
  "name": "stuck-compile-demo",
  "attempts": {
    "1": { "mode": "hang", "durationMs": 30000, "ignoreTerm": true },
    "2": { "mode": "ok", "durationMs": 800 }
  },
  "stallHeartbeatMs": 9000,
  "workerExitAfterEnded": true
}
```

手动体验超时接手（需要两个 worker，或按集成测试的方式先起一个、确认结束后再启动第二个）：

```bash
# 终端 A：服务（短 TTL 便于观察）
node dist/src/server.js --port 4100 --capacity 2 \
  --lease-ttl-ms 2500 --heartbeat-ms 800 --reaper-interval-ms 150

# 终端 B：旧 worker
node dist/src/worker.js --id old-worker --poll-ms 100 --kill-grace-ms 500

# 终端 C：提交卡死任务（quota=2 占满总额度）
node dist/src/cli.js submit --quota 2 --input-file examples/tasks/stuck-takeover.json

# 观察：node dist/src/cli.js status T1 / stats；
# 约 3 秒后服务端判定租约超时 -> 通知 old-worker -> SIGTERM 被忽略 -> SIGKILL
# -> 结束确认 -> 配额回收、任务重新排队。
# 此时再启动新 worker：
node dist/src/worker.js --id takeover-worker --poll-ms 100
# 任务以 epoch=2 正常编译成功，status T1 可看到两条租约历史。
```

---

## 5. 调度与“让行”规则（精确语义）

队列按任务的单调序号 `seq`（提交顺序）排序。每次 worker 调用 `POST /api/claim`
（拉取式；worker 有空闲并发槽才会来领）时，服务端在一个同步临界区内完成选择并落盘：

1. 计算 `heldQuota = Σ 持有中租约(active 或 expired) 所属任务的 quota`，
   `available = capacity - heldQuota`。
2. 取排队队列队首 `H`（seq 最小的 `queued` 任务）：
   - **若 `H.quota <= available`：直接派 H**（队首绝对优先）。
   - 若 `H.quota > available`：
     - 当 `H.yieldCount < 2`：在 H 之后按 seq 找**第一个** `quota <= available` 的任务 `L`；
       找到则把 `H.yieldCount += 1`（发出一张让行许可，**持久化**）并派发 `L`；
       若没有任何后续任务放得进，则不发许可、本次 claim 返回空。
     - 当 `H.yieldCount >= 2`：**不再绕队首**，即使后面有任务放得进也返回空，
       等额度释放后第一时间派 H。
3. 每次派发创建一条新租约（`epoch = 该任务历史租约数 + 1`，随机 `token`，绝对过期时间
   `expiresAt = now + leaseTtlMs`），任务转 `running`，额度进入 `active` 记账。

要点：

- **让行许可按“实际发生的一次绕过派发”计数**，而不是按时间或轮询次数；
- `yieldCount` 存在任务记录里，服务重启后继续累计（集成测试场景 1 在两次让行后重启，断言恢复为 2）；
- 一个任务被超时接手、重新入队时**保留原 seq 与 yieldCount**，回到它原来的队首位置；
- worker 并发槽位也按其名下 `active/expired` 租约数计数，默认每个 worker 同时只跑 1 个任务
  （`--concurrency` 可调）。

---

## 6. 租约、fencing、超时接手与配额回收

### 租约生命周期

```
claim 派发 ──> active（worker 周期性 renew 延长 expiresAt）
                   │
                   ├─ worker 正常跑完 ──> complete(带 token) 被接受 ──> completed（任务 succeeded/failed，释放配额）
                   │
                   └─ expiresAt 到期（reaper 每 reaperIntervalMs 扫描）
                          ──> expired（仍占配额，draining）+ 向原 worker 下发 cancel-lease 控制
                                   │
                          原 worker 收到控制 / 续租收到 409
                                   └─ 结束编译子进程：SIGTERM → killGrace 宽限 → SIGKILL
                                          等子进程 close（确认真正退出）
                                          ──> POST /leases/:id/ended（带当次 token）
                                                 ──> ended：释放配额，任务按原 seq 重新 queued
                                                        └─ 任意空闲 worker 可 claim ──> 新 epoch 租约
```

### 只接受有效当次租约的结果

- claim 响应只把 `token` 发给领取者；所有查询接口返回的租约视图**剥离 token**；
- `renew / complete / ended` 都校验 `workerId` 与随机 `token`，不符返回 `403`；
- `complete` 还要求租约 `status=active` 且 `now <= expiresAt`，否则分别返回
  `409 LEASE_FENCED` / `409 LEASE_EXPIRED`；
- 旧纪元租约（已超时或已被接手）提交的结果一律拒绝；服务端同时以租约 `epoch` 覆盖结果里的 attempt。

### 配额安全不变量

- 租约在 `active` 和 `expired` 阶段都计入 `heldQuota`；只有 `completed`（结果被接受）
  或 `ended`（旧执行确认结束）才释放；
- 同一任务按构造最多只有一个持有配额的租约：新租约只在 `ended` 把任务重新置为 `queued`
  之后才会创建；
- 因此“旧卡死执行还没确认结束、新执行已经启动”的双重占额不可能发生；
- `/api/stats` 暴露 `capacity / heldQuota / activeQuota / drainingQuota`，
  集成测试以 100ms 采样全程断言 `heldQuota <= capacity`。

### 队列服务重启语义

- 每个状态转移都在同步临界区内改内存状态并**同步原子落盘**后才响应，所以 SIGTERM/SIGKILL
  式重启不丢已确认的状态；
- 重启后 reaper 立即扫描一次：停机期间到期的租约转 `expired` 并补发取消；
- **服务短暂重启期间，worker 与编译子进程继续运行**：续租/上报遇到网络错误只重试、不杀任务；
  只要租约绝对过期时间未到（TTL 通常远大于重启耗时），服务恢复后续租成功，
  同一条 epoch 租约的结果可正常提交（集成测试场景 3 用 6s 编译 + 8s TTL 验证）；
- 已 `succeeded/failed` 的任务不会再进入调度集合；重启后结果与租约历史完整可查、不会重派
  （场景 3 在任务完成后再重启一次并等待 1.5s 验证）。

### 队列目标身份（queueId）与“目标不符”防护

仅靠 `http://127.0.0.1:4100` 这样的地址无法区分“同一个队列重启”与
“一个新队列复用了相同地址（端口）和相同状态文件路径”——后者正是
`npm run demo` 曾把任务投错队列的根因（旧演示服务端口被常用队列占用、
健康探测探到别人的服务）。为此引入**队列谱系身份**：

- 状态文件首次创建时生成 `queueId = q_<uuid>` 与 `queueCreatedAt`，
  写入 `PersistentState` 并随每次原子落盘持久化；**同一份状态文件的服务
  重启（SIGTERM/崩溃/换进程）queueId 不变**；状态文件被删除并重新初始化
  （或被另一个全新队列接管同一路径）时得到新 id；
- 服务在 `GET /health`、`GET /api`、`GET /api/stats` 的 JSON 中返回
  `queueId`（并附同义字段 `targetId`），并在**所有响应**（含 `204` 与错误响应）上回
  `X-Queue-Id` 与 `X-Target-Id` 两个身份头；
- 客户端把编排时从健康检查学到的 id 作为**绑定目标**（`queueId`/`targetId` 两种命名互通）：
  - CLI：全局参数 `--queue-id <id>`（同义 `--target-id`）、环境变量 `QUEUE_QUEUE_ID`
    （同义 `QUEUE_TARGET_ID`），或 `--target-file target.json`（环境变量 `QUEUE_TARGET_FILE`）；
    `target.json` 由 demo 编排器写出，含 `{url, queueId, targetId, dataFile, name}`；
  - worker：`--queue-id <id>` / `--target-id <id>` / `QUEUE_QUEUE_ID` / `QUEUE_TARGET_ID` /
    `--target-file`；
  - 绑定后每个 `/api/*` 请求带 `X-Queue-Id` 与 `X-Target-Id`；
- 服务端在路由/读 body/调度之前比对请求身份头与自身 `queueId`，不符直接返回
  `409 TARGET_MISMATCH`（错误体带 `expectedQueueId/queueId/dataFile`），
  **提交任务、claim、renew/complete/ended、取控制消息一律不执行**；
  客户端还会用响应头做二次比对（兼容不强制校验的旧服务），命中后抛出
  `TargetMismatchError`，CLI 打印以“目标不符”开头的中文错误并以退出码 1
  结束，worker 打印 `⚠ 目标不符（…）` 并进入不符状态：
  - 主轮询只允许探测 `/health`，**不再 claim、不再 poll controls**；
  - 在跑编译子进程**继续运行、不被杀死**，其续租定时器仍按原租约尝试；
  - 终态结果上报对 `TARGET_MISMATCH`/身份不符按可恢复错误重试；
  - 当 `/health` 或任一响应重新回带绑定的 `queueId`（原队列恢复）时，
    worker 打印 `✅ 目标恢复匹配` 并自动解除：同一条 epoch 租约继续续租、
    同一执行的结果被接受——不会触发超时接手或重跑。
- 未配置绑定 id 时（如 README 前面的手动三终端用法、旧测试）完全保持
  旧行为（兼容模式）；`npm run demo` 与集成测试场景 5 始终显式绑定。

---

## 7. HTTP API 一览

所有请求/响应均为 JSON（除 `204` 与健康检查）。

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查；返回 `{ok, queueId, dataFile, pid, ...}`，所有响应另带 `X-Queue-Id` 头 |
| `GET /api` | 服务信息与端点列表（含 `queueId`/`target`） |
| `GET /api/stats` | 额度记账、计数、worker 槽位、任务摘要（含 `queueId`） |
| `POST /api/tasks` | 提交任务：`{ "input": {...}, "quota": <正整数> }`；quota > capacity 返回 400；带 `X-Queue-Id` 且身份不符返回 409 |
| `GET /api/tasks` | 全部任务（按 seq） |
| `GET /api/tasks/:id` | 任务详情（租约历史不含 token） |
| `POST /api/claim` | worker 拉活：`{ "workerId": "...", "concurrency": 1 }`（可带 `X-Queue-Id` 绑定头）；无活返回 `204`；有活返回任务 + 租约（含 token、`heartbeatMs`）及是否发生让行；身份不符 409 且不注册 worker、不派发 |
| `POST /api/leases/:id/renew` | 续租：`{workerId, token}` |
| `POST /api/leases/:id/complete` | 提交结果：`{workerId, token, ok, result?, error?}` |
| `POST /api/leases/:id/ended` | 旧执行结束确认：`{workerId, token, reason?, signal?, exitCode?, note?}`（幂等） |
| `GET /api/workers/:workerId/controls` | worker 取走控制消息（如 `cancel-lease`），取走即删；身份不符时在处理器之前 409，消息不会被取走 |

绑定身份的客户端在 `/api/*` 请求上带 `X-Queue-Id: <queueId>`；服务端发现与自身
`queueId` 不一致时，在任何业务处理之前返回 `409 TARGET_MISMATCH`。

错误响应统一为 `{ "error": { "code": "...", "message": "..." } }`，
常见 code：`BAD_QUOTA`、`QUOTA_EXCEEDS_CAPACITY`、`TASK_NOT_FOUND`、
`INVALID_LEASE_TOKEN`(403)、`WORKER_MISMATCH`(403)、
`TARGET_MISMATCH`(409，队列目标身份不符)、
`LEASE_EXPIRED` / `LEASE_NOT_ACTIVE` / `LEASE_FENCED`(409)。

---

## 8. 集成测试（一条命令）

```bash
npm test
```

该命令先 `tsc` 构建，再运行 `dist/test/integration.js`。测试会在系统临时目录创建独立数据文件、
选取空闲端口，**真实拉起队列服务与多个 worker 子进程**（独立进程组，结束自动整组清理），
用 HTTP 驱动并断言，输出带 `[PASS]/[FAIL]` 的中文可读结果，结尾给出通过数与耗时；
失败时保留现场数据目录并打印相关进程日志，进程以非零码退出。

当前结果（本机连续多次运行，Node v22，8 核容器）：

```
结果: 109 通过 / 0 失败，总耗时 54.0s（要求 80 秒内）
全部场景断言通过 ✅
# npm test 墙钟约 56s（含 tsc 构建）；场景 5 单独运行约 25s、55 项断言
```

五个场景与覆盖点（前四场景为原有能力，断言数按实际运行 17/14/10/13）：

1. **额度让行 + 重启持久化**（17 项）：C=4，`A(q2,9s)` 占额后提交队首 `H(q3)` 与
   `L/M(q1)`，断言 H 的让行次数依次为 0→1→2、峰值 `heldQuota=4`；**中途 SIGTERM 重启服务**
   （同一数据文件/端口），断言顺序 `A,H,L,M` 与 `yieldCount=2` 从文件恢复、重启后续租成功；
   再提交 `N(q2)`（恰好放得进剩余额度）断言其不得绕过已用完许可的 H；A 释放后 H 先于 N 派发，
   且 N 的租约创建晚于 H 租约结束；100ms 配额采样最大值 ≤ 4。
2. **超时接手**（14 项）：C=2、TTL=2.5s；任务 epoch1 为“卡死且忽略 SIGTERM”的编译并暂停续租；
   断言租约过期、`drainingQuota=2`（配额不提前复用）、worker 日志含 `SIGTERM ignored` 与
   `发 SIGKILL`、结束租约记录 `signal=SIGKILL`、任务重新入队；旧 worker 按钩子退出后启动
   **新进程 `s2-takeover`**，epoch2 正常成功且结果 attempt=2；全程配额 ≤ 2，从未双重占额。
3. **队列服务重启（有效租约）**（10 项）：6s 编译、TTL=8s，执行中重启服务并断言重启耗时
   远小于 TTL、同一 epoch1 租约续上、结果在恢复后被接受；任务完成后**再重启一次**，
   断言结果仍可查、租约仍只有 1 条（不重派），且重启后新任务正常完成。
4. **fencing + CLI**（13 项）：harness 亲自领活，错令牌 `403`、错 worker `403`、
   过期后正确令牌提交结果 `409 LEASE_EXPIRED`；结束确认后真实 worker 以 epoch2 完成；
   并用子进程方式跑 `cli submit/status/result/list/stats` 全链路断言。
5. **并发启动 + 目标替换拒绝 + 原队列恢复**（55 项，本次新增）：在同一临时根目录下
   **并发拉起三个队列**——常用队列绑定真实默认端口 `4100`（临时状态
   `s5-concurrent/common/queue-state.json`，带 1 个 worker 跑 `common-marker`）、
   演示 D1/D2 各取空闲端口与独立 `state.json`，各带 3 个 `--queue-id` 绑定的 worker；
   两个演示**并发各跑一遍压缩让行场景**（断言让行 0→1→2、4/4 占额、N 不插队、5 任务全成功、
   H 单纪元），并从磁盘文件与 API 双重断言三份状态/身份/任务名完全隔离、两个演示任务 id
   都从 T1 开始、清理 D1 后常用队列与 D2 仍可提交完成新任务（启动/清理互不影响）。
   随后对 D1 做**替换演练**：提交 15s 恢复长编译 R（绑定 q1 的 CLI 正向提交，T6），
   确认 epoch1 原租约续租 ≥2 次并记录租约 id/renewCount/所属 worker；停 Q1、把原状态文件
   改名备份，在**同一端口、同一状态文件路径**启动全新队列 Q2（新 `queueId=q2`）；
   断言：绑定 q1 的 CLI `submit`/`stats` 均以非零码报“目标不符 / TARGET_MISMATCH”，
   且被拒提交未在 Q2 落地；3 个已启动 D1 worker 日志全部出现“目标不符”且包含新旧 id；
   Q2 探针任务始终排队、Q2 worker 注册表无 `s5-d1-*`（拒绝 claim）；harness 以
   `s5-d1-w1` 身份在 Q2 制造一条 cancel-lease 控制后，首次拉控制的是测试 harness 且消息
   仍在（真实 worker 拒绝取走控制消息）。最后**还原原状态文件并重启原 Q1**：断言 queueId
   仍是 q1；R 以**同一条租约 id、epoch=1** 成功、结果 attempt=1、renewCount 超过替换前
   （原执行/原租约继续续租），所属 worker 日志有“目标恢复匹配”与“结果已接受”，且没有
   杀掉 R 子进程的记录。

测试内置 100s 全局看门狗与“整套 < 80s”元断言（实测约 54s）；单条等待均有超时，不会无限挂起；
失败时保留临时数据目录并打印相关进程日志。也可用 `ONLY_SCENARIO=5 node dist/test/integration.js`
单独运行场景 5（约 25s）。

---

## 9. 运维备注

- **重置队列**：停止服务后删除 `data/queue-state.json`（及 `*.tmp.*`）再启动即可；
  注意删除状态文件会使 `queueId` 重新生成，此前绑定旧 id 的 CLI/worker 会报“目标不符”，
  需用新 `/health` 的 `queueId` 重新绑定（这正是替换防护的预期行为）。
- **服务重启**：直接重启进程即可，状态逐次落盘且 `queueId` 不变；进行中的租约靠绝对过期时间与 worker 续租衔接，
  绑定同一 `queueId` 的 worker 会自动从短暂的目标不符/不可达状态恢复。
- **worker 重启**：worker 无状态，随时可停/可加；它名下未确认结束的租约到期后由服务端走超时流程。
  用 `--queue-id`/`--target-file` 绑定身份的 worker 在目标被替换期间不会误杀在跑编译，原队列恢复后续租同一租约。
- **演示产物**：`npm run demo` 的每次运行在 `data/demo-runs/<run>/`（三份独立状态 + 两个 `target.json`）
  与 `logs/demo-<run>/`（总控控制台、实例控制台、server/worker 日志）下留痕；这些目录已被 `.gitignore` 忽略，可随时删除。
- **日志**：服务端与 worker 的关键事件打到 stdout/stderr；`npm run demo` 的日志在 `logs/`。
- **时钟**：租约过期使用本机 `Date.now()` 绝对时间；请保证服务机与 worker 机时钟一致
  （本项目的 worker 与服务默认同机）。
- **扩展**：存储层目前是单文件 JSON 快照（状态规模为任务/租约记录，量级很小）；
  如需换 SQLite，只需保持 `QueueService` 的状态转移接口不变，替换 `src/store.ts` 即可。
