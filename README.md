# Quota-Yield-Queue —— 带额度让行与租约接手的持久化任务队列

用 **TypeScript + Node.js（零运行时依赖）** 从零实现的持久化队列，面向“共享执行机上编译任务内存开销差别大”的场景：

- 总额度可配置，提交任务时必须带**任务输入**和**所需整数额度**；
- 多个**独立工作进程**从同一个队列 HTTP 服务拉活，提交方可查询排队状态、执行状态和最终结果；
- 调度严格保证：**有空闲 worker 且额度够 → 先派队首**；队首放不下时，才允许放得进剩余额度的后续任务先跑（让行）；
- 同一任务在队首等待期间**最多发出 2 次让行许可**，之后空出的额度一律留给队首；
- 队列状态持久化到**本地 JSON 文件（原子替换 + fsync）**，服务重启后排队顺序、已用让行次数、租约历史全部接着算；
- worker 可续租；租约超时后任务可由其他进程**接手重跑**；结果只接受**仍有效的当次租约令牌**（fencing）；
- 配额记账把“已超时但旧执行尚未确认结束”的额度仍计入占用，**确认旧执行真正结束后才回收额度**，任意时刻在跑任务额度之和不超过上限；
- **worker 被强杀、领活响应丢失或结束确认送不到时，队列自动回收占用**：worker 领活时上报自己的 PID、拉起编译后立即经 `/started` 登记编译 PID；租约过期且宽限内无人确认结束时，服务端按 PID 实测——编译未启动的直接回收，编译已退出的确认后回收，编译仍在跑而 worker 已死的由服务端代为 SIGTERM→SIGKILL 终止孤儿编译后再回收；任务按**原队位和已用让行次数**重新排队，由仍在抢活的 worker 接手；
- **迟到的旧许可不得启动编译**：worker 启动编译前检查租约剩余有效期，不足安全余量的领活响应直接丢弃并主动释放；已被回收/接手的旧许可即使迟到，`/started`、`/renew`、`/complete` 一律 409 拒绝；
- 单独重启队列服务时，租约仍有效的执行不受影响，服务恢复后可继续提交结果；已确认完成的任务重启后仍可查、不会重复派发；
- 内置**本地模拟编译任务**（可模拟正常编译、失败、卡死且忽略 SIGTERM、按执行纪元切换行为）；
- 一条命令运行的集成测试约 **50 秒、98 项断言全部通过**，覆盖额度让行、超时接手、队列服务重启、租约 fencing、worker 强杀孤儿回收、领活响应丢失/迟到、结束确认丢失等场景，并从队列账本之外（编译事件日志 + /proc 探测）验证新旧编译的实际启停顺序。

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
│   ├── procops.ts          # 本机进程探测：/proc 存活+僵尸+PID 复用识别、安全发信号
│   ├── queue.ts            # 核心：调度/让行算法、租约、fencing、配额记账、reaper（含孤儿回收）
│   ├── server.ts           # HTTP API 服务 + 超时扫描定时器 + 优雅退出
│   ├── worker.ts           # 独立工作进程：拉活、迟到预检、/started 登记、续租、控制通道、子进程监管、结果上报
│   ├── mock-compile.ts     # 本地模拟编译任务（worker 的子进程）
│   ├── cli.ts              # 提交/状态/结果/列表/统计/等待 命令行客户端
│   └── util.ts
├── test/
│   └── integration.ts      # 端到端集成测试（自己拉起服务与 worker，六场景）
├── scripts/
│   └── demo.sh             # 一键演示让行流程（自动起服务+3 worker，自动清理）
└── examples/tasks/         # 示例任务输入
    ├── ok.json             # 普通模拟编译
    ├── heavy.json          # 大额度长编译
    └── stuck-takeover.json # 第一次卡死、第二次成功（超时接手演示）
```

运行后还会产生：

- `data/queue-state.json`：持久化状态（可用 `--data-file` 改路径；删除即清空队列）；
- `logs/`：`npm run demo` 的服务/worker 日志。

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
  --reaper-interval-ms 250 \
  --orphan-grace-ms 3000 \  # 租约过期后等 worker 自己确认结束的宽限；超时服务端介入回收
  --worker-stale-ms 15000   # worker 僵硬上限：过期超此时长即使 worker 活着也由服务端代为终止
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

### 一键演示让行

```bash
npm run demo
```

脚本会自动构建、在 4100 端口起服务和 3 个 worker，按
`A(q2,9s) → H(q3 队首) → L(q1) → M(q1) → N(q2)` 提交，
实时打印 H 的让行次数 `0→1→2`、`heldQuota=4/4`、N 虽放得进剩余额度却仍排队，
最后按 `A → L/M(让行) → H → N` 全部成功，并自动清理进程。约 20 秒。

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

worker 进程另有测试/观测钩子（命令行参数或环境变量）：

- `--claim-response-delay-ms <N>`（一次性）：把下一次领活响应延迟 N 毫秒再处理，
  模拟“领活响应迟到/丢失后补投”，用于验证迟到的许可不会启动编译；
- `--start-safety-ms <N>`（默认 500）：启动编译前的租约剩余有效期安全余量；
- 环境变量 `MOCK_EVENT_LOG=<path>`：worker 与 mock-compile 会把编译进程的
  start/exit 生命周期事件以 JSON 行追加到该文件（位于队列状态文件之外），
  集成测试用它独立验证新旧编译的实际启停顺序。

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
claim 派发 ──> active（worker 周期性 renew 延长 expiresAt；拉起编译后立即 /started 登记编译 PID）
                   │
                   ├─ worker 正常跑完 ──> complete(带 token) 被接受 ──> completed（任务 succeeded/failed，释放配额）
                   │
                   └─ expiresAt 到期（reaper 每 reaperIntervalMs 扫描）
                          ──> expired（仍占配额，draining）+ 向原 worker 下发 cancel-lease 控制
                                   │
                          路径 A（正常）：原 worker 收到控制 / 续租收到 409
                                   └─ 结束编译子进程：SIGTERM → killGrace 宽限 → SIGKILL
                                          等子进程 close（确认真正退出）
                                          ──> POST /leases/:id/ended（带当次 token）
                                                 ──> ended：释放配额，任务按原 seq 重新 queued
                                                        └─ 任意空闲 worker 可 claim ──> 新 epoch 租约
                                   │
                          路径 B（确认送不到）：worker 被强杀 / 领活响应丢失 / ended 送不到
                                   └─ 过期超过 orphanGraceMs 后服务端 reapOrphans 按 PID 实测：
                                          未登记编译 PID   -> 编译未启动，直接回收
                                          编译 PID 已退出   -> 确认退出，回收
                                          编译仍在跑且 worker 已死/僵硬
                                                           -> 服务端代为 SIGTERM → killGrace → SIGKILL，
                                                              确认退出后回收
                                          回收 = ended：任务按原 seq、原 yieldCount 重新 queued
```

### 只接受有效当次租约的结果

- claim 响应只把 `token` 发给领取者；所有查询接口返回的租约视图**剥离 token**；
- `renew / started / complete / ended` 都校验 `workerId` 与随机 `token`，不符返回 `403`；
- `complete` 还要求租约 `status=active` 且 `now <= expiresAt`，否则分别返回
  `409 LEASE_FENCED` / `409 LEASE_EXPIRED`；
- 旧纪元租约（已超时、已被回收或已被接手）提交的结果一律拒绝；服务端同时以租约 `epoch` 覆盖结果里的 attempt。

### 迟到的旧许可不得启动编译

- worker 启动编译前先做本地预检：租约剩余有效期不足 `--start-safety-ms`（默认 500ms）
  的领活响应一律丢弃（不拉起子进程），并用当次 token 主动 `/ended`，让服务端立刻回收；
- 拉起子进程后必须经 `/started` 成功登记编译 PID：登记被 409/403 拒绝（租约已失效/被回收），
  或到租约临近到期仍登记不上（如队列服务长时间不可达），worker 都会立刻杀掉该编译；
- 因此“未登记的编译活不过租约到期”，服务端回收未登记的过期租约是安全的；
- 已被回收/接手的旧许可即使迟到，服务端对 `/started`、`/renew`、`/complete` 一律 409。

### 孤儿回收（worker 强杀 / 响应丢失 / 确认丢失）

- worker 领活时上报 `workerPid`，拉起编译后上报 `compilePid`；服务端登记时记录
  `/proc/<pid>/stat` 的 starttime 作为身份指纹，防止 PID 复用误判；
- 租约过期后先等 `orphanGraceMs`（默认 3s，应大于 worker 的 killGrace）让 worker 走正常
  结束确认；宽限过后仍未确认，reaper 每轮扫描按上节路径 B 处置；
- worker 进程活着但迟迟不确认（僵硬）时，过期超过 `workerStaleMs`（默认 15s）后同样由
  服务端代为终止编译并回收——兜底防泄漏；
- 服务端只对“身份指纹匹配（或 /proc cmdline 确认是 mock-compile）”的 PID 发信号，
  僵尸进程按已退出处理；任意时刻在跑任务额度之和仍不超过 capacity；
- 已知取舍：worker 在“拉起子进程到 /started 登记”之间的毫秒级窗口内被 SIGKILL，
  服务端无法感知这个未登记的孤儿编译（其额度会随回收被重用）。同机部署、登记耗时
  为毫秒级，该窗口可忽略；编译侧如需绝对可靠应自行做幂等。

### 配额安全不变量

- 租约在 `active` 和 `expired` 阶段都计入 `heldQuota`；只有 `completed`（结果被接受）
  或 `ended`（旧执行确认结束——worker 上报或服务端实测回收）才释放；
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

---

## 7. HTTP API 一览

所有请求/响应均为 JSON（除 `204` 与健康检查）。

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查 |
| `GET /api` | 服务信息与端点列表 |
| `GET /api/stats` | 额度记账、计数、worker 槽位、任务摘要 |
| `POST /api/tasks` | 提交任务：`{ "input": {...}, "quota": <正整数> }`；quota > capacity 返回 400 |
| `GET /api/tasks` | 全部任务（按 seq） |
| `GET /api/tasks/:id` | 任务详情（租约历史不含 token） |
| `POST /api/claim` | worker 拉活：`{ "workerId": "...", "concurrency": 1, "workerPid": <pid> }`；无活返回 `204`；有活返回任务 + 租约（含 token、`heartbeatMs`）及是否发生让行 |
| `POST /api/leases/:id/renew` | 续租：`{workerId, token}` |
| `POST /api/leases/:id/started` | 编译启动登记：`{workerId, token, compilePid, workerPid?}`；租约失效返回 409 |
| `POST /api/leases/:id/complete` | 提交结果：`{workerId, token, ok, result?, error?}` |
| `POST /api/leases/:id/ended` | 旧执行结束确认：`{workerId, token, reason?, signal?, exitCode?, note?}`（幂等） |
| `GET /api/workers/:workerId/controls` | worker 取走控制消息（如 `cancel-lease`），取走即删 |

错误响应统一为 `{ "error": { "code": "...", "message": "..." } }`，
常见 code：`BAD_QUOTA`、`QUOTA_EXCEEDS_CAPACITY`、`TASK_NOT_FOUND`、`BAD_PID`、
`INVALID_LEASE_TOKEN`(403)、`WORKER_MISMATCH`(403)、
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

当前结果（本机连续多次运行）：

```
结果: 98 通过 / 0 失败，总耗时 49.7s（要求 80 秒内）
全部场景断言通过 ✅
```

六个场景与覆盖点：

1. **额度让行 + 重启持久化**（17 项）：C=4，`A(q2,9s)` 占额后提交队首 `H(q3)` 与
   `L/M(q1)`，断言 H 的让行次数依次为 0→1→2、峰值 `heldQuota=4`；**中途 SIGTERM 重启服务**
   （同一数据文件/端口），断言顺序 `A,H,L,M` 与 `yieldCount=2` 从文件恢复、重启后续租成功；
   再提交 `N(q2)`（恰好放得进剩余额度）断言其不得绕过已用完许可的 H；A 释放后 H 先于 N 派发，
   且 N 的租约创建晚于 H 租约结束；100ms 配额采样最大值 ≤ 4。
2. **超时接手**（13 项）：C=2、TTL=2.5s；任务 epoch1 为“卡死且忽略 SIGTERM”的编译并暂停续租；
   断言租约过期、`drainingQuota=2`（配额不提前复用）、worker 日志含 `SIGTERM ignored` 与
   `发 SIGKILL`、结束租约记录 `signal=SIGKILL`、任务重新入队；旧 worker 按钩子退出后启动
   **新进程 `s2-takeover`**，epoch2 正常成功且结果 attempt=2；全程配额 ≤ 2，从未双重占额。
3. **队列服务重启（有效租约）**（10 项）：6s 编译、TTL=8s，执行中重启服务并断言重启耗时
   远小于 TTL、同一 epoch1 租约续上、结果在恢复后被接受；任务完成后**再重启一次**，
   断言结果仍可查、租约仍只有 1 条（不重派），且重启后新任务正常完成。
4. **fencing + CLI**（14 项）：harness 亲自领活，错令牌 `403`、错 worker `403`、
   过期后正确令牌提交结果 `409 LEASE_EXPIRED`；结束确认后真实 worker 以 epoch2 完成；
   并用子进程方式跑 `cli submit/status/result/list/stats` 全链路断言。
5. **worker 被强杀（孤儿回收 + 账本之外验证启停顺序）**（22 项）：C=3；先构造队首 K 让行一次
   （`yieldCount=1`），K 的 epoch1 为卡死且忽略 SIGTERM 的编译；**SIGKILL 强杀 K 所在 worker**
   （只杀该进程，编译成为孤儿继续跑）。断言：租约过期后 `drainingQuota=2` 不提前复用、
   旧编译存活期间不发新租约；服务端宽限后**代为 SIGTERM（被忽略）→ SIGKILL** 终止孤儿编译，
   确认退出后才回收（`endReason=reaper:orphan-terminated`、`endSignal=SIGKILL`）；
   K 按原队位、原让行次数由**仍在抢活的另一个 worker** 以 epoch2 接手成功，排在后面的 G3
   在 K 之后才被派发。全程用**账本之外**的两路观测验证“旧编译先停、新编译后启”：
   编译事件日志（`MOCK_EVENT_LOG`，mock/worker 进程自写）+ 测试进程对编译 PID 的
   /proc 存活观测，断言 `start(epoch1) < 旧编译死亡时刻 < start(epoch2)`。
6. **自动回收边界（响应丢失 / 迟到许可 / 确认丢失）**（22 项）：
   - **领活响应丢失**：harness 扮演幽灵 worker 领活后不作任何动作，租约过期+宽限后被
     服务端按“编译未启动”自动回收（`reaper:no-compile-registered`），任务以原 seq 重新排队；
     真实 worker 以 epoch2 接手期间，用回收后的旧许可试探 `/started`、`/complete`、`/renew`
     均 409；事件日志证明幽灵 epoch1 从未启动编译；
   - **迟到的领活响应**：worker 以一次性钩子延迟 2.6s 处理领活响应（TTL=2s），预检丢弃、
     不启动编译、主动 `/ended`（`claim-response-too-late`）立即释放占用，epoch2 正常完成；
     事件日志证明迟到的 epoch1 没有启动编译；
   - **结束确认送不到**：先停队列服务、再停 worker（编译被杀、/ended 永远送不到），
     重启服务后按“编译已退出”回收（`reaper:compile-exited`），新 worker 以 epoch2 完成；
     事件日志证明旧编译退出事件早于新编译启动。

测试内置 75s 全局看门狗与“整套 < 80s”元断言；单条等待均有超时，不会无限挂起。

---

## 9. 运维备注

- **重置队列**：停止服务后删除 `data/queue-state.json`（及 `*.tmp.*`）再启动即可。
- **服务重启**：直接重启进程即可，状态逐次落盘；进行中的租约靠绝对过期时间与 worker 续租衔接。
- **worker 重启/强杀**：worker 无状态，随时可停/可加。它名下未确认结束的租约到期后由服务端走
  超时流程；worker 进程死亡（含 SIGKILL）时，服务端在 `orphanGraceMs` 宽限后按 PID 实测，
  代为终止仍在跑的孤儿编译并回收占用，任务自动重新排队，无需人工干预。
- **日志**：服务端与 worker 的关键事件打到 stdout/stderr；`npm run demo` 的日志在 `logs/`。
- **时钟**：租约过期使用本机 `Date.now()` 绝对时间；请保证服务机与 worker 机时钟一致
  （本项目的 worker 与服务默认同机）。
- **扩展**：存储层目前是单文件 JSON 快照（状态规模为任务/租约记录，量级很小）；
  如需换 SQLite，只需保持 `QueueService` 的状态转移接口不变，替换 `src/store.ts` 即可。
