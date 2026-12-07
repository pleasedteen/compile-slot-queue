# Quota-Yield-Queue —— 带额度让行、租约接手与双入口高可用的持久化任务队列

用 **TypeScript + Node.js（零运行时依赖）** 从零实现的持久化队列，面向“共享执行机上编译任务内存开销差别大”的场景：

- 总额度可配置，提交任务时必须带**任务输入**和**所需整数额度**；
- 多个**独立工作进程**从同一个队列 HTTP 服务拉活，提交方可查询排队状态、执行状态和最终结果；
- 调度严格保证：**有空闲 worker 且额度够 → 先派队首**；队首放不下时，才允许放得进剩余额度的后续任务先跑（让行）；
- 同一任务在队首等待期间**最多发出 2 次让行许可**，之后空出的额度一律留给队首；
- 队列状态持久化到**本地 JSON 文件（原子替换 + fsync）**，服务重启后排队顺序、已用让行次数、租约历史全部接着算；
- worker 可续租；租约超时后任务可由其他进程**接手重跑**；结果只接受**仍有效的当次租约令牌**（fencing）；
- 配额记账把“已超时但旧执行尚未确认结束”的额度仍计入占用，**确认旧执行真正结束后才回收额度**，任意时刻在跑任务额度之和不超过上限；
- 单独重启队列服务时，租约仍有效的执行不受影响，服务恢复后可继续提交结果；已确认完成的任务重启后仍可查、不会重复派发；
- **双入口高可用**：同一台执行机上可启动两个队列服务进程（两个 HTTP 入口）共用同一状态文件/同一条队列，跨进程文件锁串行化写入；强杀正在派活的入口后，worker 不重启、不手动改地址，自动切到存活入口并在 3 秒内继续派活；
- **领取幂等**：每次拉活带 `claimId`，领活成功但回包丢失时，凭同一 `claimId` 换入口重试拿回同一条仍有效的原租约，任务只开跑一次、让行最多记一次；
- 内置**本地模拟编译任务**（可模拟正常编译、失败、卡死且忽略 SIGTERM、按执行纪元切换行为）；
- 一条命令运行的集成测试约 **63 秒、94 项断言全部通过**，覆盖额度让行、超时接手、队列服务重启、租约 fencing 与双入口故障切换/幂等领取。

---

## 1. 目录结构

```
.
├── package.json            # 脚本与 devDependencies（仅 typescript + @types/node）
├── tsconfig.json
├── README.md
├── src/
│   ├── types.ts            # 领域模型：Task / Lease / Control / Claim 幂等记录 / 集群配置 / Stats
│   ├── config.ts           # 服务端/worker 配置（CLI 参数 + QUEUE_* 环境变量，worker 支持多入口）
│   ├── store.ts            # 本地文件持久化：跨进程文件锁 + 读后写 + 临时文件 fsync rename 原子落盘
│   ├── queue.ts            # 核心：调度/让行算法、claimId 幂等、租约、fencing、配额记账、reaper
│   ├── server.ts           # HTTP API 服务（可多入口共用状态文件）+ 超时扫描 + 优雅退出
│   ├── worker.ts           # 独立工作进程：多入口故障切换、拉活/幂等重试、续租、子进程监管、上报
│   ├── mock-compile.ts     # 本地模拟编译任务（worker 的子进程）
│   ├── cli.ts              # 提交/状态/结果/列表/统计/等待 命令行客户端
│   └── util.ts
├── test/
│   └── integration.ts      # 端到端集成测试（自己拉起服务与 worker，五场景，含双入口故障切换）
├── scripts/
│   └── demo.sh             # 一键演示让行流程（自动起服务+3 worker，自动清理）
└── examples/tasks/         # 示例任务输入
    ├── ok.json             # 普通模拟编译
    ├── heavy.json          # 大额度长编译
    └── stuck-takeover.json # 第一次卡死、第二次成功（超时接手演示）
```

运行后还会产生：

- `data/queue-state.json`：持久化状态（可用 `--data-file` 改路径；删除即清空队列）；
- `data/queue-state.json.lock`：双入口共用状态文件时的跨进程排他锁（正常退出自动释放）；
- `data/queue-state.json.tmp.<pid>`：原子落盘用的临时文件（写完即 rename，残留会在启动时清理）；
- `logs/`：`npm run demo` 的服务/worker 日志。

---

## 2. 环境与构建

需要 Node.js ≥ 20（开发验证环境为 Node v22.23）。

```bash
npm install        # 安装 TypeScript 工具链（无运行时依赖）
npm run build      # tsc 编译到 dist/
```

> 不依赖 SQLite 原生模块：持久化采用本地文件（题目允许 “SQLite 或本地文件”）。
> 单入口时只有一个服务进程读写状态文件；双入口时两个入口共用同一文件，
> 由跨进程排他文件锁把每次“读后改、改后原子落盘”串行化，不存在交错写或读到旧快照。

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

> **双入口高可用**：把两个队列入口都配给 worker，入口故障时它会在进程内自动切换、
> 不重启也不改地址（详见第 7 节）：
>
> ```bash
> node dist/src/worker.js --id worker-1 \
>   --servers http://127.0.0.1:4101,http://127.0.0.1:4102
> # 也可用环境变量 QUEUE_URLS=http://127.0.0.1:4101,http://127.0.0.1:4102
> ```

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

---

## 7. 双入口高可用（滚动重启不断派活）

同一台执行机上可以启动**两个队列服务进程**，监听不同端口、共用同一个数据文件。
它们是同一条队列的两个**对等 HTTP 入口**，任一入口挂掉都不影响另一个入口派活。

### 7.1 启动两个入口（同一数据文件、不同端口）

```bash
# 入口 A
node dist/src/server.js --port 4101 --data-file data/queue-state.json \
  --capacity 4 --lease-ttl-ms 8000 --heartbeat-ms 1000 --entry-id entry-A
# 入口 B（另一个终端；除 --port/--entry-id 外其余参数一致，data-file 必须相同）
node dist/src/server.js --port 4102 --data-file data/queue-state.json \
  --capacity 4 --lease-ttl-ms 8000 --heartbeat-ms 1000 --entry-id entry-B
```

首个入口首次创建状态文件时会把 `capacity / leaseTtlMs / heartbeatMs` 作为
**集群配置持久化**；之后任何入口（含后启动、重启后的入口）一律以文件中的值为准。
若某入口的启动参数与已持久化的集群配置不一致，会打印告警并沿用共享值，
保证两个入口始终共用同一总额度与租约参数，不会出现“各算各的额度”。

### 7.2 worker 一次配置两个入口，故障时自动切换

worker 用 `--servers`（或环境变量 `QUEUE_URLS`）接入**逗号分隔的多个入口**
（旧的 `--server` / `QUEUE_URL` 单入口写法仍完全兼容）：

```bash
node dist/src/worker.js --id worker-1 \
  --servers http://127.0.0.1:4101,http://127.0.0.1:4102
```

- 正常情况下所有请求**粘在同一个入口**；该入口连接失败/超时/5xx 时，
  worker 在进程内自动轮换到下一个存活入口，**不重启进程、不改地址配置**，
  日志会打印 `入口切换：... -> 改用存活入口 ...`；
- claim（领活）请求超时收紧到 2.5s，最坏情况下当前入口不可达也能在
  **3 秒内**经存活入口派出可跑任务；
- 已开跑且仍有效的执行与入口无关：worker 继续用**原租约**向存活入口续租、交结果，
  租约 id/token/epoch 都不变，只执行一次。

### 7.3 共享状态如何保证正确：跨进程文件锁 + 读后写

单入口时代只有一个进程访问状态文件；双入口下两个进程都会读写它，因此每次
“读状态 → 改状态 → 落盘”都在一把**跨进程排他文件锁**内完成（`src/store.ts`）：

1. `O_CREAT|O_EXCL` 原子创建 `<data-file>.lock` 即获得锁；释放时核对锁文件
   inode 与 owner 指纹后才删除，**只删自己创建的那把锁**，杜绝 pid 复用误抢；
2. 持锁后**从磁盘重新加载最新快照**（另一个入口可能刚写过），再做状态转移；
3. `tmp 文件 + fsync + rename` 原子替换状态文件，随后释放锁；
4. 只读查询同样持锁并重新加载，保证两个入口读到的都是最新队首顺序/让行/额度。

因此两个入口同时在线、或先后滚动重启，看到的都是**同一份最新状态**：
队首顺序、每个队首的两次让行计数、总额度、租约历史完全一致。

### 7.4 领取幂等：回包丢失也只开跑一次、让行最多一次

worker 为每一次“拉活意图”生成一个幂等键 `claimId`，并在首次请求到拿到明确
HTTP 响应期间始终复用它：

- 首次见到 `claimId`：正常调度，把 `claimId → (任务, 租约)` 与租约一起持久化；
- **领活成功但响应回包丢失**（典型：入口在落盘后、回包途中被强杀）：worker
  带着**同一 `claimId`** 向存活入口重试同一次领取，服务端识别到该 `claimId`
  已派发，且原租约仍为 `active`，就**原样返回同一条租约**（响应里 `replay=true`），
  不会新建租约、不会重复派发、不会重复记让行许可——任务只开跑一次；
- 若原租约已因长期无人续租而过期（幻影派发），重试会先把它结束、回收额度并
  让任务重新排队，再按新的拉活意图处理；
- 任务进入终态后对应的 `claimId` 记录随即清理，终态任务不会被任何重试重新派发。

### 7.5 与既有规则的关系

- “过期但未确认退出的执行仍占额度”在双入口下不变：占额关系持久化在共享文件里，
  入口重启后从文件恢复，`heldQuota` 依旧不超过总额度；
- 已确认完成的任务在任一入口都可查，两个入口先后滚动重启后结果与租约历史完整、
  租约数不变（不重派）；
- 锁文件 `<data-file>.lock` 与临时文件 `<data-file>.tmp.<pid>` 属正常运行产物，
  进程正常退出会释放锁；被 SIGKILL 残留的锁会在严格的属主活性校验后由下一入口接管。

---

## 8. HTTP API 一览

所有请求/响应均为 JSON（除 `204` 与健康检查）。

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查（含 `entryId`、`pid`，可区分两个入口） |
| `GET /api` | 服务信息与端点列表（含本入口 `entryId`） |
| `GET /api/stats` | 额度记账、计数、worker 槽位、任务摘要 |
| `POST /api/tasks` | 提交任务：`{ "input": {...}, "quota": <正整数> }`；quota > capacity 返回 400 |
| `GET /api/tasks` | 全部任务（按 seq） |
| `GET /api/tasks/:id` | 任务详情（租约历史不含 token） |
| `POST /api/claim` | worker 拉活：`{ "workerId": "...", "concurrency": 1, "claimId": "..." }`；无活返回 `204`；有活返回任务 + 租约（含 token、`heartbeatMs`）、是否让行，以及 `replay`（是否幂等重放）与回传的 `claimId`。同一 `claimId` 重试返回同一条原租约 |
| `POST /api/leases/:id/renew` | 续租：`{workerId, token}` |
| `POST /api/leases/:id/complete` | 提交结果：`{workerId, token, ok, result?, error?}` |
| `POST /api/leases/:id/ended` | 旧执行结束确认：`{workerId, token, reason?, signal?, exitCode?, note?}`（幂等） |
| `GET /api/workers/:workerId/controls` | worker 取走控制消息（如 `cancel-lease`），取走即删 |

错误响应统一为 `{ "error": { "code": "...", "message": "..." } }`，
常见 code：`BAD_QUOTA`、`QUOTA_EXCEEDS_CAPACITY`、`TASK_NOT_FOUND`、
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
结果: 94 通过 / 0 失败，总耗时 63s（要求 150 秒内）
全部场景断言通过 ✅
```

五个场景与覆盖点：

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
5. **双入口高可用 + 故障切换 + 幂等领取**（40 项）：两个服务进程共用同一状态文件/同一条队列；
   断言两入口 entryId/pid 不同但集群额度一致、跨入口提交查询互通；**SIGKILL 强杀正在派活的
   入口 A** 后 worker 不重启、不改地址自动切到存活入口 B，可跑任务在 **3 秒内**派出、已在跑的
   长任务用同一条原租约续租并成功（只执行一次）；同 `claimId` 换入口重试拿回同一条仍有效租约
   （`replay=true`、token 不变、只一条租约、让行不重复记、终态后不重放）；跨入口两次让行上限
   与队首顺序共享；过期未确认执行在入口重启后仍占额度，确认结束才回收；双入口先后重启后
   已确认结果可查、终态任务租约数不变（不重派）；全程 100ms 采样 `heldQuota <= capacity`。

测试内置 150s 全局看门狗与“整套 < 150s”元断言；单条等待均有超时，不会无限挂起。

---

## 9. 运维备注

- **重置队列**：停止全部入口后删除 `data/queue-state.json`（及 `*.tmp.*`、`*.lock`）再启动即可。
- **双入口部署**：两个入口必须指向**同一个 `--data-file`**，且由同一台机的本地文件系统承载；
  首个入口决定并持久化集群额度/TTL，后续入口沿用（参数不一致仅告警）。滚动重启时先重启一个、
  健康检查通过后再重启另一个，worker 侧无需任何操作即可自动切换。
- **服务重启**：直接重启进程即可，状态逐次落盘；进行中的租约靠绝对过期时间与 worker 续租衔接。
- **worker 重启**：worker 无状态，随时可停/可加；它名下未确认结束的租约到期后由服务端走超时流程。
- **日志**：服务端与 worker 的关键事件打到 stdout/stderr；`npm run demo` 的日志在 `logs/`。
- **时钟**：租约过期使用本机 `Date.now()` 绝对时间；请保证服务机与 worker 机时钟一致
  （本项目的 worker 与服务默认同机，双入口也设计为同机共享本地文件）。
- **扩展**：存储层目前是单文件 JSON 快照（状态规模为任务/租约记录，量级很小）；
  如需换 SQLite，只需保持 `QueueService` 的状态转移接口不变，替换 `src/store.ts` 即可。
