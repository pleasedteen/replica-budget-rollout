# 本机网关配置发布工具

在一台机器上发布网关/服务的配置版本：多个**副本**（replica）、若干**流量组**（group）、
按**批次**推进，支持**暂停 / 继续 / 回退**，控制进程被杀掉后可以**接手**未完成的发布。
所有状态落在本地 SQLite 文件里，没有外部依赖。

```
npm install          # 只装 typescript + @types/node（编译期）
npm test             # 一条命令：编译 + 端到端测试，~30s，上限 80s
```

---

## 1. 它到底怎么工作（先看这一段）

```
             ┌──────────────────────────── 控制面（每个命令一个短命进程）────────────────────────────┐
             │  node dist/cli.js start/pause/resume/rollback/takeover/status                     │
             │  读取/写入 .run/gateway/control.sqlite  ← 发布意图、批次进度、每副本回退基线       │
             └───────────────────────────────────────┬───────────────────────────────────────────┘
                                                     │ HTTP（只做原子操作：start / activate / discard / cold-swap）
             ┌───────────────────────────────────────▼───────────────────────────────────────────┐
 请求 ─────▶ │ 网关（数据面，常驻）  http://127.0.0.1:18080                                       │
             │  · 每个副本一个“当前接流量的成员进程”，启动时读配置（含版本）                       │
             │  · 决定请求落到哪个副本、哪个成员、哪个版本；并把答案写进响应                      │
             │  · 持有所有成员子进程；强制本机进程上限（starting/ready/draining 都算）             │
             │  · 控制进程死了照常接流量；自身持续审计“每组可用副本数 ≥ 下限”                      │
             └───────────────────────────────────────┬───────────────────────────────────────────┘
                                                     │ spawn（子进程）
                                     ┌───────────────▼───────────────┐
                                     │ 成员进程 = 假服务（upstream.ts）│
                                     │ 读一次配置；/ 返回 replica/version/pid
                                     │ /health；/shutdown 优雅退出      │
                                     └───────────────────────────────┘
```

### 名词

| 名词 | 含义 |
| --- | --- |
| **副本 replica** | 一个被路由的端点，启动时读一次配置；**永不热改**，换版本就换进程。一个副本可同时属于多个流量组（组成员关系在启动时固定）。 |
| **成员 member** | 副本下的一个服务进程。换版本时同一副本会短暂同时有“旧的（draining）+ 新的（starting/ready）”。 |
| **活跃成员 active** | 副本当前唯一接流量的成员。版本 = 活跃成员的版本。 |
| **批次 batch** | 按副本 id 排序后每 N 个一批。**上一批全部真正切到目标版本，下一批才开始。** |
| **进程上限** | 本机服务进程总数上限。**starting / ready / draining 都计入**；同名新旧进程可以并存，各占一个名额。 |
| **可服务副本数** | 某组中“活跃成员 ready 且属于该组”的不同副本数。同名新旧进程只算**一份**。 |
| **回退基线 baseline** | 发布开始时**每个副本各自的**活跃版本，回退时按副本逐一恢复。 |

### 为什么能“各副本回退到不同版本”

`control.sqlite` 的 `release_replicas` 表为每个副本单独存 `baseline_version`。
回退时对每个副本执行“把它移动回 `baseline_version`”，因此 r1→v1、r2→v2、r3→v3 各不相同也能精确还原。

### 一次“安全替换”的原子步骤

对某副本目标版本 V：

1. 若还有空闲进程名额：**先启动** V 的候选成员（此时旧成员继续接流量，组内可用副本数不变）→ 等候选 `ready`
   → 调网关 `activate` 做**原子切换**（路由瞬间指向新成员，旧成员开始 drain）。
2. 若**没有**空闲名额：只有当该副本退出后它所在的每个组仍 ≥ 下限时，才允许**冷替换**（先把它移出轮换并退出，
   再启动 V）。网关在移出前会**再校验一次**下限，不满足就直接拒绝，发布因此暂停（安全，不丢容量）。
3. 任何一步失败：旧成员**保持接流量**，副本不会掉容量；失败原因写入事件日志和该副本行。

“同名新旧进程并存”时：组内可用副本数只算 1 份（因为只有活跃成员在接流量），但进程名额算 2 份。

---

## 2. 快速开始

```bash
npm install
npm run build

# 终端 A：启动网关（前台常驻；Ctrl-C 结束它和它拉起的全部服务进程）
node dist/scripts/dev.js gateway          # 或 npm start -- gateway
```

网关起来后会打印操作提示。另开终端：

```bash
export GATEWAY_STATE_DIR=$PWD/.run/gateway     # 可选；默认就是 ./.run/gateway

node dist/cli.js status
node dist/cli.js request --group api --count 3 # 看每个请求由哪个副本/版本/进程处理
```

### 发起一次发布

```bash
node dist/cli.js start \
  --target v2 \
  --batch 2 \
  --min "api=2,web=2" \
  --max-processes 5
```

- `--target` 目标版本；`--batch` 每批副本数；
- `--min` 每个流量组**最低可服务副本数**（发布/回退全过程由网关每 10ms 审计，任何一次低于下限都会被记录）；
- `--max-processes` 本次发布允许的本机服务进程上限（不超过网关硬上限；必须 ≥ 当前存活进程数）。
  已获准但尚未创建的进程、以及尚未退出的旧进程都占名额；同一副本的新旧进程各占一个。

`start` 会一直驱动到发布**完成或暂停**，然后打印完整状态表。退出码：完成 0，暂停 3，错误 1。

### 暂停 / 继续 / 回退 / 接手

```bash
node dist/cli.js pause        # 已开始的替换会收尾，其余副本保持当前版本接流量
node dist/cli.js status       # 暂停后照常接流量；可反复查看
node dist/cli.js resume       # 继续同一轮（不是新发布）
node dist/cli.js resume --max-processes 6   # 若因进程上限卡住，可顺便抬高上限
node dist/cli.js resume --max-processes 4   # 也可降额（须 ≥ 当前存活/已获准进程数）

node dist/cli.js rollback     # 每个副本回到它自己在本轮开始前的版本
node dist/cli.js retry        # 有副本启动失败后，重置尝试次数继续同一轮

node dist/cli.js takeover     # 控制进程意外退出后，用共享状态 + 网关实况接手
node dist/cli.js takeover --force   # 旧控制进程可能还活着但已失联时强制抢占租约
```

**降额的语义：**

- `resume --max-processes N` 会**先**把降额意图（值 + 一次性 token）写入 `control.sqlite`，
  再请网关接受。网关接受后，发布记录才改为新上限，后续启动按新上限申请。
- 已获准但尚未创建的进程、以及尚未退出的旧进程都占名额；同名新旧进程各占一个。
  因此降额下限按“存活 + 已获准未创建”的进程数计算。
- 若名额不足（低于该计数）或超过硬上限，网关拒绝，`resume` 返回可读错误，
  **发布记录仍是原上限、仍保持暂停**。高于硬上限的请求在本地即被拒绝。
- 若控制进程在网关接受降额后、收到回复前退出：接手进程会用 token 在网关的“已接受上限变更”历史里
  **确认本次请求确已获准**（另一条请求即使设了相同的值，也因 token 不同而不算），
  然后按网关生效的新上限更新发布记录并继续同一轮；**未获准则保持暂停**，需操作者再次 `resume`。

**控制进程真的被杀掉时：**

```bash
node dist/cli.js start --target v3 --batch 1 --min "api=2,web=2" --max-processes 6 &
kill -9 %1                     # 控制进程没了
node dist/cli.js request --group web   # 网关仍在接请求，响应里照样有副本/版本
node dist/cli.js takeover      # 新控制进程接手并跑完
```

---

## 3. 查询与观察

| 命令 | 作用 |
| --- | --- |
| `status [--release N] [--json]` | 发布总览 + 每副本表（基线/当前/目标/尝试次数/失败原因）+ 各组实时可用数 vs 下限 + 网关审计（最大并发进程、下限违例次数）+ 进程数 |
| `status --watch` | 每 0.5s 刷新 |
| `releases` | 历史发布列表 |
| `plans` | 当前发布的批次划分及完成情况 |
| `ps [--json]` | 网关内所有成员进程：pid、成员、版本、状态、**是否计入上限**、来源（boot/control/auto） |
| `events [--release N] [--all] [--limit N]` | 控制面事件日志（来自 SQLite，跨控制进程重启保留） |
| `logs [--kind K]` / `events --gateway` | 网关侧事件环（成员启动/失败、缓冲、审计违例；跨控制重启保留） |
| `request --group G [--count N] [--json]` | 发真实流量，打印 `replica / version / member / pid / 耗时` |

**请求结果里能看出实际处理者**：`/request` 的响应包含

```json
{
  "ok": true,
  "group": "api",
  "servedBy": { "replicaId": "r1", "serviceName": "gateway-api-1",
                "memberId": "r1@v2#5", "version": "v2", "pid": 20841 },
  "upstream": { "memberId": "r1@v2#5", "version": "v2", "pid": 20841, ... }
}
```

网关会校验上游自报的版本与它路由时记录的版本一致（不一致就换下一个副本并记 `route_error`），
所以 `servedBy` 就是**真正处理了该请求的进程和版本**，不是配置里“应该”是谁。

**卡住的具体原因**在哪看：

```bash
node dist/cli.js status                 # 每副本的 lastError + 批次门禁/进程上限等 pause reason
node dist/cli.js events --release 1 --all
node dist/cli.js logs --kind member_start_failed
```

例如：`r3 (3) start failure: r3 cannot load the v2 config (schema mismatch)`，并且
`replica_version_failed` 事件里带有 `attempts / maxAttempts / baselineVersion / reason`。

---

## 4. 夹具（fixtures）

| 文件 | 用途 |
| --- | --- |
| `fixtures/gateway.json` | 4 副本 / 2 组（api、web）/ 进程硬上限 6。基础演示。 |
| `fixtures/gateway-faults.json` | 在基础之上注入故障：`r3@v2` 启动必失败（模拟配置不可用）；`r2@v2` 启动慢 900ms（模拟长启动）。 |
| `fixtures/gateway-wide.json` | 6 副本 / 硬上限 8 / 启动慢 250ms。演示更宽的批次与更明显的重叠。 |

```bash
node dist/scripts/dev.js gateway          # 基础
node dist/scripts/dev.js gateway-faults   # 故障注入
node dist/scripts/dev.js gateway-wide     # 宽配置
```

**故障夹具演示：**

```bash
node dist/cli.js start --target v2 --batch 2 --min "api=2,web=2" --max-processes 6 --max-attempts 2
# → 第一批会遇到 r2 慢启动；到 r3 时两次启动都失败，同批其它副本继续推进，
#   发布暂停，status / events 里能看到 r3 的确切原因，r3 仍以 v1 接流量。
node dist/cli.js status
node dist/cli.js rollback          # 从部分失败状态回退，每个副本回到各自基线
```

> 故障夹具里 r3@v2 的崩溃是“每次启动都失败”，所以对 v2 的 `retry` 会再次失败——
> 这正是“卡住原因可查、且不会拖累同批其它副本”。想让它最终成功，换一个目标版本即可。

---

## 5. 测试

```bash
npm test           # 依赖安装另计；本机 ~30s，预算 80s
```

测试会**为每个用例单独拉起一个真实网关**（随机端口、临时目录、真实子进程），逐条验证需求，并打印
PASS/FAIL 表与总耗时；超过 80s 会显式告警并非零退出。

覆盖点（22 个用例）：

- 路由：每组可用；响应里的副本/版本/pid 与上游自报一致；一个副本服务多个组；组只由所属副本服务。
- 发布：按批次；**上一批全部 switch 后才开始下一批**（用事件顺序断言）。
- 重叠：同名新旧进程只算一份服务、两份进程；上限 5、4 副本时最大并发进程 ≤ 5。
- 上限：超过上限的启动被拒（`process_limit`）；starting/ready/draining 都计入；释放名额后恢复。
  降额时**已获准但尚未创建**的进程、尚未退出的旧进程都占名额；降额被拒则保留原上限和暂停状态。
- 暂停/继续：暂停后**在途替换收尾、其余不动**，暂停期间流量正常；继续完成同一轮；暂停状态跨越接手仍保持。
- 失败：一个副本启动失败不阻塞同批其它副本，原因可查，旧版本继续接流量，组内下限不破；
  进程上限导致的卡住会给出可读原因，抬高上限后继续完成。
- 回退：各副本回到**各自**发布前版本（基线不同）；从部分失败状态回退也精确还原。
- 接手：控制进程被杀后网关照常接流量，新控制进程接手并完成；陈旧候选进程被丢弃不重复计；
  冷替换中控制进程死亡时网关在宽限窗口后自愈；网关自身重启后按上次生效版本重新接流量且无孤儿进程。
  **降额确认**：控制进程在降额获准后、收到回复前退出时，接手进程用 token 确认本次降额，
  并按网关生效的新上限更新发布记录、继续同一轮；若另一条请求设了相同值但 token 不同，则不算获准、保持暂停。
- CLI：`status` / `request --json` / `events` 输出可读且字段正确。

测试还通过网关自己的**实时审计**断言两条硬不变量：

1. 任何组在 release / takeover / rollback 全过程中，可用副本数从未低于下限（`violations == 0`）；
2. 任何时刻存活进程数从未超过本次发布的进程上限（`limitViolations == 0`）。

---

## 6. 设计取舍与边界

- **控制面是“拉”循环，不是常驻守护进程。** 每个 `start/pause/resume/rollback/takeover` 是一个短命进程，
  用 SQLite 里的续租租约保证同一时刻只有一个驱动者；`pause` 只写意图、不需要租约，所以能在驱动进行中即时生效。
  驱动者每步都重读状态，因此被杀后新进程只要 `takeover` 就能从任意中间点继续。
- **接管先对账。** 新控制进程会：丢弃“已启动但从未 activate”的候选成员、把“实际已切换但记录未落盘”的行补记为 switched、
  把已回到基线的回退行补记为 restored。**永远不碰活跃成员**，所以接手不会造成容量缺口。
- **进程槽位瞬时会计。** 启动前先预留名额（避免并发启动越界），候选进程从 spawn 起到退出前都计入上限。
- **冷替换是最后手段。** 它会让该副本短暂不可服务（组内依然 ≥ 下限），并把这一瞬间如实记进网关审计；
  只有在“没有任何空闲名额、且不冷替换就再也推不动”时才发生。
- **配置文件不热加载**：副本只有启动才读配置；换版本 = 换进程，这是本工具的核心约束。
- **进程上限的第一道闸在网关**（数据面），控制面只是请求方；即使控制面乱来，网关也不会超限。
  网关硬上限写在夹具里，发布只能选择 ≤ 硬上限的值。
- **网关重启后保持路由版本**：副本“最近一次 activate 的版本”持久化在 `--state-dir/desired-versions.json`。
  配置文件里的 `version` 只是该副本的**初始**版本；之后版本由发布过程拥有，网关重启会按持久化版本重新拉起所有副本
  （配置仍在启动时读取，符合“副本只在启动时读配置”）。控制面的 SQLite 记录继续用于历史查询与回退基线。

## 7. 目录

```
src/
  gateway.ts         数据面：副本/成员、路由、进程上限、审计、冷替换、自愈、HTTP API
  upstream.ts        假服务进程（读一次配置，报告版本）
  engine.ts          控制面：批次推进、安全替换、暂停/继续/回退、接对账
  store.ts           SQLite：发布、每副本进度与基线、事件、租约
  gateway-client.ts  网关 HTTP 客户端
  cli.ts             操作命令
  scripts/dev.ts     一键起网关夹具
  test/run.ts        端到端测试（自带夹具，每例独立网关）
fixtures/            网关夹具（基础 / 故障 / 宽）
```

## 8. 网关 HTTP API（便于二次集成）

| 方法 & 路径 | 说明 |
| --- | --- |
| `GET /snapshot` | 全量：副本、成员、活跃版本、各组可用数/版本、进程数、夹具剩余失败次数 |
| `GET /audit` | 网关审计：样本数、最大并发进程、下限违例、超限违例 |
| `POST /audit/expect {mins,reset}` | 设置“期望下限”（控制面每次发布设置一次） |
| `POST /limit {value, token?}` | 本次生效的进程上限（≤ 硬上限，≥ 存活 + 已获准未创建）。`token` 会随接受结果回显并存入已接受变更历史，供接手进程确认 |
| `GET /ps` | 进程清单与是否计入上限 |
| `GET /logs?kind=&since=&limit=` | 网关切件事件环 |
| `POST /replicas/:id/start {version}` | 启动候选成员 |
| `POST /replicas/:id/activate {memberId}` | 原子切换，旧成员 drain |
| `POST /replicas/:id/discard {memberId}` | 丢弃非活跃成员 |
| `POST /replicas/:id/cold-swap {mins}` | 在名额耗尽时安全地移出轮换（先校验下限） |
| `POST /replicas/:id/end-cold-swap` | 结束冷替换状态（随后 start+activate 拉回） |
| `POST /request {group}` / `GET /request?group=` | 真实转发，返回实际处理者 |
| `GET /route?group=` | 只做路由选择，不转发 |
