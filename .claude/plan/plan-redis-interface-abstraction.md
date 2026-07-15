# asynq Redis 接口抽象 + freetk 适配 — 详细方案（TDD）

> **操作类型**：需求规划  
> **日期**：2026-07-14  
> **范围**：fork 版 asynq（`/Library/workspace/asynq`）抽象 Redis；在 `mini_sub_servers` 用 freetk `FkRedis` 适配接入，支撑定时任务（Scheduler / PeriodicTaskManager）  
> **开发方式**：严格 TDD（Red → Green → Refactor）  
> **状态**：待用户确认后进入实施

---

## 0. 一句话目标

把 asynq 对 `github.com/redis/go-redis/v9` 的硬依赖收敛到 **asynq 自有 Redis 端口接口**；默认实现仍是 go-redis（行为 100% 兼容现有测试）；在业务侧用 **FkRedis 适配器** 接入 freetk 配置中心管理的 Redis，从而在 `mini_sub_servers` 中无感使用 asynq 做定时/周期任务。

---

## 1. 现状事实（调研结论）

### 1.1 asynq 侧

| 项 | 事实 |
|----|------|
| Module | `github.com/hibiken/asynq`，go-redis v9.14.1 |
| 核心存储 | `internal/rdb.RDB.client = redis.UniversalClient` |
| 领域抽象 | 已有 `base.Broker`（任务生命周期），但 **Inspector/Scheduler 直接依赖 `*rdb.RDB`** |
| Lua | `rdb.go` ~25 + `inspect.go` ~24 + `x/rate` 1 ≈ **50+ scripts**，热路径几乎全是 EVAL/EVALSHA |
| 直连命令 | HGet/Get/SIsMember/Exists/TTL/SAdd/Z*/LRange/Set/SetNX/Del/Pipeline/Subscribe/Publish/Ping/Info/Cluster* |
| PubSub 泄漏 | `Broker.CancelationPubSub() (*redis.PubSub, error)` 源码内有 TODO |
| 入口 | `NewX(RedisConnOpt)` + `NewXFromRedisClient(UniversalClient)` + `sharedConnection` |
| 测试 | **真实 Redis**（无 miniredis），CI Redis 7 |
| fork 状态 | 尚无 Redis 接口抽象改造痕迹 |

### 1.2 freetk / mini_sub_servers 侧

| 项 | 事实 |
|----|------|
| 客户端 | **redigo 体系**（内嵌 `fkcore/fkredis/redis` + `gomodule/redigo`），**不是 go-redis** |
| 业务 API | `FkRedis.Do(ctx, "CMD", args...) (interface{}, error)` 字符串命令 |
| 配置 | CGK `RegisterNameNode` → `Open/ReOpen` 注入节点（Address/DbName/MinConnNum…） |
| 参考文件 | `mini_sub_servers/io/redis/subuserredis/sub_user_redis.go` |
| 能力 | 底层 Conn 支持 Script/Pipeline(Send-Flush-Receive)/PubSub；**FkRedis 高层未封装** Pipeline/PubSub；`GetConn` 被注释掉 |
| 现有队列 | 自研 List LPUSH/BRPOP，**不是 asynq**，无定时任务框架 |
| 依赖 | mini_sub **未引入** asynq / go-redis |

### 1.3 不兼容本质

```
asynq  = go-redis UniversalClient + 50+ Lua + Pipeline + PubSub + (可选 Cluster)
freetk = CGK + redigo Do("CMD") + RoundRobinAsyncClient
```

不能把 `*FkRedis` 直接塞进 `NewClientFromRedisClient`。必须：

1. **asynq 定义端口接口**（与 go-redis 解耦）  
2. **go-redis 适配器**（默认，保证回归）  
3. **FkRedis 适配器**（业务接入）

---

## 2. 目标与非目标

### 2.1 目标（In Scope）

1. asynq 公共 API 与 `internal/rdb` **不再 import 强制依赖**业务方的 go-redis 类型（默认实现可仍依赖 go-redis）
2. 保留全部现有功能：Client / Server / Scheduler / PeriodicTaskManager / Inspector / x/rate（按优先级分阶段）
3. 新增注入路径：`NewClientFromRedis(rc RedisClient)` 等（命名可调整）
4. 提供 **FkRedis 适配器**（可放 asynq 扩展包或 mini_sub 内）
5. mini_sub 可跑通：**周期任务注册 → 到点入队 → Worker 消费**
6. 全流程 TDD；默认 go-redis 路径现有测试全绿
7. 文档：迁移指南、适配器契约、能力缺口说明

### 2.2 非目标（Out of Scope）

1. 替换 asynq 的任务状态机 / 重写 Lua 语义
2. 用 FkRedis 替换 mini_sub 现有 List 推送队列（dispatch/wechat/tiktok）
3. 让 FkRedis 支持 Redis Cluster 协议（asynq Cluster 运维 API 在 Fk 适配器上返回 `ErrNotSupported`）
4. 向上游 hibiken 立刻提 PR（先在 fork 验证；接口稳定后再考虑上游贡献）
5. 修改 freetk 框架源码（除非适配器证明必须暴露 `GetConn`，再单独立项）

---

## 3. 方案对比与推荐

### 方案 A — 命令层端口（推荐）

定义 asynq 自有 `redisx.Client`（名称待定，下文用 `aredis` 包）接口，覆盖 **asynq 实际用到的** 命令 + Script + Pipeline + PubSub。

```
Client/Server/... → rdb.RDB → aredis.Client ─┬─ go-redis adapter（默认）
                                              └─ FkRedis adapter（业务）
```

| 优点 | 缺点 |
|------|------|
| 保留全部 Lua/语义，改动集中在 rdb | 接口面仍不小（但可裁剪到真实用法） |
| FkRedis 用 `Do` 即可适配大部分命令 | Pipeline/PubSub 需专项设计 |
| 与现有 Broker 互补：Broker 是领域，aredis 是驱动 | 需自研 Script/结果类型，不直接复用 go-redis Cmd |

### 方案 B — 仅扩展 Broker / 领域端口

只在 `base.Broker` + 新建 `InspectorStore`/`SchedulerStore` 抽象，RDB 仍绑 go-redis。

| 优点 | 缺点 |
|------|------|
| 改动小 | **无法**用 FkRedis 跑 asynq，违背用户目标 |
| 适合换存储引擎 | 不适合换 Redis 客户端 |

### 方案 C — 从 CGK 配置另建 go-redis 连接（不改 asynq）

不 fork 抽象，业务侧用节点 Address 建 go-redis。

| 优点 | 缺点 |
|------|------|
| 零改 asynq | **不使用** freetk redis 连接池/热更新；与用户「适配 FkRedis」目标不符 |
| 最快上线 | 双连接池；密码/CGK 字段需自映射 |

### 方案 D — 完整实现 go-redis UniversalClient 接口包 FkRedis

| 优点 | 缺点 |
|------|------|
| asynq 零改 | UniversalClient 接口巨大，**不现实** |

### 推荐

**主路径：方案 A**。  
**务实降级（若工期紧）**：方案 C 先上定时任务 MVP，同时并行做 A。  
**本规划按方案 A 完整交付**；方案 C 仅作 Phase-0 可选旁路验证。

---

## 4. 架构设计

### 4.1 包结构（asynq fork）

```
github.com/hibiken/asynq/
├── aredis/                      # 新建：Redis 端口（零依赖 go-redis）
│   ├── client.go                # Client / Pipeliner / PubSub / Script 接口
│   ├── errors.go                # ErrNil, ErrNotSupported
│   ├── script.go                # Script 实现（EVAL/EVALSHA + Load）
│   ├── result.go                # 统一结果辅助（可选）
│   ├── goredis/
│   │   └── adapter.go           # go-redis UniversalClient → aredis.Client
│   └── goredis/adapter_test.go
├── internal/rdb/
│   ├── rdb.go                   # client 类型改为 aredis.Client
│   ├── inspect.go
│   └── ...
├── asynq.go                     # RedisConnOpt 默认仍建 go-redis，经 adapter 注入
├── client.go / server.go / scheduler.go / inspector.go / periodic_task_manager.go
├── subscriber.go                # 使用 aredis.PubSub
├── x/rate/semaphore.go
└── adapters/fkredis/            # 可选：放 fork 内示例适配器
    ├── adapter.go
    └── adapter_test.go
```

> **命名**：`aredis` 避免与 `redis`/`go-redis` 冲突；也可叫 `redisdriver`。实施时固定一种。

**mini_sub_servers：**

```
mini_sub_servers/
├── io/redis/asynqadapter/       # FkRedis → aredis.Client
│   ├── adapter.go
│   └── adapter_test.go
├── app/asynqjobs/               # 定时任务注册与 handler（示例）
│   ├── client.go
│   ├── server.go
│   ├── scheduler.go
│   └── handlers_*.go
└── go.mod                       # replace asynq → local fork 或私有 module
```

### 4.2 核心接口（最小完备集）

> 原则：**只收录 asynq 源码真实调用**；YAGNI，禁止抄全 go-redis Cmdable。

```go
package aredis

import (
    "context"
    "time"
)

// ErrNil 表示 key/成员不存在（对齐 redis.Nil / redigo.ErrNil）
var ErrNil = errors.New("aredis: nil")

// Client asynq 存储驱动端口。
// 实现方可基于 go-redis、redigo/FkRedis 等。
type Client interface {
    // 生命周期
    Ping(ctx context.Context) error
    Close() error

    // Key / String
    Get(ctx context.Context, key string) (string, error)
    Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error
    SetNX(ctx context.Context, key string, value interface{}, expiration time.Duration) (bool, error)
    Del(ctx context.Context, keys ...string) (int64, error)
    Exists(ctx context.Context, keys ...string) (int64, error)
    TTL(ctx context.Context, key string) (time.Duration, error)
    // Keys 仅测试/少数路径；实现可用 KEYS 或 SCAN
    Keys(ctx context.Context, pattern string) ([]string, error)

    // Hash
    HGet(ctx context.Context, key, field string) (string, error)
    HSet(ctx context.Context, key string, values ...interface{}) (int64, error)
    HGetAll(ctx context.Context, key string) (map[string]string, error)
    HVals(ctx context.Context, key string) ([]string, error)

    // List
    LRange(ctx context.Context, key string, start, stop int64) ([]string, error)

    // Set
    SAdd(ctx context.Context, key string, members ...interface{}) (int64, error)
    SRem(ctx context.Context, key string, members ...interface{}) (int64, error)
    SMembers(ctx context.Context, key string) ([]string, error)
    SIsMember(ctx context.Context, key string, member interface{}) (bool, error)

    // ZSet
    ZAdd(ctx context.Context, key string, members ...Z) (int64, error)
    ZAddXX(ctx context.Context, key string, members ...Z) (int64, error)
    ZRem(ctx context.Context, key string, members ...interface{}) (int64, error)
    ZScore(ctx context.Context, key, member string) (float64, error)
    ZCard(ctx context.Context, key string) (int64, error)
    ZRange(ctx context.Context, key string, start, stop int64) ([]string, error)
    ZRangeWithScores(ctx context.Context, key string, start, stop int64) ([]Z, error)
    ZRevRangeWithScores(ctx context.Context, key string, start, stop int64) ([]Z, error)

    // PubSub
    Publish(ctx context.Context, channel string, message interface{}) (int64, error)
    Subscribe(ctx context.Context, channels ...string) (PubSub, error)

    // Pipeline：返回可排队命令并一次 Exec（BatchEnqueue 依赖）
    Pipeline() Pipeliner

    // Script：EVAL / EVALSHA
    Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error)
    EvalSha(ctx context.Context, sha1 string, keys []string, args ...interface{}) (interface{}, error)
    ScriptLoad(ctx context.Context, script string) (string, error)

    // 运维（可选能力；不支持返回 ErrNotSupported）
    Info(ctx context.Context, section ...string) (string, error)
    ClusterInfo(ctx context.Context) (string, error)
    ClusterKeySlot(ctx context.Context, key string) (int64, error)
    ClusterSlots(ctx context.Context) ([]ClusterSlot, error)
}

type Z struct {
    Score  float64
    Member interface{}
}

type Pipeliner interface {
    // 与 Client 相同的排队方法（无立即网络 IO），外加：
    Exec(ctx context.Context) ([]Cmder, error)
    // 脚本排队
    Eval(ctx context.Context, script string, keys []string, args ...interface{})
    EvalSha(ctx context.Context, sha1 string, keys []string, args ...interface{})
    SAdd(ctx context.Context, key string, members ...interface{})
    // …按 BatchEnqueue 实际需要裁剪
}

type Cmder interface {
    Err() error
    Result() (interface{}, error)
}

type PubSub interface {
    Channel() <-chan *Message
    Close() error
}

type Message struct {
    Channel string
    Payload string
}

// Script 封装 EVALSHA + NOSCRIPT 回退（对齐 go-redis redis.Script）
type Script struct {
    src  string
    hash string
}

func NewScript(src string) *Script
func (s *Script) Hash() string
func (s *Script) Run(ctx context.Context, c Scripter, keys []string, args ...interface{}) (interface{}, error)
func (s *Script) Load(ctx context.Context, c Scripter) error

type Scripter interface {
    Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error)
    EvalSha(ctx context.Context, sha1 string, keys []string, args ...interface{}) (interface{}, error)
    ScriptLoad(ctx context.Context, script string) (string, error)
}
```

**说明：**

- `Script.Run` 对 **非 Pipeline** 实现 NOSCRIPT → EVAL 回退  
- 对 **Pipeline**：仅 EVALSHA，调用方先 `Load`（与当前 `BatchEnqueue` 一致）  
- `rdb` 内所有 `redis.NewScript` → `aredis.NewScript`  
- `redis.Nil` 判断 → `errors.Is(err, aredis.ErrNil)`

### 4.3 公共 API 变更（向后兼容策略）

| 现有 API | 变更策略 |
|----------|----------|
| `NewClient(RedisConnOpt)` | **保留**：内部 `MakeRedisClient` → go-redis → `goredis.Wrap` → RDB |
| `NewClientFromRedisClient(UniversalClient)` | **保留但标记 Deprecated**，内部 wrap；或改为 type alias 层 |
| **新增** `NewClientFromRedis(aredis.Client)` | 主推注入路径；`sharedConnection=true`，`Close` 不关底层 |
| Server/Scheduler/Inspector/PeriodicTaskManager | 同上模式 |
| `PeriodicTaskManagerOpts.RedisUniversalClient` | 新增 `Redis aredis.Client`；旧字段兼容一层 |
| `x/rate.NewSemaphore` | 改为 `aredis.Client` 或双构造 |

**兼容矩阵：**

```
旧代码 NewClient(RedisClientOpt{Addr:...})     → 继续工作
旧代码 NewClientFromRedisClient(goRedisClient) → 继续工作（wrap）
新代码 NewClientFromRedis(fkAdapter)           → Fk 路径
```

### 4.4 FkRedis 适配器设计

```go
// mini_sub_servers/io/redis/asynqadapter
type FkRedisClient struct {
    do     DoFunc           // func(ctx, cmd string, args ...interface{}) (interface{}, error)
    close  func() error     // 一般 no-op（连接由 freetk 生命周期管理）
    dial   DialFunc         // 可选：为 PubSub/Pipeline 拨号独立 Conn
    logger Logger
}

// 推荐构造：绑定已 Open 的 *fkredis.FkRedis
func NewFromFkRedis(r *fkredis.FkRedis, opts ...Option) (*FkRedisClient, error)
```

**命令映射示例：**

| aredis | FkRedis |
|--------|---------|
| `Get` | `Do("GET", key)` + `redis.String` |
| `Set` + exp | `Do("SET", key, val, "EX", sec)` 或 `SETEX` |
| `HSet` 多 field | `Do("HSET", key, fields...)` |
| `ZAdd` | `Do("ZADD", key, score, member, ...)` |
| `Eval` | `Do("EVAL", script, numKeys, keys..., args...)` |
| `EvalSha` | `Do("EVALSHA", sha, numKeys, keys..., args...)` |
| `ScriptLoad` | `Do("SCRIPT", "LOAD", script)` |
| `ErrNil` | `reply==nil` 或 `err == redis.ErrNil` |

**Pipeline 策略（三选一，推荐 P1）：**

| 策略 | 做法 | 评价 |
|------|------|------|
| **P1 独立 Conn Pipeline** | `dial` 借/建 redigo Conn，`Send`×N + `Flush` + `Receive`×N | 语义正确，BatchEnqueue 可用 |
| P2 串行 Do | 无真 pipeline | 性能差，可用但偏离 asynq 设计 |
| P3 扩展 FkRedis 暴露 GetConn | 改 freetk | 超出本仓，单独立项 |

**PubSub 策略：**

- 必须用 **独立连接**（redigo 文档：订阅连接不能与普通命令混用）  
- 适配器 `dial` 从 CGK 节点 `Address/DB` 再建一条 tcp 连接，包成 `PubSub`  
- 若无法 dial：`Subscribe` 返回明确错误；Server 取消任务功能降级（文档写明）

**Close 语义：**

- Fk 适配器 `Close()` = no-op（或只关适配器自建 PubSub/Pipeline 连接）  
- asynq `sharedConnection=true`，不调用业务 Redis 关闭

**不支持：**

- `ClusterInfo/ClusterKeySlot/ClusterSlots` → `ErrNotSupported`  
- Inspector 集群相关 API 在 Fk 部署下禁用

### 4.5 数据流（定时任务场景）

```
CGK 配置 ──Open──► FkRedis
                      │
                      ▼
              asynqadapter.NewFromFkRedis
                      │
                      ▼
         NewSchedulerFromRedis / NewPeriodicTaskManager
         NewServerFromRedis / NewClientFromRedis
                      │
         ┌────────────┼────────────┐
         ▼            ▼            ▼
   cron 触发     Enqueue      Worker Dequeue
   (robfig)     (Lua)         (Lua RPOPLPUSH)
         │            │            │
         └────────────┴────────────┘
                      │
                 Redis 实例
            (asynq:{q}:* keys)
```

**Key 隔离：** asynq 使用自有前缀 `asynq:`，与 `mini:sub:user:...` 等业务 key 并存同一 DB 时无冲突；建议仍用 **独立 DB** 或独立 Redis 实例（配置项写清）。

---

## 5. 分阶段实施（TDD）

> 每步强制：写失败测试 → 跑失败 → 最小实现 → 跑通过 → 小步提交（**仅当用户要求 commit 时再 commit**）。

### Phase 0 — 契约与脚手架（0.5d）

**交付：**

- [ ] 新建 `aredis` 包：接口文件 + `ErrNil` + `Script` 骨架  
- [ ] 表驱动契约测试 `aredis/contract_test.go`（对任意 `Client` 实现跑同一套）  
- [ ] Makefile/`go test` 目标：`test-aredis`  
- [ ] 文档：`docs/aredis.md` 接口说明与能力矩阵  

**契约测试最小用例（RED 先写）：**

```go
func TestContract_PingGetSetDel(t *testing.T) {
    c := newTestClient(t) // go-redis 真 Redis 或后续 Fk mock
    ctx := context.Background()
    require.NoError(t, c.Ping(ctx))
    require.NoError(t, c.Set(ctx, "k", "v", time.Minute))
    v, err := c.Get(ctx, "k")
    require.NoError(t, err)
    require.Equal(t, "v", v)
    _, err = c.Get(ctx, "missing")
    require.ErrorIs(t, err, aredis.ErrNil)
}
```

**验收：** 接口可编译；契约测试在无实现时失败原因正确。

---

### Phase 1 — go-redis 适配器 + Script（1–2d）

**Files:**

- Create: `aredis/goredis/adapter.go`  
- Create: `aredis/script.go`  
- Test: `aredis/goredis/adapter_test.go`（接真实 Redis，与 asynq_test flags 一致）

**TDD 步骤清单：**

1. **RED** `TestWrap_GetSet_ErrNil`  
2. **GREEN** `Wrap(universalClient)` 实现 Get/Set/Del/Exists  
3. **RED** Hash/List/Set/ZSet 命令组（按 4.2 列表分批，每批 1 个测试文件段）  
4. **GREEN** 逐个映射到 go-redis  
5. **RED** `TestScript_Run_EvalShaFallback`（先 EVALSHA 失败再 EVAL）  
6. **GREEN** `aredis.Script`  
7. **RED** `TestPipeline_BatchEvalSha`（先 Load 再 pipe EvalSha）  
8. **GREEN** Pipeliner  
9. **RED** `TestPubSub_PublishSubscribe`  
10. **GREEN** PubSub wrap  

**验收：**

```bash
go test ./aredis/... -count=1
# 全部 PASS；真实 Redis 可用
```

---

### Phase 2 — RDB 切到 aredis.Client（2–3d，核心）

**策略：** 行为保持；先改类型与 import，再跑全量 `internal/rdb` 测试做金丝雀。

**Files 修改：**

- `internal/rdb/rdb.go`：`client aredis.Client`；`NewRDB(c aredis.Client)`  
- `internal/rdb/inspect.go`：全部 `redis.NewScript` → `aredis.NewScript`；`redis.Nil` → `aredis.ErrNil`  
- `internal/rdb/*_test.go`：setup 使用 `goredis.Wrap(setupRedis())`  
- `internal/testutil`：种子数据改为走 aredis 或保留 go-redis + wrap  

**TDD：**

- 不重写业务测试；以 **现有 rdb_test / inspect_test 全绿** 为验收  
- 新增 1 个单元测试：注入 `fakeClient` 验证 `Enqueue` 调用了 `EvalSha/Eval`（证明依赖接口而非具体类型）

**伪代码 fake（仅测依赖方向）：**

```go
type fakeClient struct {
    aredis.Client // 嵌入 panic stub
    evalCalls int
}
// 实现 Eval/EvalSha 计数后返回 int64(1)
```

**验收：**

```bash
go test ./internal/rdb/... -count=1
go test ./internal/rdb/ -run TestEnqueue -count=1
```

---

### Phase 3 — 公共 API 接线（1–2d）

**修改：**

- `asynq.go`：`RedisConnOpt.MakeRedisClient` 仍返回 go-redis；`New*` 内 wrap  
- `client.go` / `server.go` / `scheduler.go` / `inspector.go` / `periodic_task_manager.go`  
  - 新增 `NewXFromRedis(aredis.Client)`  
  - 旧 `FromRedisClient` 委托 wrap  
- `subscriber.go`：`aredis.PubSub`  
- `base.Broker.CancelationPubSub() (aredis.PubSub, error)` — **打破 go-redis 泄漏**  
- `internal/testbroker` 同步  

**TDD：**

1. **RED** `TestNewClientFromRedis_Enqueue`（注入 wrap 后的真 Redis）  
2. **GREEN** 接线  
3. **RED** `TestSharedConnection_CloseDoesNotCloseAdapter`  
4. **GREEN** shared 逻辑  
5. 跑全量包测试：

```bash
go test . -count=1
go test ./... -count=1
```

**验收：** 默认路径与改造前行为一致；新增 FromRedis 路径可用。

---

### Phase 4 — x/rate + CLI（0.5–1d）

- `x/rate/semaphore.go` 改 aredis  
- `tools/asynq` 仍用 RedisConnOpt → wrap  
- 测试全绿  

---

### Phase 5 — FkRedis 适配器（2–3d，TDD 重点）

**位置决策：**

| 选项 | 适用 |
|------|------|
| `asynq/adapters/fkredis` | 示例 + 可复用，但 fork 会依赖 freetk（**不推荐默认**） |
| **`mini_sub_servers/io/redis/asynqadapter`（推荐）** | 业务依赖方向正确：业务 → asynq + freetk |

**TDD 分层：**

#### 5.1 命令层单测（可用 redigo 真 Redis 或 miniredis 不强制）

对每个 aredis 方法写表驱动：

```go
func TestFkAdapter_SetGet(t *testing.T) {
    // 用 redigo 直连测试 Redis，构造 stub Do 对齐 FkRedis.Do 签名
    ad := NewWithDo(func(ctx context.Context, cmd string, args ...interface{}) (interface{}, error) {
        return realConn.Do(cmd, args...)
    })
    // assertions...
}
```

覆盖：

- [ ] String/Hash/List/Set/ZSet 全方法  
- [ ] ErrNil 映射  
- [ ] Eval / EvalSha / ScriptLoad + `aredis.Script.Run`  
- [ ] Pipeline Exec 顺序与错误  
- [ ] PubSub 收发（独立连接）  
- [ ] Cluster* → ErrNotSupported  
- [ ] Close 不关闭外部 FkRedis  

#### 5.2 对接 asynq 集成测（真 Redis）

```go
func TestFkAdapter_AsynqEnqueueDequeue(t *testing.T) {
    ad := newFkAdapterAgainstTestRedis(t)
    c := asynq.NewClientFromRedis(ad)
    srv := asynq.NewServerFromRedis(ad, asynq.Config{Concurrency: 1})
    // enqueue task → handler 收到 → done
}
```

```go
func TestFkAdapter_SchedulerFires(t *testing.T) {
    // Register "@every 1s" → 等待 → pending/active 有任务
}
```

**验收：** 集成测试稳定通过；无 go-redis 出现在 mini_sub 适配器实现中（测试可有）。

---

### Phase 6 — mini_sub_servers 接入定时任务（1–2d）

**交付模块 `app/asynqjobs`（名称可改）：**

1. CGK 注册专用 asynq Redis 节点（建议新 typeID，与 22721 业务存储隔离）  
   - 或复用已有节点但 **独立 DB**  
2. `init` 注册 `FkRedis` → `Open` 后构建 adapter  
3. 启动：

```go
rdbAdapter := asynqadapter.NewFromFkRedis(asynqRedis)
client := asynq.NewClientFromRedis(rdbAdapter)
scheduler := asynq.NewSchedulerFromRedis(rdbAdapter, nil)
// 或 PeriodicTaskManager

server := asynq.NewServerFromRedis(rdbAdapter, asynq.Config{
    Concurrency: 4,
    Queues:      map[string]int{"critical": 6, "default": 3},
})
```

4. 示例任务：  
   - `mini:sub:refresh_token` 周期刷新  
   - `mini:sub:cleanup` 日级清理  
5. 优雅退出：`scheduler.Shutdown` / `server.Shutdown`；**不** Close FkRedis  

**TDD：**

- handler 单测（纯函数）  
- 集成测：`TestPeriodicTask_RegistersAndEnqueues`（可用短 cron `@every 1s`）  

**go.mod：**

```go
require github.com/hibiken/asynq v0.0.0
replace github.com/hibiken/asynq => /Library/workspace/asynq
// 或发布到私有 Git：gitlab.../asynq v0.26.x-freetk.1
```

---

### Phase 7 — 硬化与文档（1d）

- [ ] 能力矩阵文档（命令 × go-redis × FkRedis）  
- [ ] 迁移指南：旧 API → 新 API  
- [ ] 性能备注：Fk Pipeline 与 go-redis Pipeline 对比（可选 benchmark）  
- [ ] 故障手册：PubSub 连不上、NOSCRIPT、CGK ReOpen 时如何重建 asynq  
- [ ] CI：asynq 全测试 + adapter 集成 job  
- [ ] **CGK ReOpen 策略**（见 6.2）

---

## 6. 关键设计决策

### 6.1 错误与 Nil

| 来源 | 映射 |
|------|------|
| go-redis `redis.Nil` | `aredis.ErrNil` |
| redigo `redis.ErrNil` | `aredis.ErrNil` |
| 不支持的运维命令 | `aredis.ErrNotSupported` |
| 网络/超时 | 原样包装，保留 `errors.Is` 链 |

### 6.2 CGK 热更新（ReOpen）

FkRedis `ReOpen` 会换底层连接。asynq Server 长生命周期组件持有 adapter 引用。

**策略（选一，推荐 H2）：**

| ID | 策略 | 说明 |
|----|------|------|
| H1 | adapter 每次 Do 读最新 FkRedis | 需 FkRedis 指针；ReOpen 内部换 client 已有锁 |
| **H2** | adapter 只持 `DoFunc` 闭包，闭包内 `RLock` 调当前 client | 与现 FkRedis.Do 一致，**天然跟随 ReOpen** |
| H3 | ReOpen 时重启 asynq Server | 重、有中断 |

PubSub 自建连接在 ReOpen 后可能指向旧节点 → 适配器监听/定期 Ping，失败则重拨（实现列入 Phase 5）。

### 6.3 密码与 TLS

现状 FkRedis Open **未 DialPassword**。若生产 Redis 需 AUTH：

- 适配器自建 PubSub/Pipeline 连接时 **必须**支持 Password  
- 推动 freetk 补 AUTH 为并行事项，不阻塞接口抽象  

### 6.4 模块路径

fork 建议：

- 短期 `replace` 本地路径  
- 中期改为 `gitlab.ifreetalk.com/.../asynq` 并保留 API 兼容 hibiken  

### 6.5 与现有 mini_sub 队列关系

| 系统 | 用途 | 是否替换 |
|------|------|----------|
| dispatch/wechat/tiktok QueueRedis | 推送消息 List | **否**，继续 |
| asynq | 定时/周期/可重试后台任务 | **新增** |

---

## 7. 测试策略总表

| 层级 | 对象 | 工具 | 必须 |
|------|------|------|------|
| 契约 | aredis.Client | 真 Redis | ✅ |
| 适配 | goredis.Wrap | 真 Redis | ✅ |
| 适配 | FkRedis adapter | 真 Redis + Do stub | ✅ |
| 回归 | internal/rdb | 现有测试 | ✅ |
| 回归 | asynq 包级 | 现有测试 | ✅ |
| 集成 | Enqueue/Dequeue/Scheduler | 真 Redis | ✅ |
| 集成 | mini_sub 定时任务 | 真 Redis + 可选 CGK mock | ✅ |
| 性能 | BatchEnqueue pipeline | benchmark（可选） | ⭕ |

**TDD 铁律：** 无失败测试不得写生产代码；禁止“先写实现再补测试”。

---

## 8. 风险与缓解

| 风险 | 影响 | 缓解 |
|------|------|------|
| Fk Pipeline 语义不一致 | BatchEnqueue 丢任务/误计数 | Phase5 专项测试 + 对照 go-redis 结果 |
| PubSub 无独立连接 | 任务取消失效 | 明确降级；Server 仍可超时 cancel |
| 接口面漏命令 | 编译失败或运行 panic | 以 rdb 全量测试为网；契约测试持续加 |
| 双客户端连接数暴涨 | 连接打满 | 限制 asynq Pool；与 Fk MinConnNum 统筹 |
| CGK ReOpen 竞态 | 偶发错误 | H2 闭包 + 重试 |
| MEMORY USAGE 等在旧 Redis 不可用 | stats 失败 | 已有 env 开关；Fk 侧忽略 |
| 改造范围过大 | 延期 | 严格按 Phase；Phase3 后即可默认路径发版，Fk 可并行 |

---

## 9. 验收标准（Definition of Done）

### asynq fork

- [ ] `internal/rdb`、公共 API **不**在业务逻辑中直接依赖 `redis.UniversalClient`（仅 `aredis/goredis` 内依赖）  
- [ ] `go test ./...` 全绿（真 Redis 环境）  
- [ ] 旧 API `NewClient(RedisClientOpt{...})` 无需改业务代码即可用  
- [ ] 新 API `NewClientFromRedis` / `NewSchedulerFromRedis` / `NewServerFromRedis` 文档齐全  
- [ ] `base.Broker.CancelationPubSub` 不再返回 `*redis.PubSub`  
- [ ] 每个新增导出符号有测试；每个适配方法有 RED→GREEN 记录（PR 描述）  

### mini_sub_servers

- [ ] `asynqadapter` 实现 `aredis.Client` 全方法（不支持者返回 `ErrNotSupported`）  
- [ ] 示例周期任务：注册后 1 个周期内可观测到 handler 执行  
- [ ] FkRedis 关闭/进程退出顺序正确，无连接泄漏  
- [ ] 与现有 22720/22721/队列消费者互不影响  

---

## 10. 任务分解与预估

| Phase | 内容 | 预估 | 依赖 |
|-------|------|------|------|
| 0 | 接口脚手架 + 契约测试 | 0.5d | - |
| 1 | go-redis 适配器 + Script/Pipe/PubSub | 1–2d | 0 |
| 2 | RDB 迁移 | 2–3d | 1 |
| 3 | 公共 API + subscriber + Broker | 1–2d | 2 |
| 4 | x/rate + CLI | 0.5–1d | 3 |
| 5 | FkRedis 适配器 + 集成测 | 2–3d | 3 |
| 6 | mini_sub 定时任务接入 | 1–2d | 5 |
| 7 | 文档/CI/硬化 | 1d | 6 |
| **合计** | | **约 9–14d** | |

---

## 11. 推荐实施顺序（里程碑）

```
M1 (Phase 0–1): aredis + goredis 适配器可独立测试
M2 (Phase 2–3): asynq 全量回归绿，默认仍走 go-redis
M3 (Phase 5):   Fk 适配器跑通 Enqueue/Dequeue/Scheduler
M4 (Phase 6–7): mini_sub 生产级接入 + 文档
```

每个里程碑可单独 merge，降低风险。

---

## 12. 关键文件清单（实施时触碰）

### asynq（创建）

- `aredis/client.go`
- `aredis/errors.go`
- `aredis/script.go`
- `aredis/pipeline.go`
- `aredis/pubsub.go`
- `aredis/goredis/adapter.go`
- `aredis/*_test.go`
- `docs/aredis.md`

### asynq（修改）

- `internal/rdb/rdb.go`, `inspect.go`, `*_test.go`
- `internal/base/base.go`（Broker PubSub 签名）
- `internal/testbroker/testbroker.go`
- `internal/testutil/testutil.go`
- `asynq.go`, `client.go`, `server.go`, `scheduler.go`, `inspector.go`
- `periodic_task_manager.go`, `subscriber.go`
- `x/rate/semaphore.go`
- 相关 `*_test.go`

### mini_sub_servers（创建）

- `io/redis/asynqadapter/*.go`
- `app/asynqjobs/*.go`（或放入对应 server 包）
- 测试文件

### mini_sub_servers（修改）

- `go.mod` / `go.sum`
- 相关 `servers/*/main.go` 启动钩子

---

## 13. 示例：mini_sub 接入草图（验收用，非最终代码）

```go
package asynqjobs

import (
    "context"
    "time"

    "github.com/hibiken/asynq"
    "gitlab.ifreetalk.com/common-plate/freetk/fkcore/fkconfig"
    "gitlab.ifreetalk.com/common-plate/freetk/fkcore/fklog"
    "gitlab.ifreetalk.com/common-plate/freetk/fkcore/fkredis"
    "gitlab.ifreetalk.com/common-servers/mini_sub_servers/io/redis/asynqadapter"
)

var asynqRedis = &fkredis.FkRedis{}

func init() {
    // 建议新 CGK typeID，与业务 subuser 隔离
    _ = fkconfig.RegisterNameNode("asynqredis", 22729, asynqRedis)
}

func Start(logger fklog.FKLogI) error {
    ad, err := asynqadapter.NewFromFkRedis(asynqRedis)
    if err != nil {
        return err
    }

    srv := asynq.NewServerFromRedis(ad, asynq.Config{Concurrency: 4})
    mux := asynq.NewServeMux()
    mux.HandleFunc("mini:cleanup", handleCleanup)

    scheduler := asynq.NewSchedulerFromRedis(ad, nil)
    _, err = scheduler.Register("0 3 * * *", asynq.NewTask("mini:cleanup", nil))
    if err != nil {
        return err
    }

    go func() { _ = scheduler.Run() }()
    return srv.Run(mux)
}

func handleCleanup(ctx context.Context, t *asynq.Task) error {
    // 业务清理逻辑
    _ = time.Now()
    return nil
}
```

---

## 14. 开放问题（需用户确认）

1. **适配器放置**：仅 mini_sub / 还是 asynq fork 内提供示例包？  
2. **Redis 实例**：asynq 与业务 FkRedis **共用同一 CGK 节点** 还是 **新建 typeID/独立 DB**？（强烈建议独立）  
3. **是否必须 PubSub 取消任务**？若否，Phase5 可延后 Subscribe，缩短工期。  
4. **module 发布**：本地 `replace` 还是推私有 Git 标签？  
5. **是否接受方案 C 并行 MVP**（CGK→go-redis 直连）以先上定时任务？  

---

## 15. 原则落点（SOLID / KISS / DRY / YAGNI）

| 原则 | 体现 |
|------|------|
| **S** | `aredis` 只做驱动端口；`rdb` 只做任务存储；adapter 只做协议翻译 |
| **O** | 新增 Fk 适配无需改 rdb 逻辑 |
| **L** | go-redis / Fk 适配均可替换满足契约测试 |
| **I** | 接口按 asynq 真实用法裁剪，不搬全 Cmdable；Cluster 可选 |
| **D** | rdb 依赖 `aredis.Client` 抽象 |
| **KISS** | 保留 Lua 与现有模型，不重写状态机 |
| **DRY** | `Script`/`ErrNil` 一处定义；契约测试一套多实现 |
| **YAGNI** | 不做通用 go-redis 兼容层、不抽象非 Redis broker |

---

## 16. 下一步

请确认：

1. 本方案（**方案 A + Phase 0–7**）是否作为实施基线？  
2. 第 14 节开放问题的选择。  

确认后进入 **执行实施类型**：按 Phase 0 开始 TDD（先写 `aredis` 契约测试）。

---

## 附录 A — asynq 使用的 Redis 命令速查

**直连：** Ping, Get, Set, SetNX, Del, Exists, TTL, Keys, HGet, HSet, HGetAll, HVals, LRange, SAdd, SRem, SMembers, SIsMember, ZAdd, ZAddXX, ZRem, ZScore, ZCard, ZRange, ZRangeWithScores, ZRevRangeWithScores, Publish, Subscribe, Pipeline, Eval/EvalSha/ScriptLoad, Info, ClusterInfo, ClusterKeySlot, ClusterSlots  

**Lua 内：** DEL, ZRANGE, HSET, ZADD, ZREM, INCR, EXISTS, ZCARD, GET, SET, LRANGE, LREM, LPUSH, RPOPLPUSH, ZREMRANGEBYSCORE, EXPIRE/EXPIREAT/SETEX, SADD/SREM/SMEMBERS, MEMORY USAGE, HMGET/HGET/HDEL 等  

## 附录 B — 参考路径

- asynq RDB: `/Library/workspace/asynq/internal/rdb/rdb.go`  
- asynq Broker: `/Library/workspace/asynq/internal/base/base.go`  
- Fk 用法: `/Library/workspace/mini_sub_servers/io/redis/subuserredis/sub_user_redis.go`  
- Fk 实现: `.../freetk@.../fkcore/fkredis/fkredis.go`  
