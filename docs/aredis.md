# aredis — asynq Redis driver port

## Overview

`aredis` is the storage driver interface used by asynq. Production code in
`internal/rdb` depends only on `aredis.Client`, not on go-redis types.

| Package | Role |
|---------|------|
| `aredis` | Interfaces: `Client`, `Pipeliner`, `PubSub`, `Script` |
| `aredis/goredis` | Default adapter: `goredis.Wrap(redis.UniversalClient)` |

## Public API

| Constructor | Notes |
|-------------|--------|
| `NewClient(RedisConnOpt)` | Unchanged; builds go-redis then wraps |
| `NewClientFromRedisClient(UniversalClient)` | Deprecated path; wraps via goredis |
| **`NewClientFromRedis(aredis.Client)`** | Preferred custom-driver injection |
| Same pattern for Server / Scheduler / Inspector | `NewXFromRedis` |
| `PeriodicTaskManagerOpts.Redis` | `aredis.Client` injection |

## Implementing a custom driver (e.g. FkRedis)

Implement `aredis.Client` (and related interfaces). Critical behaviors:

1. **ErrNil** — map “key missing” to `aredis.ErrNil`
2. **Script** — `Eval` / `EvalSha` / `ScriptLoad`; `aredis.Script` handles NOSCRIPT fallback
3. **Pipeline** — required for `BatchEnqueue` (queue `SAdd` + `EvalSha`, then `Exec`)
4. **PubSub** — dedicated connection; `Subscribe` should not share a pooled command conn
5. **Cluster\*** — may return `aredis.ErrNotSupported` on standalone deployments
6. **Close** — no-op when the connection is owned by an external pool (asynq uses `sharedConnection=true` for `FromRedis`)

## Capability matrix

| Capability | go-redis adapter | FkRedis adapter (planned) |
|------------|------------------|---------------------------|
| String/Hash/List/Set/ZSet used by asynq | yes | yes (via `Do`) |
| Lua scripts | yes | yes (`EVAL`/`EVALSHA`) |
| Pipeline | yes | independent Conn Send/Flush/Receive |
| PubSub cancel channel | yes | independent Dial |
| Cluster info | yes | `ErrNotSupported` |

## Tests

```bash
go test ./aredis/...
go test ./internal/rdb/...
go test .
```

Contract tests in `aredis` run against the go-redis factory (requires Redis on `localhost:6379`, DB 14 by default).
