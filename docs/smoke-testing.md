# MidBox 冒烟测试规范（Smoke Testing）

MidBox 在 `test/smoke/` 下提供纯 Go 标准库（零外部 Go 测试依赖、零 Docker）的端到端冒烟测试套件，通过真实 `core.Supervisor` + `console.Server` 与真实 TCP / HTTP / WebSocket 套接字验证控制面及全部内置中间件的核心主链路。

## 测试分层与工程门禁

随着 MidBox 同时承载**内置纯 Go 引擎**与**托管原生运行时引擎（如 PostgreSQL）**，本地验证与 CI 流水线统一划分为四层，确保离线反馈极速且原生引擎不被静默跳过：

| 层级 | 命令 | 适用范围与约束 |
| :--- | :--- | :--- |
| **工程门禁（Harness）** | `make harness` | 串联 `version-check`、`check-size`（<= 800 行）、`check-arch`（架构边界红线）、`check-services`（中间件注册/CLI/UI/冒烟/基准/CI/文档同步）、`go vet ./...`、`check-cross`（`darwin/arm64` + `linux/amd64` + `windows/amd64` 零 CGO 编译）与 `typecheck-ui` |
| **纯离线单元测试** | `make test-unit` | `go test -race ./cmd/... ./internal/... ./scripts/...`；排除 `test/smoke`，无网络下载依赖；本机无原生二进制时托管生命周期单测安全跳过 |
| **内置引擎冒烟测试** | `make smoke-embedded` | 设置 `MIDBOX_EMBEDDED_ONLY=1`，运行控制面与全部 13 个纯 Go 内置引擎（跳过 `TestSmokePostgres`、`TestSmokeMySQL`、`TestSmokeLiveKit`）；**完全离线、零外部二进制、全量应在 10 秒内通过** |
| **托管原生引擎冒烟测试** | `make smoke-native` | 验证 `TestSmokePostgres`、`TestSmokeMySQL` 与 `TestSmokeLiveKit` 等托管原生引擎；优先复用本地运行时缓存（`~/.midbox/runtimes` 或 `MIDBOX_RUNTIME_DIR`），设置 `MIDBOX_REQUIRE_NATIVE_PG=1` / `MIDBOX_REQUIRE_NATIVE_MYSQL=1` / `MIDBOX_REQUIRE_NATIVE_LIVEKIT=1` 时若运行时不可用**必须直接失败（`t.Fatalf`），严禁静默跳过**，并严格验证子进程退出与清理 |

## 运行方式

```bash
# 1. 完整工程门禁（改动前后优先执行）
make harness

# 2. 纯离线 Go 单元测试（含 -race）
make test-unit

# 3. 内置纯 Go 引擎端到端冒烟测试（离线、< 10s）
make smoke-embedded

# 4. 托管原生引擎端到端冒烟测试（强制要求 PG 运行时，CI 同步开启 MIDBOX_REQUIRE_NATIVE_PG=1）
make smoke-native

# 5. 运行全部端到端冒烟测试（内置 + 托管原生，含 -race，禁用测试缓存）
make smoke

# 6. 仅运行单个中间件或控制面的冒烟测试（支持 Makefile 快捷目标或直接 go test）
make smoke-svc SVC=Kafka

go test -race -v ./test/smoke -run TestSmokeConsole
go test -race -v ./test/smoke -run TestSmokeRedis
go test -race -v ./test/smoke -run TestSmokeKafka
go test -race -v ./test/smoke -run TestSmokeES
go test -race -v ./test/smoke -run TestSmokeMongo
go test -race -v ./test/smoke -run TestSmokeS3
go test -race -v ./test/smoke -run TestSmokeMQTT
go test -race -v ./test/smoke -run TestSmokeSMTP
go test -race -v ./test/smoke -run TestSmokeWebhook
go test -race -v ./test/smoke -run TestSmokeLlmProxy
go test -race -v ./test/smoke -run TestSmokeRabbitMQ
go test -race -v ./test/smoke -run TestSmokeNATS
go test -race -v ./test/smoke -run TestSmokeNacos
go test -race -v ./test/smoke -run TestSmokeOTLP
MIDBOX_REQUIRE_NATIVE_PG=1 go test -race -v ./test/smoke -run TestSmokePostgres
MIDBOX_REQUIRE_NATIVE_MYSQL=1 go test -race -v ./test/smoke -run TestSmokeMySQL
MIDBOX_REQUIRE_NATIVE_LIVEKIT=1 go test -race -v ./test/smoke -run TestSmokeLiveKit

# 7. 连续运行两次排查偶发抖动（flakiness）
MIDBOX_EMBEDDED_ONLY=1 go test -race -count=2 ./test/smoke -skip 'TestSmokePostgres|TestSmokeMySQL|TestSmokeLiveKit'
```

## 测试隔离与公共 Harness

所有用例共享 `test/smoke/harness_test.go` 中的 `smokeEnv`：

- **零端口冲突**：控制台及各中间件均通过 `127.0.0.1:0` 动态分配空闲端口，不会与本地正在运行的实例或系统端口冲突。
- **零工作区污染**：配置文件（`midbox.json`）与数据目录均落在 `t.TempDir()`，退出时经 `t.Cleanup` 自动停服并清理；托管原生引擎测试额外确保子进程在退出前彻底终止，不留孤儿进程。
- **运行时缓存复用**：托管原生测试支持通过 `MIDBOX_RUNTIME_DIR`（默认 `~/.midbox/runtimes`）复用已缓存二进制；CI 的 `smoke-native` 任务通过缓存该目录（同时哈希 `internal/runtime/postgres_catalog.go`、`internal/runtime/mysql_catalog.go` 与 `internal/runtime/livekit_catalog.go`）并在 `MIDBOX_REQUIRE_NATIVE_PG=1 MIDBOX_REQUIRE_NATIVE_MYSQL=1 MIDBOX_REQUIRE_NATIVE_LIVEKIT=1` 下执行 `./internal/services/postgres/...`、`./internal/services/mysql/...`、`./internal/services/livekit/...`、`TestSmokePostgres`、`TestSmokeMySQL` 与 `TestSmokeLiveKit` 实现稳定端到端校验。
- **真实协议直连**：所有协议测试均经真实网络套接字发包，不绕过网络层直接调用内部 Store。
- **统一辅助方法**：`startEnv(t)`、`startService(t, svcType, opts)`、`updateServiceConfig(t, svcType, opts)`、`stopService(t, svcType)`、`restartService(t, svcType)`、`inspect(t, svcType, action, params)`、`apiGet/apiPost/apiPut/apiDelete`。

## 各套件覆盖范围

每个中间件对应一个独立测试文件，统一包含三类子测试：**协议主链路（`protocol/*`）**、**控制台 Inspector 动作（`inspector/*`）**与**重启持久化验证（`persistence/restart`）**。

| 文件与入口函数 | 分层 | 协议 / 控制面主链路验证 | Inspector 验证 | 重启持久化验证 |
| :--- | :--- | :--- | :--- | :--- |
| `console_smoke_test.go`<br>`TestSmokeConsole` | Embedded | `/api/health`、`/api/catalog`（全部 16 款已注册引擎）、`/api/overview`、Project 创建/切换/删除、服务配置热更新与启停/重启生命周期（`MIDBOX_EMBEDDED_ONLY=1` 时验证全部 13 款内置引擎批量启停） | — | — |
| `tls_smoke_test.go`<br>`TestSmokeAutoTLSAllServices` | Embedded | 统一验证 Console HTTPS 及 11 款内置引擎同端口明文 + SSL/TLS（`rediss`/`https`/`ssl`/`tls`/`mqtts`/`wss`/`amqps`/NATS 原地 TLS/Nacos HTTPS/隐式 SMTPS + `STARTTLS`）与 Dev Root CA 签发（Webhook HTTPS、LLM Proxy HTTPS 与 Postgres TLS 分别在各自套件内验证） | — | — |
| `redis_smoke_test.go`<br>`TestSmokeRedis` | Embedded | 真实 RESP2 TCP：`PING`、String（`SET`/`GET`/`MSET`/`MSETNX`/`MGET`/`INCR`/`EXPIRE`/`TTL`/`SETRANGE`/`GETEX`/`COPY`）、Hash（`HSET`/`HGETALL`）、List（`LPUSH`/`LRANGE`/`BLPOP` 阻塞唤醒）、Set（`SADD`/`SMEMBERS`/`SMISMEMBER`/`SINTERSTORE`/`SUNIONSTORE`/`SDIFFSTORE`）、ZSet（`ZADD`/`ZRANGE WITHSCORES`/`ZREVRANGEBYSCORE`/`ZREMRANGEBYSCORE`/`ZREMRANGEBYRANK`/`ZPOPMIN`/`ZPOPMAX`/`ZINTERSTORE`/`ZUNIONSTORE`）、`MULTI`/`WATCH`/`EXEC` 乐观锁、`PUBLISH`/`SUBSCRIBE`/`PSUBSCRIBE`/`PUBSUB NUMPAT`、Bitmaps（`SETBIT`/`GETBIT`/`BITCOUNT`/`BITPOS`/`BITOP`）、Streams 消费组（`XADD`/`XRANGE`/`XREAD`/`XGROUP`/`XREADGROUP`/`XACK`/`XPENDING`）、`SELECT`、Lua 脚本（`SCRIPT LOAD`/`EXISTS`/`FLUSH`、`EVALSHA` 分布式锁、`EVAL` + `cjson` 滑动窗口限流、`EVAL_RO` 只读限制） | `keys`、`get`、`exec`、`demo` | `restartService` 后校验 `appendonly.aof` 重放数据完整 |
| `kafka_smoke_test.go`<br>`TestSmokeKafka` | Embedded | 真实 Kafka Wire TCP：`ApiVersions` v3、`DescribeCluster` v1、`CreateTopics`（含 `retention.ms`）、`Metadata`、`Produce`（RecordBatch v2 + `gzip`/`snappy` xerial+raw/`lz4`/`zstd`）、`Fetch`（`min_bytes=0` 与长轮询写入唤醒）、`ListOffsets`、Consumer Group 全流程（`FindCoordinator` -> `JoinGroup` -> `SyncGroup` -> `Heartbeat` -> `OffsetCommit` -> `OffsetFetch` -> `LeaveGroup` -> `DeleteGroups`）、管理 API（`CreatePartitions`、`AlterConfigs`/`IncrementalAlterConfigs`/`DescribeConfigs`、`DeleteRecords`）、`DeleteTopics` | `topics`、`produce`、`messages`、`groups`、`seed_demo` | `restartService` 后校验分段日志消息与已提交 Offset 保留 |
| `es_smoke_test.go`<br>`TestSmokeES` | Embedded | 真实 ES HTTP JSON：`GET /`（含 `X-Elastic-Product: Elasticsearch`）、`/_cluster/health`、`/_cat/indices?format=json`、`PUT /{index}` + `_mapping`/`_settings`、`_doc` CRUD / `_update` / NDJSON `_bulk` / `_mget` / `_msearch`、`_search`（中英文 BM25、`bool`/`range`/`wildcard`/`nested`/`fuzzy`/`simple_query_string`/`sort`/`search_after`/`_scroll`/`highlight`、16 种 `aggs` 含 `date_histogram`/`top_hits`/`filter`/`percentiles` 及未知聚合 `400` 校验）、`_reindex`、`_analyze`、`_delete_by_query` | `indices`、`search`、`request`、`seed_demo` | `restartService` 后校验 `wal.jsonl` / `snapshot.json` 恢复完整 |
| `mongo_smoke_test.go`<br>`TestSmokeMongo` | Embedded | 真实 MongoDB TCP：`OP_QUERY` `isMaster`/`hello` 握手、`OP_COMPRESSED`（`snappy`/`zlib`/`zstd` 往返）、`OP_MSG` `ping`/`buildInfo`、`insert`（Section Kind 1 批量）、`find`（`$gt`/`$in`/`$regex`/`$expr`/`$mod`/排序/投影/分页、`batchSize: 0` + `getMore` + `killCursors`）、`update`（`$set`/`$inc`/`$push`/定位符 `$`/`$[]`/`$[id]`+`arrayFilters`/`$pullAll`/upsert/pipeline）、`delete`、`createIndexes` 唯一冲突 `E11000` 与 TTL 后台过期、`renameCollection`、`explain`（`IXSCAN`/`COLLSCAN`）、`aggregate`（`$match`/`$group`/`$sort`/`$facet`/`$bucket`/`$lookup` 子管道/`$unionWith`/`$replaceRoot`/`$sample`/`$out`/`$merge`） | `databases`、`collections`、`find`、`seed_demo` | `restartService` 后校验 `mongo.wal` / `mongo.snap` 文档与索引恢复 |
| `s3_smoke_test.go`<br>`TestSmokeS3` | Embedded | 真实 S3 HTTP XML：Bucket `PUT`/`HEAD`/`GET`/`DELETE`、Object `Put`/`Get`/`Head`/`Delete`、附加校验和（`CRC32`/`SHA256` 正常与 `400 BadDigest`）、Object Tagging（`?tagging` 与 `x-amz-tagging-count`）、单段与多段 `Range`（`206`/`multipart/byteranges`）、条件请求（`If-None-Match` / `If-Modified-Since` `304`）、`CopyObject`、`ListObjectsV2`（prefix + delimiter）、批量 `DeleteObjects`、Multipart 完整流程与复合 ETag、AWS SigV4 Header 验签、预签名 GET URL、浏览器预签名 `POST` 表单上传、Object Versioning（`?versioning`/多版本/`DeleteMarker`/`?versions`） | `buckets`、`list_objects`、`put_object`、`presign`、`seed_demo` | `restartService` 后校验对象实体文件与元数据日志恢复 |
| `mqtt_smoke_test.go`<br>`TestSmokeMQTT` | Embedded | 真实 MQTT TCP 与 WebSocket：v3.1.1 & v5.0 `CONNECT`/`CONNACK`、`SUBSCRIBE`（`+`/`#` 通配符与 `$share/` 共享订阅）、`PUBLISH` QoS 0/1/2 完整握手、Retained 消息、异常断连 LWT 与 v5 `WillDelayInterval` 延迟遗嘱、持久会话离线入队与 v5 `ReceiveMaximum` 窗口流控、RFC 6455 `/mqtt` WebSocket 升级与收发 | `publish`、`messages`、`retained`、`clients`、`seed_demo` | `restartService` 后校验 `retained.json` 保留消息及 `sessions.json` 持久会话/订阅/离线队列恢复 |
| `smtp_smoke_test.go`<br>`TestSmokeSMTP` | Embedded | 真实 SMTP/ESMTP TCP：`net/smtp.SendMail` 与原始 TCP 多段 MIME（HTML + 纯文本 + RFC 2047 UTF-8 主题 + 附件）、`503` 命令顺序校验、宽松 `AUTH PLAIN`/`LOGIN` 直通与 OTP 验证码提取 | `messages`、`get`、`attachment`、`send_test`、`mark_read`、`delete`、`seed_demo`、`stats` | `restartService` 后校验 `<DataDir>/messages/*.eml` 与 `index.jsonl` 邮件及附件恢复 |
| `webhook_smoke_test.go`<br>`TestSmokeWebhook` | Embedded | 真实 HTTP 与同端口 HTTPS（Dev Root CA）：默认 Catch-All、`wildcard` 路径规则、`fail_first_n` 顺序故障注入、GitHub 签名诊断、Challenge 回显与 Targets 自动转发 | `get`、`save_rule`、`targets`/`save_target`、`wait`（阻塞唤醒）、`replay`（转发至下游）、`seed_demo`、`stats`、`rules` | `restartService` 后校验 `bodies/*.bin`、`index.jsonl`、`rules.json` 与 `targets.json` 完整恢复 |
| `llmproxy_smoke_test.go`<br>`TestSmokeLlmProxy` | Embedded | 真实 HTTP 与同端口 HTTPS（Dev Root CA）：`auto` 模式转发录制 JSON 与 `stream=true` SSE、自动脱敏 `Authorization` 为 `[REDACTED]`、上游关闭后热切 `replay` 纯离线回放（底层流式逐块 Flush 与 WebSocket 双向录放覆盖在 `internal/replay/stream_ws_test.go`） | `overview`、`get`、`set_mode` | `<DataDir>/cassettes/*.json` 原子落盘并随世界快照与重启保留 |
| `rabbitmq_smoke_test.go`<br>`TestSmokeRabbitMQ` | Embedded | 真实 AMQP 0-9-1 TCP：`Connection.Start`/`Tune`/`Open`（宽松认证与任意 vhost）、`direct`/`fanout`/`topic` 路由、`Basic.Consume` + `Basic.Qos` 预取、`Ack`/`Nack`（`requeue` 与死信队列 DLX）、`Confirm.Select` 发布确认 | `overview`、`exchanges`、`queues`、`bindings`、`publish`、`peek`、`seed_demo` | `restartService` 后校验 `topology.json` 与 `messages.wal`/`messages.snap` 队列拓扑和持久化消息恢复 |
| `nats_smoke_test.go`<br>`TestSmokeNATS` | Embedded | 真实 NATS TCP：`INFO`/`CONNECT` 与宽松认证、`*`/`>` 通配符、Queue Group 负载均衡、`echo:false`、`UNSUB max_msgs`、`HPUB`/`HMSG` 头传递与非 Header 订阅者降级、Request-Reply 与 `503 No Responders`、JetStream Streams/Pull & Push Consumers/Acks/KV 端到端链路 | `messages`、`publish`、`request`、`subscriptions`、`clients`、`kick_client`、`seed_demo` | `restartService` 后校验 `history.jsonl` 历史消息与 `jetstream/` 流/消费者/KV 状态恢复 |
| `nacos_smoke_test.go`<br>`TestSmokeNacos` | Embedded | 真实 Nacos HTTP v1/v2/v3 与 gRPC（`:9848`）：宽松登录、Namespace CRUD、配置发布/读取/CAS/历史与回滚、服务发现实例注册与查询、gRPC 能力协商与 3.x Fuzzy Watch 实时推送 | `overview`、`namespaces`、`configs`、`config.get`、`config.publish`、`config.history`、`config.rollback`、`services`、`instance.register`、`seed_demo` | `restartService` 后校验 `<DataDir>/configs/` 托管明文文件、`history.jsonl` 与持久化服务完整恢复 |
| `otlp_smoke_test.go`<br>`TestSmokeOTLP` | Embedded | 真实 OTLP/HTTP（JSON/gzip/Protobuf）、OTLP/gRPC（`h2c` 与同端口 TLS）、Prometheus Remote Write（`/api/v1/write`）、Loki Push（`/loki/api/v1/push`）与 MidBox 自监控（宿主/服务指标、运维日志、控制台 HTTP Trace 及无反馈死循环校验） | `summary`、`traces`、`trace`（Waterfall 深度）、`metrics`、`logs`、`seed_demo` | `restartService` 后校验 `traces.jsonl`/`metrics.jsonl`/`logs.jsonl` 遥测数据恢复 |
| `postgres_smoke_test.go`<br>`TestSmokePostgres` | Managed Native | 真实 PG Wire v3 TCP/TLS：同端口 `SSLRequest` TLS 与明文连接、DDL/DML/JSONB 查询、事务 `ROLLBACK`/`COMMIT` 语义、唯一约束冲突标准错误（SQLSTATE `23505`） | `overview`、`databases`、`tables`、`table.schema`（列与外键）、`table.rows`（排序过滤）、`query`、`seed`、完整 CoW 快照链路（`clean` -> `snapshots.create` -> 破坏性 `DROP TABLE` -> `snapshots.apply` 恢复与 `_last` 自动备份 -> `snapshots.delete`），以及停服态离线管理（`runtime.status`、`snapshots.list`、`snapshots.delete`） | `restartService` 后校验 PGDATA 写入记录与已保存快照均完整保留，退出时校验子进程完全清理 |
| `mysql_smoke_test.go`<br>`TestSmokeMySQL` | Managed Native | 真实 MySQL Wire v10 TCP/TLS：同端口 `SSLRequest` TLS 与明文连接、DDL/DML/JSON 查询、事务 `ROLLBACK`/`COMMIT` 语义、重复键冲突标准错误（Error `1062` / SQLSTATE `23000`） | `overview`、`databases`、`tables`、`table.schema`（列与外键）、`table.rows`（排序过滤）、`query`、`seed`、完整 CoW 快照链路（`clean` -> `snapshots.create` -> 破坏性 `DROP TABLE` -> `snapshots.apply` 恢复与 `_last` 自动备份 -> `snapshots.delete`），以及停服态离线管理（`runtime.status`、`snapshots.list`、`snapshots.delete`） | `restartService` 后校验 InnoDB 写入记录与已保存快照均完整保留，退出时校验子进程完全清理 |
| `livekit_smoke_test.go`<br>`TestSmokeLiveKit` | Managed Native | 真实托管原生 `livekit-server`：HTTP 根健康检查、Twirp RoomService 房间创建/列表/删除与参与者巡检、`custom_yaml` 深度合并与回环 ICE/TCP 启动 | `overview`、`rooms`、`room.create`、`room.delete`、`participants`、`token.mint`（HS256 JWT）、`seed_demo` 与停服态离线 `runtime.status` | `restartService` 后校验实例正常重启恢复与停服退出时子进程彻底清理 |

## 扩展新中间件的准入清单

未来接入新中间件（如 MySQL、Vector DB / Qdrant 等）时，合并代码前须完成以下同步项：

1. **注册到公共 Harness**：在 `test/smoke/harness_test.go` 的 `buildSmokeRegistry()` 中注册新服务工厂，并同步更新 `TestSmokeConsole` 中 `/api/catalog` 预期数量。
2. **新增独立冒烟测试文件**：创建 `test/smoke/<svc>_smoke_test.go`，导出 `TestSmoke<Name>(t *testing.T)`，坚持**纯 Go 标准库 + 真实网络协议套接字**，覆盖三类子测试：
   - `protocol/*`：握手/认证、核心读写与查询路径、至少一个典型错误码；
   - `inspector/*`：控制台工作台依赖的核心 `Inspect` 动作与示例数据注入（托管原生引擎同步覆盖 CoW 快照与停服态离线管理）；
   - `persistence/restart`：写入数据 -> `restartService` -> 验证落盘恢复。
3. **归入对应分层与门禁**：
   - 内置纯 Go 引擎纳入 `make smoke-embedded`，确保全量离线 10 秒内无竞态通过；
   - 托管原生引擎纳入 `make smoke-native` 与 CI `smoke-native` 任务，配置缓存键与非静默失败环境变量，并确保 `t.Cleanup` 彻底回收子进程；
   - 执行 `make harness`（自动运行 `check-services` 验证注册、CLI、UI、基准、CI 与全部文档计数同步）与 `make test-unit`，确认全绿。
4. **同步基准与兼容边界文档**：
   - 在 `internal/services/<svc>/` 中提供至少一个 `func Benchmark*` 基准测试并更新 [`docs/benchmarks.md`](./benchmarks.md)；
   - 更新 [`docs/compatibility.md`](./compatibility.md) 的全局横向速览表，并按统一结构（默认地址 / 配置参数 / 控制台工作台 + 与官方组件横向对比表）补充该中间件章节；
   - 更新本文档的套件覆盖表与 [`README.md`](../README.md) / [`README.en.md`](../README.en.md) 的内置中间件摘要表与目录结构。
