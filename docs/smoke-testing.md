# MidBox 冒烟测试规范（Smoke Testing）

MidBox 在 `test/smoke/` 下提供纯 Go 标准库（零外部依赖、零 Docker）的端到端冒烟测试套件，通过真实 `core.Supervisor` + `console.Server` 与真实 TCP / HTTP / WebSocket 套接字验证控制面及全部内置中间件的核心主链路。

## 运行方式

```bash
# 运行全部端到端冒烟测试（含 -race 竞态检测，禁用测试缓存）
make smoke

# 仅运行单个中间件或控制面的冒烟测试（支持 Makefile 快捷目标或直接 go test）
make smoke-svc SVC=Kafka

go test -race -v ./test/smoke -run TestSmokeConsole
go test -race -v ./test/smoke -run TestSmokeRedis
go test -race -v ./test/smoke -run TestSmokeKafka
go test -race -v ./test/smoke -run TestSmokeES
go test -race -v ./test/smoke -run TestSmokeMongo
go test -race -v ./test/smoke -run TestSmokeS3
go test -race -v ./test/smoke -run TestSmokeMQTT
go test -race -v ./test/smoke -run TestSmokeSMTP
go test -race -v ./test/smoke -run TestSmokeRabbitMQ
go test -race -v ./test/smoke -run TestSmokeNATS
go test -race -v ./test/smoke -run TestSmokeOTLP
go test -race -v ./test/smoke -run TestSmokePostgres

# 连续运行两次排查偶发抖动（flakiness）
go test -race -count=2 ./test/smoke/...
```

## 测试隔离与公共 Harness

所有用例共享 `test/smoke/harness_test.go` 中的 `smokeEnv`：

- **零端口冲突**：控制台及各中间件均通过 `127.0.0.1:0` 动态分配空闲端口，不会与本地正在运行的实例或系统端口冲突。
- **零工作区污染**：配置文件（`midbox.json`）与数据目录均落在 `t.TempDir()`，退出时经 `t.Cleanup` 自动停服并清理。
- **真实协议直连**：所有协议测试均经真实网络套接字发包，不绕过网络层直接调用内部 Store。
- **统一辅助方法**：`startEnv(t)`、`startService(t, svcType, opts)`、`updateServiceConfig(t, svcType, opts)`、`stopService(t, svcType)`、`restartService(t, svcType)`、`inspect(t, svcType, action, params)`、`apiGet/apiPost/apiPut/apiDelete`。

## 各套件覆盖范围

每个中间件对应一个独立测试文件，统一包含三类子测试：**协议主链路（`protocol/*`）**、**控制台 Inspector 动作（`inspector/*`）**与**重启持久化验证（`persistence/restart`）**。

| 文件与入口函数 | 协议 / 控制面主链路验证 | Inspector 验证 | 重启持久化验证 |
| :--- | :--- | :--- | :--- |
| `console_smoke_test.go`<br>`TestSmokeConsole` | `/api/health`、`/api/catalog`（全部已注册引擎）、`/api/overview`、Project 创建/切换/删除、服务配置热更新与启停/重启生命周期 | — | — |
| `redis_smoke_test.go`<br>`TestSmokeRedis` | 真实 RESP2 TCP：`PING`、String（`SET`/`GET`/`MSET`/`MSETNX`/`MGET`/`INCR`/`EXPIRE`/`TTL`/`SETRANGE`/`GETEX`/`COPY`）、Hash（`HSET`/`HGETALL`）、List（`LPUSH`/`LRANGE`/`BLPOP` 阻塞唤醒）、Set（`SADD`/`SMEMBERS`/`SMISMEMBER`/`SINTERSTORE`/`SUNIONSTORE`/`SDIFFSTORE`）、ZSet（`ZADD`/`ZRANGE WITHSCORES`/`ZREVRANGEBYSCORE`/`ZREMRANGEBYSCORE`/`ZREMRANGEBYRANK`/`ZPOPMIN`/`ZPOPMAX`/`ZINTERSTORE`/`ZUNIONSTORE`）、`MULTI`/`WATCH`/`EXEC` 乐观锁、`PUBLISH`/`SUBSCRIBE`/`PSUBSCRIBE`/`PUBSUB NUMPAT`、Bitmaps（`SETBIT`/`GETBIT`/`BITCOUNT`/`BITPOS`/`BITOP`）、Streams 消费组（`XADD`/`XRANGE`/`XREAD`/`XGROUP`/`XREADGROUP`/`XACK`/`XPENDING`）、`SELECT`、Lua 脚本（`SCRIPT LOAD`/`EXISTS`/`FLUSH`、`EVALSHA` 分布式锁、`EVAL` + `cjson` 滑动窗口限流、`EVAL_RO` 只读限制） | `keys`、`get`、`exec`、`demo` | `restartService` 后校验 `appendonly.aof` 重放数据完整 |
| `kafka_smoke_test.go`<br>`TestSmokeKafka` | 真实 Kafka Wire TCP：`ApiVersions` v3、`DescribeCluster` v1、`CreateTopics`（含 `retention.ms`）、`Metadata`、`Produce`（RecordBatch v2 + `gzip`/`snappy` xerial+raw/`lz4`/`zstd`）、`Fetch`（`min_bytes=0` 与长轮询写入唤醒）、`ListOffsets`、Consumer Group 全流程（`FindCoordinator` -> `JoinGroup` -> `SyncGroup` -> `Heartbeat` -> `OffsetCommit` -> `OffsetFetch` -> `LeaveGroup` -> `DeleteGroups`）、管理 API（`CreatePartitions`、`AlterConfigs`/`IncrementalAlterConfigs`/`DescribeConfigs`、`DeleteRecords`）、`DeleteTopics` | `topics`、`produce`、`messages`、`groups`、`seed_demo` | `restartService` 后校验分段日志消息与已提交 Offset 保留 |
| `es_smoke_test.go`<br>`TestSmokeES` | 真实 ES HTTP JSON：`GET /`（含 `X-Elastic-Product: Elasticsearch`）、`/_cluster/health`、`/_cat/indices?format=json`、`PUT /{index}` + `_mapping`/`_settings`、`_doc` CRUD / `_update` / NDJSON `_bulk` / `_mget` / `_msearch`、`_search`（中英文 BM25、`bool`/`range`/`wildcard`/`nested`/`fuzzy`/`simple_query_string`/`sort`/`search_after`/`_scroll`/`highlight`、16 种 `aggs` 含 `date_histogram`/`top_hits`/`filter`/`percentiles` 及未知聚合 `400` 校验）、`_reindex`、`_analyze`、`_delete_by_query` | `indices`、`search`、`request`、`seed_demo` | `restartService` 后校验 `wal.jsonl` / `snapshot.json` 恢复完整 |
| `mongo_smoke_test.go`<br>`TestSmokeMongo` | 真实 MongoDB TCP：`OP_QUERY` `isMaster`/`hello` 握手、`OP_COMPRESSED`（`snappy`/`zlib`/`zstd` 往返）、`OP_MSG` `ping`/`buildInfo`、`insert`（Section Kind 1 批量）、`find`（`$gt`/`$in`/`$regex`/`$expr`/`$mod`/排序/投影/分页、`batchSize: 0` + `getMore` + `killCursors`）、`update`（`$set`/`$inc`/`$push`/定位符 `$`/`$[]`/`$[id]`+`arrayFilters`/`$pullAll`/upsert/pipeline）、`delete`、`createIndexes` 唯一冲突 `E11000` 与 TTL 后台过期、`renameCollection`、`explain`（`IXSCAN`/`COLLSCAN`）、`aggregate`（`$match`/`$group`/`$sort`/`$facet`/`$bucket`/`$lookup` 子管道/`$unionWith`/`$replaceRoot`/`$sample`/`$out`/`$merge`） | `databases`、`collections`、`find`、`seed_demo` | `restartService` 后校验 `mongo.wal` / `mongo.snap` 文档与索引恢复 |
| `s3_smoke_test.go`<br>`TestSmokeS3` | 真实 S3 HTTP XML：Bucket `PUT`/`HEAD`/`GET`/`DELETE`、Object `Put`/`Get`/`Head`/`Delete`、附加校验和（`CRC32`/`SHA256` 正常与 `400 BadDigest`）、Object Tagging（`?tagging` 与 `x-amz-tagging-count`）、单段与多段 `Range`（`206`/`multipart/byteranges`）、条件请求（`If-None-Match` / `If-Modified-Since` `304`）、`CopyObject`、`ListObjectsV2`（prefix + delimiter）、批量 `DeleteObjects`、Multipart 完整流程与复合 ETag、AWS SigV4 Header 验签、预签名 GET URL、浏览器预签名 `POST` 表单上传、Object Versioning（`?versioning`/多版本/`DeleteMarker`/`?versions`） | `buckets`、`list_objects`、`put_object`、`presign`、`seed_demo` | `restartService` 后校验对象实体文件与元数据日志恢复 |
| `mqtt_smoke_test.go`<br>`TestSmokeMQTT` | 真实 MQTT TCP 与 WebSocket：v3.1.1 & v5.0 `CONNECT`/`CONNACK`、`SUBSCRIBE`（`+`/`#` 通配符与 `$share/` 共享订阅）、`PUBLISH` QoS 0/1/2 完整握手、Retained 消息、异常断连 LWT 与 v5 `WillDelayInterval` 延迟遗嘱、持久会话离线入队与 v5 `ReceiveMaximum` 窗口流控、RFC 6455 `/mqtt` WebSocket 升级与收发 | `publish`、`messages`、`retained`、`clients`、`seed_demo` | `restartService` 后校验 `retained.json` 保留消息及 `sessions.json` 持久会话/订阅/离线队列恢复 |
| `smtp_smoke_test.go`<br>`TestSmokeSMTP` | 真实 SMTP/ESMTP TCP：`net/smtp.SendMail` 与原始 TCP 多段 MIME（HTML + 纯文本 + RFC 2047 UTF-8 主题 + 附件）、`503` 命令顺序校验、`AUTH PLAIN`/`LOGIN` 鉴权强制（`530`/`535`）与 OTP 验证码提取 | `messages`、`get`、`attachment`、`send_test`、`mark_read`、`delete`、`seed_demo`、`stats` | `restartService` 后校验 `<DataDir>/messages/*.eml` 与 `index.jsonl` 邮件及附件恢复 |
| `rabbitmq_smoke_test.go`<br>`TestSmokeRabbitMQ` | 真实 AMQP 0-9-1 TCP：`Connection.Start`/`Tune`/`Open` 与 `403 ACCESS_REFUSED` 鉴权拒绝、`direct`/`fanout`/`topic` 路由、`Basic.Consume` + `Basic.Qos` 预取、`Ack`/`Nack`（`requeue` 与死信队列 DLX）、`Confirm.Select` 发布确认 | `overview`、`exchanges`、`queues`、`bindings`、`publish`、`peek`、`seed_demo` | `restartService` 后校验 `topology.json` 与 `messages.wal`/`messages.snap` 队列拓扑和持久化消息恢复 |
| `nats_smoke_test.go`<br>`TestSmokeNATS` | 真实 Core NATS TCP：`INFO`/`CONNECT` 与 `auth_token`/`user`/`pass` 认证、`*`/`>` 通配符、Queue Group 负载均衡、`echo:false`、`UNSUB max_msgs`、`HPUB`/`HMSG` 头传递与非 Header 订阅者降级、Request-Reply 与 `503 No Responders` | `messages`、`publish`、`request`、`subscriptions`、`clients`、`kick_client`、`seed_demo` | `restartService` 后校验 `history.jsonl` 历史消息恢复 |
| `otlp_smoke_test.go`<br>`TestSmokeOTLP` | 真实 OTLP/HTTP：`/health` 与 `/`、JSON + gzip 与手写 Protobuf v1 摄入 `/v1/traces`/`/v1/metrics`/`/v1/logs`、MidBox 自监控（`midbox.*` 宿主与服务指标、控制台 HTTP 与生命周期 Trace/Log，且验证重复查 OTLP 与 `/api/health` 无反馈死循环） | `summary`、`traces`、`trace`（Waterfall 深度）、`metrics`、`logs`、`seed_demo` | `restartService` 后校验 `traces.jsonl`/`metrics.jsonl`/`logs.jsonl` 遥测数据恢复 |
| `postgres_smoke_test.go`<br>`TestSmokePostgres` | 真实 PG Wire v3 TCP/TLS：同端口 `SSLRequest` TLS 与明文连接、DDL/DML/JSONB 查询、事务 `ROLLBACK`/`COMMIT` 语义、唯一约束冲突标准错误（SQLSTATE `23505`） | `overview`、`databases`、`tables`、`table.schema`（列与外键）、`table.rows`（排序过滤）、`query`、`seed`，以及完整 CoW 快照链路（`clean` 基线 -> `snapshots.create` -> 破坏性 `DROP TABLE` -> `snapshots.apply` 100% 恢复与 `_last` 自动备份 -> `snapshots.delete`） | `restartService` 后校验 PGDATA 写入记录与已保存快照均完整保留 |

## 扩展新中间件的准入清单

未来接入新中间件（如 MySQL、Vector DB / Qdrant 等）时，合并代码前须完成以下同步项：

1. **注册到公共 Harness**：在 `test/smoke/harness_test.go` 的 `buildSmokeRegistry()` 中注册新服务工厂，并同步更新 `TestSmokeConsole` 中 `/api/catalog` 预期数量。
2. **新增独立冒烟测试文件**：创建 `test/smoke/<svc>_smoke_test.go`，导出 `TestSmoke<Name>(t *testing.T)`，坚持**纯 Go 标准库 + 真实网络协议套接字**，覆盖三类子测试：
   - `protocol/*`：握手/认证、核心读写与查询路径、至少一个典型错误码；
   - `inspector/*`：控制台工作台依赖的核心 `Inspect` 动作与示例数据注入；
   - `persistence/restart`：写入数据 -> `restartService` -> 验证落盘恢复。
3. **验证速度与稳定性**：执行 `make smoke`、`go test -race -count=2 ./test/smoke/...` 与 `go vet ./...`，确保全量冒烟在 10 秒内通过且无竞态或偶发失败。
4. **同步兼容边界文档**：
   - 更新 [`docs/compatibility.md`](./compatibility.md) 的全局横向速览表，并按统一结构（默认地址 / 配置参数 / 控制台工作台 + 与官方组件横向对比表）补充该中间件章节；
   - 更新本文档的套件覆盖表与 [`README.md`](../README.md) 的内置中间件摘要表。
