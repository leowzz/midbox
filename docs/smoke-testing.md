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
| `redis_smoke_test.go`<br>`TestSmokeRedis` | 真实 RESP2 TCP：`PING`、String（`SET`/`GET`/`MSET`/`MGET`/`INCR`/`EXPIRE`/`TTL`）、Hash（`HSET`/`HGETALL`）、List（`LPUSH`/`LRANGE`）、Set（`SADD`/`SMEMBERS`）、ZSet（`ZADD`/`ZRANGE WITHSCORES`/`ZREMRANGEBYSCORE`）、`MULTI`/`EXEC`、`PUBLISH`/`SUBSCRIBE`、`SELECT`、Lua 脚本（`SCRIPT LOAD`/`EXISTS`/`FLUSH`、`EVALSHA` 分布式锁、`EVAL` + `cjson` 滑动窗口限流、`EVAL_RO` 只读限制） | `keys`、`get`、`exec`、`demo` | `restartService` 后校验 `appendonly.aof` 重放数据完整 |
| `kafka_smoke_test.go`<br>`TestSmokeKafka` | 真实 Kafka Wire TCP：`ApiVersions` v3、`CreateTopics`、`Metadata`、`Produce`（RecordBatch v2 + gzip）、`Fetch`（`min_bytes=0` 与长轮询写入唤醒）、`ListOffsets`、Consumer Group 全流程（`FindCoordinator` -> `JoinGroup` -> `SyncGroup` -> `Heartbeat` -> `OffsetCommit` -> `OffsetFetch` -> `LeaveGroup`）、`DeleteTopics` | `topics`、`produce`、`messages`、`groups`、`seed_demo` | `restartService` 后校验分段日志消息与已提交 Offset 保留 |
| `es_smoke_test.go`<br>`TestSmokeES` | 真实 ES HTTP JSON：`GET /`（含 `X-Elastic-Product: Elasticsearch`）、`/_cluster/health`、`/_cat/indices?format=json`、`PUT /{index}` + `_mapping`、`_doc` CRUD / `_update` / NDJSON `_bulk` / `_mget`、`_search`（中英文 BM25、`bool`/`range`/`wildcard`/`sort`/`highlight`/`aggs`）、`_delete_by_query` | `indices`、`search`、`request`、`seed_demo` | `restartService` 后校验 `wal.jsonl` / `snapshot.json` 恢复完整 |
| `mongo_smoke_test.go`<br>`TestSmokeMongo` | 真实 MongoDB TCP：`OP_QUERY` `isMaster`/`hello` 握手、`OP_MSG` `ping`/`buildInfo`、`insert`（Section Kind 1 批量）、`find`（`$gt`/`$in`/`$regex`/排序/投影/分页、`batchSize: 0` + `getMore` + `killCursors`）、`update`（`$set`/`$inc`/`$push`/upsert/pipeline）、`delete`、`createIndexes` 唯一冲突 `E11000`、`aggregate`（`$match`/`$group`/`$sort`） | `databases`、`collections`、`find`、`seed_demo` | `restartService` 后校验 `mongo.wal` / `mongo.snap` 文档与索引恢复 |
| `s3_smoke_test.go`<br>`TestSmokeS3` | 真实 S3 HTTP XML：Bucket `PUT`/`HEAD`/`GET`/`DELETE`、Object `Put`/`Get`/`Head`/`Delete`、`Range` 206 与 `If-None-Match` 304、`CopyObject`、`ListObjectsV2`（prefix + delimiter）、批量 `DeleteObjects`、Multipart 完整流程与复合 ETag、AWS SigV4 Header 验签与预签名 GET URL | `buckets`、`list_objects`、`put_object`、`presign`、`seed_demo` | `restartService` 后校验对象实体文件与元数据日志恢复 |
| `mqtt_smoke_test.go`<br>`TestSmokeMQTT` | 真实 MQTT TCP 与 WebSocket：v3.1.1 & v5.0 `CONNECT`/`CONNACK`、`SUBSCRIBE`（`+`/`#` 通配符与 `$share/` 共享订阅）、`PUBLISH` QoS 0/1/2 完整握手、Retained 消息、异常断连 LWT、持久会话离线入队、RFC 6455 `/mqtt` WebSocket 升级与收发 | `publish`、`messages`、`retained`、`clients`、`seed_demo` | `restartService` 后校验 `retained.json` 保留消息恢复 |

## 扩展新中间件的准入清单

未来接入新中间件（如 MySQL、PostgreSQL、Vector DB / Qdrant 等）时，合并代码前须完成以下同步项：

1. **注册到公共 Harness**：在 `test/smoke/harness_test.go` 的 `buildSmokeRegistry()` 中注册新服务工厂，并同步更新 `TestSmokeConsole` 中 `/api/catalog` 预期数量。
2. **新增独立冒烟测试文件**：创建 `test/smoke/<svc>_smoke_test.go`，导出 `TestSmoke<Name>(t *testing.T)`，坚持**纯 Go 标准库 + 真实网络协议套接字**，覆盖三类子测试：
   - `protocol/*`：握手/认证、核心读写与查询路径、至少一个典型错误码；
   - `inspector/*`：控制台工作台依赖的核心 `Inspect` 动作与示例数据注入；
   - `persistence/restart`：写入数据 -> `restartService` -> 验证落盘恢复。
3. **验证速度与稳定性**：执行 `make smoke`、`go test -race -count=2 ./test/smoke/...` 与 `go vet ./...`，确保全量冒烟在 10 秒内通过且无竞态或偶发失败。
4. **同步兼容边界文档**：
   - 更新 [`docs/compatibility.md`](./compatibility.md) 的一览对比表，并按统一三段结构（基本规格与配置项 / 已实现功能 / 当前不支持与已知边界）补充该中间件章节；
   - 更新本文档的套件覆盖表与 [`README.md`](../README.md) 的内置中间件摘要表。
