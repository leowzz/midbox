# MidBox 中间件功能与兼容边界清单

本文档基于 MidBox 当前源码核对整理，逐项说明 6 款内置中间件的**基本规格、已实现能力、控制台工作台能力**以及**当前不支持的特性与调用边界**，便于在本地开发、CI 集成测试与轻量单机场景下准确评估兼容性。

## 一览对比表

| Type | 中间件 | 默认端口 | 协议版本 | 存储引擎 | 持久化机制 | 推荐官方客户端 / CLI | 控制台工作台 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `redis` | Redis | `:6379` | RESP2（含 Inline / Pipeline） | 内存数据结构 + 索引跳表（SkipList）ZSet | `appendonly.aof` 顺序追加 + `BGREWRITEAOF` 原子重写 | `redis-cli`、`go-redis`、`redis-py`、`ioredis` | `redis`（Keys / Runtime / 底部 CLI） |
| `kafka` | Kafka | `:9092` | Kafka Wire（17 个 API Key，支持 KIP-482 灵活编码） | 分段顺序追加日志 + 4 KB 稀疏偏移索引 | `topics/<topic>/<part>/*.log/.index` + `metadata.json` + `offsets.json` | `kcat`、`franz-go`、`kafka-go`、`kafkajs`、`confluent-kafka` | `stream`（Topics & Stream / Consumer Groups / Quick Start） |
| `es` | Elasticsearch | `:9200` | ES 8.14.0 兼容 HTTP JSON REST（带 `X-Elastic-Product: Elasticsearch`） | 内存倒排索引 + BM25（`k1=1.2`, `b=0.75`） | `snapshot.json` + `wal.jsonl`（满 4 MiB 或 5,000 次写入自动压缩） | `curl`、`go-elasticsearch` v8、`elasticsearch-py` v8、`@elastic/elasticsearch` | `search`（Dev Console / Indices / Quick Start） |
| `mongo` | MongoDB | `:27017` | `OP_MSG`（2013）+ 握手用 `OP_QUERY`/`OP_REPLY`（报 7.0.14 / wire 21） | 内存文档存储 + `_id` / 二级哈希索引 | `mongo.wal` 二进制 BSON WAL（CRC32）+ `mongo.snap` 原子快照 | `mongosh`、`mongo-go-driver`、`pymongo`、`mongodb`（Node.js） | `document`（Collections / Query & Pipeline / Quick Start） |
| `s3` | S3 Storage | `:9000` | S3 HTTP XML（Path-Style 与 Virtual-Hosted-Style） | 本地流式文件实体 + 内存元数据索引 | `blobs/<bucket>/<sha256(key)>` + `meta/bucket-*.jsonl` + `meta/buckets.json` | `aws s3` / `aws s3api`、`aws-sdk-go-v2`、`boto3`、`minio-go` | `storage`（Objects / Buckets / Quick Start） |
| `mqtt` | MQTT Broker | `:1883` | MQTT v3.1.1 & v5.0（同端口自动识别 TCP 与 RFC 6455 WebSocket `/mqtt`） | Topic Trie 路由树 + 内存会话与环形缓冲区 | `retained.json` 原子持久化 Retained 消息（会话与离线队列仅内存） | `mosquitto_pub/sub`、`mqttx`、`paho.mqtt`、`mqtt.js` | `pubsub`（Live Stream / Retained / Clients & Subs / Quick Start） |

---

## 全局通用边界

以下限制适用于 MidBox 内置的全部 6 款中间件：

- **单进程单节点**：不做分布式集群、主从复制、分片路由、Raft/KRaft 选举或跨节点高可用；高可用线上环境请切回对应官方组件。
- **无内置 TLS / mTLS**：全部监听器均使用明文 TCP/HTTP/WS（默认绑定 `127.0.0.1`），如需对外暴露请前置反向代理终结 TLS。
- **无细粒度多租户 RBAC / ACL**：各引擎最多提供轻量级单组凭据校验（见各节配置项），不做多用户角色权限体系。
- **定位边界**：面向本地开发联调、CI 集成测试（无 Docker / 百毫秒冷启动）与可控规模的单机轻量负载；所有数据集中在单个工作空间目录下，拷贝目录即可完整备份。

---

## 1. Redis（`redis`）

### 基本规格与配置项

- **默认监听**：`127.0.0.1:6379`（纯 TCP）。
- **存储引擎**：内存 KV + 索引跳表（SkipList）ZSet + 惰性/定时过期（每 200 ms 每库采样最多 64 个键）。
- **配置参数（`Options`）**：
  - `aof`（`bool`，默认 `true`）：是否开启 `appendonly.aof` 顺序日志持久化。
  - `fsync`（`select`，默认 `everysec`，可选 `everysec` / `always` / `no`）：AOF 刷盘策略。
  - `databases`（`int`，默认 `16`，有效范围 `1-128`）：逻辑数据库数量（`SELECT 0..N-1`）。
  - `password`（`string`，默认 `""`）：可选 `AUTH` 密码，留空则无需认证。
  - `lua_time_limit_ms`（`int`，默认 `5000`）：单次 Lua 脚本（`EVAL` / `EVALSHA`）最大执行超时（毫秒），防止死循环阻塞服务。
- **推荐客户端**：`redis-cli`、`github.com/redis/go-redis`、`redis-py`、`ioredis`（注意关闭强制 RESP3 或接受服务端回退 RESP2）。

### 已实现功能

- **协议与连接**：
  - 完整 RESP2 帧编解码、Inline 文本命令与 TCP Pipeline 批量收发；单条 Bulk String 上限 512 MiB，单命令参数上限 1,000,000。
  - `HELLO` 握手返回 RESP2 扁平数组（`server: midbox-redis`、`version: 7.2.0`、`proto: 2`、`mode: standalone`，并支持携带 `AUTH` 子句）。
  - 连接与服务命令：`PING`、`ECHO`、`QUIT`、`AUTH`（支持 `AUTH <pass>` 与 `AUTH <user> <pass>`，校验密码并忽略用户名）、`HELLO`、`SELECT`、`CLIENT`（`SETNAME` / `GETNAME` / `ID` / `SETINFO`）、`INFO`、`TIME`、`DBSIZE`、`FLUSHDB`、`FLUSHALL`、`COMMAND`（返回空数组）、`CONFIG`（`CONFIG GET` 返回空数组，其余返回 `OK`）、`BGREWRITEAOF` / `SAVE`（触发原子 AOF 重写）。
- **Key 与 TTL**：`DEL`、`UNLINK`、`EXISTS`、`TYPE`、`KEYS`（支持 `*` / `?` / `[abc]` / `[^a]` / `\x` Glob）、`SCAN`（支持 `MATCH` / `COUNT` / `TYPE`）、`EXPIRE`、`PEXPIRE`、`EXPIREAT`、`PEXPIREAT`、`TTL`、`PTTL`、`PERSIST`、`RENAME`、`RENAMENX`。
- **String**：`SET`（支持 `NX` / `XX` / `EX` / `PX` / `EXAT` / `PXAT` / `KEEPTTL` / `GET`）、`GET`、`SETEX`、`PSETEX`、`SETNX`、`MSET`、`MGET`、`INCR`、`DECR`、`INCRBY`、`DECRBY`、`INCRBYFLOAT`、`APPEND`、`STRLEN`、`GETSET`、`GETDEL`、`GETRANGE`。
- **Hash**：`HSET`、`HMSET`、`HSETNX`、`HGET`、`HMGET`、`HGETALL`、`HDEL`、`HEXISTS`、`HLEN`、`HKEYS`、`HVALS`、`HINCRBY`、`HINCRBYFLOAT`、`HSCAN`。
- **List**：`LPUSH`、`RPUSH`、`LPOP`（支持 `count`）、`RPOP`（支持 `count`）、`LLEN`、`LRANGE`、`LINDEX`、`LSET`、`LREM`、`LTRIM`。
- **Set**：`SADD`、`SREM`、`SMEMBERS`、`SISMEMBER`、`SCARD`、`SPOP`（支持 `count`）、`SRANDMEMBER`（支持正/负 `count`）、`SINTER`、`SUNION`、`SDIFF`、`SSCAN`。
- **Sorted Set（SkipList）**：`ZADD`（支持 `NX` / `XX` / `GT` / `LT` / `CH`）、`ZREM`、`ZSCORE`、`ZINCRBY`、`ZCARD`、`ZCOUNT`（支持 `(` 开区间与 `-inf`/`+inf`）、`ZRANK`、`ZREVRANK`、`ZRANGE`（支持 `WITHSCORES` / `REV`）、`ZREVRANGE`（支持 `WITHSCORES`）、`ZRANGEBYSCORE`（支持 `WITHSCORES` / `LIMIT`）、`ZREMRANGEBYSCORE`、`ZSCAN`。
- **Lua 5.1 脚本（纯 Go `gopher-lua`，零 CGO）**：
  - 核心命令：`EVAL`、`EVALSHA`、`EVAL_RO`、`EVALSHA_RO`（只读脚本禁止写命令）、`SCRIPT LOAD`、`SCRIPT EXISTS`、`SCRIPT FLUSH [SYNC|ASYNC]`、`SCRIPT KILL`（可打断运行中的只读死循环脚本，已写数据时返回 `UNKILLABLE`）。
  - 执行语义与安全：脚本执行期独占原子锁；预编译字节码缓存 + `sync.Pool` 隔离环境（每次调用独立 `KEYS` / `ARGV`，无全局变量泄漏）；禁用 `os` / `io` / `dofile` / `loadfile` / `require` 并受 `lua_time_limit_ms` 超时保护。
  - 内置库与桥接：`redis.call`、`redis.pcall`、`redis.status_reply`、`redis.error_reply`、`redis.sha1hex`、`redis.log`、`redis.replicate_commands`、`redis.set_repl`；内置 `cjson`（`encode` / `decode` / `null`）与 `bit`（LuaBitOp 全部位运算函数）。
  - 持久化：采用 Effects Replication，脚本中实际生效的写命令自动记录到 `appendonly.aof`，重启重放无需重新执行 Lua VM。
- **Pub/Sub 与事务**：
  - `PUBLISH`、`SUBSCRIBE`、`UNSUBSCRIBE`、`PUBSUB CHANNELS`、`PUBSUB NUMSUB`（单订阅者发送缓冲区为 256 条，满载时丢弃新消息以保护发布吞吐）。
  - `MULTI`、`EXEC`、`DISCARD`（连接级命令排队并按序执行）。
- **持久化**：原生 RESP2 格式 `appendonly.aof` 追加写入，启动重放时自动容忍尾部截断；支持原子 `BGREWRITEAOF` 快照压缩。
- **控制台工作台（`redis`）**：支持切换逻辑库（DB 0..N-1）、按模式浏览与查看各类数据结构详情、新增/编辑/删除 String 键、一键写入示例数据（`demo`）、手动触发 AOF 压缩（`rewrite`）以及底部交互式 Redis CLI（`exec`）。

### 当前不支持 / 已知边界

- **协议限制**：不支持 RESP3 原生帧类型（`HELLO 3` 仍返回 `proto: 2`）。
- **未实现的数据类型与高阶命令**：
  - **Redis 7 Functions 与低频 Lua 扩展**：不支持 `FUNCTION` / `FCALL` / `FCALL_RO`、`SCRIPT DEBUG`、以及 Lua 内置 `cmsgpack` / `struct` 扩展库。
  - **阻塞命令**：`BLPOP`、`BRPOP`、`BLMOVE`、`BZPOPMIN`、`BZPOPMAX` 等。
  - **扩展数据结构**：Streams（`XADD`/`XREAD`/`XREADGROUP`/`XGROUP`）、Bitmaps（`SETBIT`/`GETBIT`/`BITCOUNT`）、HyperLogLog（`PFADD`/`PFCOUNT`）、Geo（`GEOADD`/`GEORADIUS`）、RedisJSON / RediSearch / Bloom 等模块命令。
  - **模式与分片订阅**：`PSUBSCRIBE`、`PUNSUBSCRIBE`、`PUBSUB NUMPAT`、`SSUBSCRIBE`。
  - **事务隔离边界**：不支持 `WATCH` / `UNWATCH` 乐观锁；`EXEC` 逐条执行队列命令，不持有覆盖整个事务批次的全局独占锁。
  - **其他未实现命令**：`MSETNX`、`SETRANGE`、`SORT`、`ZREVRANGEBYSCORE`、`ZRANGEBYLEX`、`ZREMRANGEBYRANK`、`ZINTERSTORE`/`ZUNIONSTORE`、`SINTERSTORE`/`SUNIONSTORE`/`SDIFFSTORE`、`ACL`、`MONITOR`、`SLOWLOG`、`WAIT`、`CLUSTER`、`SENTINEL`、`REPLICAOF`、`DUMP`/`RESTORE`。
- **内存与快照限制**：不支持 RDB 二进制快照（`dump.rdb` / `BGSAVE`），不支持 `maxmemory` 上限与 LRU/LFU 淘汰策略。
- **未支持调用的返回行为**：调用未实现命令时返回标准 RESP2 错误 `-ERR unknown command '<cmd>'`；`PUBSUB` 未知子命令返回 `-ERR unknown subcommand '<subcmd>'`；类型冲突返回 `-WRONGTYPE Operation against a key holding the wrong kind of value`。

---

## 2. Kafka（`kafka`）

### 基本规格与配置项

- **默认监听**：`127.0.0.1:9092`（纯 TCP，单帧上限 64 MiB）。
- **存储引擎**：分区级分段顺序追加日志（单段默认上限 16 MiB，按 `retention_mb / 4` 动态收敛且不小于 256 KiB）+ 每 4 KiB 稀疏偏移索引（O(log N) 二分定位）+ CRC32C 记录校验。
- **配置参数（`Options`）**：
  - `num_partitions`（`int`，默认 `3`，有效范围 `1-256`）：新建 Topic 的默认分区数。
  - `auto_create_topics`（`bool`，默认 `true`）：收到 `Metadata` 或 `Produce` 时是否自动创建不存在的 Topic。
  - `retention_mb`（`int`，默认 `256`）：全部日志总大小预算（MB），超限时优先删除最旧的已封存日志段。
  - `fsync`（`select`，默认 `everysec`，可选 `none` / `everysec` / `always`）：分段刷盘策略。
- **推荐客户端**：`kcat`、`github.com/twmb/franz-go`、`github.com/segmentio/kafka-go`、`kafkajs`、`confluent-kafka-python`（启用 `none` 或 `gzip` 压缩，关闭 SASL/TLS）。

### 已实现功能

- **支持的 17 个 Kafka Wire API 与版本范围**（均兼容非灵活编码与标注版本起的 KIP-482 Flexible 编码）：
  - `ApiVersions`（Key 18，v0-v3，flex >= 3；客户端发送 > v3 时按 KIP-511 返回 `UNSUPPORTED_VERSION` 与支持范围以平滑降级）
  - `Metadata`（Key 3，v0-v9，flex >= 9）
  - `Produce`（Key 0，v0-v9，flex >= 9；支持 `acks=0` 无响应直写）
  - `Fetch`（Key 1，v0-v11；支持 `min_bytes <= 0` 立即返回及 `max_wait_ms` 长轮询，上限 30 秒，新消息追加即时唤醒）
  - `ListOffsets`（Key 2，v0-v5；支持 Earliest `-2`、Latest `-1` 与按时间戳查找偏移）
  - `FindCoordinator`（Key 10，v0-v3，flex >= 3）
  - `JoinGroup`（Key 11，v0-v7，flex >= 6）
  - `SyncGroup`（Key 14，v0-v5，flex >= 4；支持 Leader 下发分区分配方案与 Follower 等待同步）
  - `Heartbeat`（Key 12，v0-v4，flex >= 4；后台每 5 秒清理超时会话成员）
  - `LeaveGroup`（Key 13，v0-v4，flex >= 4）
  - `OffsetCommit`（Key 8，v0-v8，flex >= 8）
  - `OffsetFetch`（Key 9，v0-v7，flex >= 6）
  - `DescribeGroups`（Key 15，v0-v5，flex >= 5）
  - `ListGroups`（Key 16，v0-v4，flex >= 3，支持 v4 状态过滤）
  - `CreateTopics`（Key 19，v0-v5，flex >= 5，支持 `validate_only`）
  - `DeleteTopics`（Key 20，v0-v5，flex >= 4）
  - `InitProducerId`（Key 22，v0-v4，flex >= 2；单调分配 Producer ID，兼容默认开启幂等参数的现代客户端）
- **消息格式与压缩**：
  - 写入解码支持 `RecordBatch v2`（magic 2，CRC32C 校验，支持 Record Headers、Key、Value、Timestamp）与旧版 `MessageSet v0/v1`（CRC32 IEEE）；读取按 `Fetch` 版本编码为 `RecordBatch v2`（v4+）或 `MessageSet v0/v1`（v0-v3），输出为未压缩帧。
  - 写入压缩算法支持 `none`（0）与 `gzip`（1）。
  - 控制台/默认分区路由使用 Kafka 标准 `murmur2(key) & 0x7fffffff`（空 Key 时轮询）。
- **持久化**：
  - 分区数据落盘在 `topics/<topic>/<partition>/<20位baseOffset>.log` 与 `.index`，崩溃重启时校验 CRC32C 并自动截断残缺尾部。
  - Topic 元数据与 ProducerID 序列原子写入 `metadata.json`，Consumer Group 已提交偏移量原子写入 `offsets.json`。
- **控制台工作台（`stream`）**：
  - **Topics & Stream**：创建/删除 Topic、按分区与位置（Latest / Earliest / 指定 Offset）浏览消息流及 Headers、在线生产测试消息、一键写入示例 Topic 与消费组（`seed_demo`）。
  - **Consumer Groups**：查看消费组状态、活跃成员、各分区 Committed Offset / Log End Offset 与 Lag，支持将指定分区偏移量重置到 Earliest / Latest / 自定义 Offset。
  - **Quick Start / Runtime**：提供 `kcat` / SDK 连接示例与运行指标。

### 当前不支持 / 已知边界

- **压缩算法**：不支持 `Snappy`（2）、`LZ4`（3）、`Zstd`（4）；客户端使用这些压缩写入时返回标准 Kafka 错误码 `76`（`UNSUPPORTED_COMPRESSION_TYPE`）。
- **事务与严格幂等去重**：不支持 Kafka 事务 API（`AddPartitionsToTxn`、`AddOffsetsToTxn`、`EndTxn`、`TxnOffsetCommit`）与 `read_committed` 隔离级别；`InitProducerId` 仅分配递增 ID，不做序列号级重复写入去重（`transactional_id` 与 `isolation_level` 字段会被解析并忽略）。
- **认证与安全**：不支持 SASL（PLAIN / SCRAM / OAUTHBEARER / GSSAPI）、ACL 与 TLS。
- **管理与高阶协议**：不支持 `CreatePartitions`、`DescribeConfigs`、`AlterConfigs`、`IncrementalAlterConfigs`、`DeleteRecords`、`DeleteGroups`、`DescribeCluster`、KIP-848 新消费组协议（`ConsumerGroupHeartbeat`）、增量 Fetch Session（KIP-227 固定返回 `session_id=0` 全量拉取）。
- **日志策略**：不支持 Log Compaction（`cleanup.policy=compact`）与按时间保留（`retention.ms`），仅支持按总容量 `retention_mb` 淘汰旧分段；单节点固定 `replication_factor=1`。
- **未支持调用的返回行为**：收到不支持的 API Key 时，服务端记录错误并直接关闭该 TCP 连接（标准客户端会先通过 `ApiVersions` 探测支持清单，避免下发未支持的 API Key）。

---

## 3. Elasticsearch（`es`）

### 基本规格与配置项

- **默认监听**：`127.0.0.1:9200`（HTTP/1.1 JSON REST，全响应携带 `X-Elastic-Product: Elasticsearch`，对外声明版本 `8.14.0` / Lucene `9.10.0`）。
- **存储引擎**：内存倒排索引 + Keyword/Numeric 索引 + BM25 相关性打分（`k1=1.2`, `b=0.75`）+ `snapshot.json` 与 `wal.jsonl`。
- **配置参数（`Options`）**：
  - `cluster_name`（`string`，默认 `midbox-es`）：`/` 与 `/_cluster/health` 报告的集群名。
  - `auto_create_index`（`bool`，默认 `true`）：写入文档到不存在的索引时是否自动创建索引。
  - `default_size`（`int`，默认 `10`，有效范围 `1-10000`）：`_search` 省略 `size` 时的默认返回条数。
  - `fsync`（`select`，默认 `everysec`，可选 `everysec` / `always` / `no`）：WAL 刷盘策略。
- **推荐客户端**：`curl`、`github.com/elastic/go-elasticsearch/v8`、`elasticsearch`（Python v8）、`@elastic/elasticsearch`（JS v8）。

### 已实现功能

- **REST 端点清单**：
  - 集群与 `_cat`：`GET`/`HEAD /`、`GET /_cluster/health[/{index}]`、`GET /_cat/indices[/{index}]`（支持 `?v` 与 `?format=json` / `Accept: application/json`）、`GET /_cat/health`。
  - 索引 / Mapping / Alias：`PUT /{index}`（可携带 `settings`/`mappings`/`aliases`）、`DELETE /{index}`（支持通配符）、`HEAD /{index}`、`GET /{index}`、`GET /_mapping` 与 `GET /{index}/_mapping`（兼容 `_mappings`）、`PUT`/`POST /{index}/_mapping`、`GET /_settings` 与 `GET /{index}/_settings`、`GET /_aliases` 与 `GET /{index}/_aliases`、`POST /_aliases`（`actions` 增删别名）、`GET`/`POST /_refresh` 与 `/{index}/_refresh`（写入实时可见，直接返回成功）。
  - 文档 CRUD 与批处理：`POST /{index}/_doc`（自动生成 ID）、`PUT`/`POST /{index}/_doc/{id}`（支持 `?op_type=create`）、`PUT`/`POST /{index}/_create/{id}`、`GET`/`HEAD`/`DELETE /{index}/_doc/{id}`、`GET /{index}/_source/{id}`、`POST /{index}/_update/{id}`（支持 `doc` 局部合并与 `doc_as_upsert`）、`POST`/`PUT /_bulk` 与 `/{index}/_bulk`（NDJSON 支持 `index`/`create`/`update`/`delete`，请求体上限 64 MiB、单行上限 16 MiB）、`GET`/`POST /_mget` 与 `/{index}/_mget`。
  - 检索与计数：`GET`/`POST /_search` 与 `/{index}/_search`（兼容 URL 参数 `?q=`、`?size=`、`?from=`、`?sort=`、`?_source=`）、`GET`/`POST /_count` 与 `/{index}/_count`、`POST /{index}/_delete_by_query`。
- **分词与动态 Mapping**：
  - 内置 Unicode + CJK 分词器：英文/数字按词元转小写（下划线 `_` 作为分词边界），中日韩字符（Han / Hiragana / Katakana / Hangul）索引时同时写入单字（unigram）与重叠二元组（bigram），查询长度为 2 及以上时以 bigram 匹配，兼顾单字召回、BM25 相关性与 `match_phrase` 精确短语顺序。
  - 动态字段类型推断：`text`（自动附带 `.keyword` 子字段，`ignore_above: 256`）、`keyword`、`long`、`double`、`boolean`、`date`（自动识别 ISO-8601 / RFC3339 常见格式）、`object`。
- **Query DSL（16 种查询子句）**：
  - `match_all`、`match_none`、`match`（支持 `operator: and/or`、`fuzziness: AUTO/0/1/2` Levenshtein 编辑距离、`boost`、`minimum_should_match`）、`match_phrase`（支持 `slop`、`boost`）、`multi_match`（支持 `best_fields`、`most_fields`、`cross_fields`、`phrase`、`phrase_prefix`、字段通配符与 `^boost`、`tie_breaker`）。
  - `term`、`terms`、`range`（数值与日期，支持简单日期运算 `now` / `now-7d` / `now+1h`）、`prefix`、`wildcard`（`*` / `?`）、`regexp`、`exists`、`ids`、`query_string`、`bool`（`must` / `should` / `filter` / `must_not` / `minimum_should_match`）、`constant_score`。
- **检索辅助能力**：`from`/`size` 分页、`sort`（`_score` / `_id` / `_doc` / 字段升降序）、`_source` 过滤（布尔/字符串/数组/`includes`/`excludes` 通配符）、`highlight`（`pre_tags`、`post_tags`、`fragment_size`、`number_of_fragments`、`fields`，自动合并相邻 CJK bigram 高亮区间）、`track_total_hits`。
- **Aggregations（9 种聚合，支持嵌套子聚合）**：
  - Bucket 聚合：`terms`（`size`、`order`、`missing`、子聚合）、`histogram`（`interval`、`min_doc_count`、子聚合）、`range`（`ranges`、子聚合）。
  - Metric 聚合：`avg`、`sum`、`min`、`max`、`stats`、`cardinality`（精确去重计数）。
- **持久化**：所有变更追加至 `wal.jsonl`（重启容忍尾部截断）；当 WAL 达到 4 MiB 或 5,000 次写入时自动触发原子压缩，写出 `snapshot.json` 并截断 WAL；也可在控制台手动触发 `compact`。
- **控制台工作台（`search`）**：
  - **Dev Console**：内置类 Kibana HTTP 请求工作台（直接代理到 ES Handler），支持表格/JSON/Raw 视图与常用模板。
  - **Indices**：创建/删除索引、写入/删除文档、查看抽样文档、Mapping 扁平字段表与索引设置。
  - **Quick Start / Runtime**：一键写入双语商品与日志示例（`seed_demo`）、手动 WAL 压缩（`compact`）与客户端示例。

### 当前不支持 / 已知边界

- **分词器定制**：不支持自定义 Analyzer / Tokenizer / Token Filter / Synonym / Stemmer，也不支持 IK、Kuromoji 等外部分词插件（Mapping 中的 `analyzer` 参数不会切换内置分词逻辑）。
- **未实现的 Query DSL**：不支持 `nested`、`has_child` / `has_parent`、`geo_distance` / `geo_bounding_box`、`knn` / `dense_vector` 向量检索、`script_score` / Painless 脚本、`function_score`、`percolate`、`span_*`、`more_like_this`、顶层 `fuzzy` 查询（请改用 `match` 的 `fuzziness` 参数）、`simple_query_string`。
- **未实现的聚合类型**：不支持 `date_histogram`、`percentiles`、`extended_stats`、`top_hits`、`composite`、`nested`、`filter` / `filters`、`date_range`、`bucket_script` 等 Pipeline 聚合。
- **未实现的端点与功能**：不支持 `_msearch`、`_scroll`、`_pit`（Point in Time）、`search_after`、`_update_by_query`、`_reindex`、`_analyze`、`_ilm`、`_ingest` Pipeline、`_snapshot`、`_security`（无 Basic Auth / API Key 校验）、`PUT /{index}/_settings` 动态改配置、Index Templates（`_index_template`）、`suggest` 自动补全，以及 `_update` 中的 Painless `script` 更新（仅支持 `doc` 对象）。
- **未支持调用的返回行为**：未支持路由返回 HTTP `404` 及标准 ES JSON 错误 `no_handler_found`；未支持 Query 子句返回 HTTP `400` `parsing_exception: unknown query [<name>]`；`_update` 缺少 `doc` 字段返回 HTTP `400` `action_request_validation_exception`；**注意**：`aggs` 中传入未支持的聚合类型当前会被静默忽略而非报错。

---

## 4. MongoDB（`mongo`）

### 基本规格与配置项

- **默认监听**：`127.0.0.1:27017`（纯 TCP）。
- **存储引擎**：内存有序 BSON 文档存储 + `_id` 哈希索引 + 单键/复合/多键（Multikey）二级等值哈希索引 + 二进制 BSON WAL / 快照。
- **配置参数（`Options`）**：
  - `default_db`（`string`，默认 `test`）：控制台及命令缺省数据库。
  - `fsync`（`select`，默认 `everysec`，可选 `everysec` / `always` / `no`）：`mongo.wal` 刷盘策略。
  - `max_bson_mb`（`int`，默认 `16`，有效范围 `1-128`）：向驱动声明的最大 BSON 文档大小（MB）；单帧上限为 `max_bson_mb * 3 MiB + 16 KiB`。
- **推荐客户端**：`mongosh`、`go.mongodb.org/mongo-driver`、`pymongo`、`mongodb`（Node.js）。连接串示例：`mongodb://127.0.0.1:27017/test`（直连单节点，无需认证与压缩）。

### 已实现功能

- **Wire 协议与 BSON**：
  - 支持 `OP_MSG`（opcode `2013`，含 Section Kind 0 Body、Section Kind 1 Document Sequence 批量载荷、`moreToCome` 标志及可选 CRC32C 校验位）与旧版握手 `OP_QUERY`（`2004` -> `OP_REPLY` `1`）。
  - 向驱动声明 `7.0.14-midbox`、`minWireVersion: 0`、`maxWireVersion: 21`、`isWritablePrimary: true`。
  - 完整编解码 17 种 BSON v1.1 类型：`Double`、`String`、`Document`（保留字段顺序）、`Array`、`Binary`、`Undefined`、`ObjectID`（自动生成 12 字节单调 ID）、`Boolean`、`DateTime`、`Null`、`Regex`、`Int32`、`Timestamp`、`Int64`、`Decimal128`、`MinKey`、`MaxKey`，并支持控制台 Extended JSON 互转。
- **已实现命令（31 个）**：
  - 握手与状态：`hello`、`isMaster`、`ping`、`buildInfo`、`getParameter`（返回 `featureCompatibilityVersion: 7.0`）、`hostInfo`、`whatsmyuri`、`endSessions`、`connectionStatus`、`getLog`、`serverStatus`。
  - 库与集合管理：`listDatabases`（支持 `nameOnly` / `filter`）、`listCollections`（支持 `nameOnly` / `filter`）、`create`、`drop`、`dropDatabase`、`collStats`、`dbStats`。
  - 文档 CRUD 与游标：`insert`（支持 `ordered`）、`find`（支持 `filter` / `projection` / `sort` / `skip` / `limit` 含负数单批 / `batchSize` 含 `0` / `singleBatch`）、`getMore`、`killCursors`（服务端游标空闲 10 分钟自动回收）、`update`（支持整文档替换、更新操作符及聚合管道更新，支持 `upsert` / `multi` / `ordered`）、`findAndModify`（支持 `query` / `sort` / `remove` / `update` 或管道 / `new` / `fields` / `upsert`）、`delete`（支持 `limit` / `ordered`）、`count`、`distinct`。
  - 聚合与索引：`aggregate`（支持 `cursor.batchSize`）、`createIndexes`（支持单键、复合键、数组多键与 `unique: true` 唯一约束，冲突返回标准 `E11000 DuplicateKey`）、`listIndexes`、`dropIndexes`。
- **查询过滤操作符**：
  - 逻辑：`$and`、`$or`、`$nor`、`$not`、`$comment`。
  - 比较：`$eq`、`$ne`、`$gt`、`$gte`、`$lt`、`$lte`、`$in`、`$nin`。
  - 元素与求值：`$exists`、`$type`（支持类型名与数字编号）、`$regex`（支持 `$options`: `i` / `m` / `s`）。
  - 数组与路径：`$size`、`$all`（支持内嵌 `$elemMatch`）、`$elemMatch`、点号嵌套字段与数组下标/元素遍历。
- **更新操作符**：`$set`、`$setOnInsert`、`$unset`、`$inc`、`$mul`、`$min`、`$max`、`$rename`、`$push`（支持 `$each` / `$position` / `$sort` / `$slice`）、`$addToSet`（支持 `$each`）、`$pull`、`$pop`、`$currentDate`（`date` / `timestamp`），以及整文档替换和聚合管道更新。
- **聚合管道（Aggregation Pipeline）**：
  - 13 个阶段（其中 `$set` 为 `$addFields` 别名）：`$match`、`$project`、`$addFields`、`$set`、`$unset`、`$sort`、`$skip`、`$limit`、`$count`、`$unwind`（支持 `path` / `preserveNullAndEmptyArrays` / `includeArrayIndex`）、`$group`、`$sortByCount`、`$lookup`（支持同库 `from` / `localField` / `foreignField` / `as`，基于哈希连接）。
  - 9 个 `$group` 累加器：`$sum`、`$avg`、`$min`、`$max`、`$push`、`$addToSet`、`$first`、`$last`、`$count`。
  - 表达式操作符：`$literal`、`$add`、`$subtract`、`$multiply`、`$divide`、`$concat`、`$toLower`、`$toUpper`、`$size`、`$ifNull`、`$cond`（数组与 `if/then/else` 两种写法）、`$eq` / `$ne` / `$gt` / `$gte` / `$lt` / `$lte`、字段引用 `$field` 与 `$$ROOT`。
- **持久化**：变更以 CRC32 校验的二进制 BSON 帧写入 `mongo.wal`（重启重放自动截断损坏尾部），支持原子写出 `mongo.snap` 快照并截断 WAL（可在控制台手动 `compact`）。
- **控制台工作台（`document`）**：
  - **Collections**：多库切换、创建/删除集合、浏览/新增/编辑/删除文档（卡片与表格双视图）、管理与创建唯一/普通索引。
  - **Query & Pipeline**：支持 `find` 与 `aggregate` 管道执行，结果支持 Table / JSON / Raw 三种视图，并支持原始命令调用（`command`）。
  - **Quick Start**：一键写入示例用户/订单/商品及索引（`seed_demo`）、手动 WAL 压缩（`compact`）与驱动连接示例。

### 当前不支持 / 已知边界

- **协议压缩与认证**：不支持 `OP_COMPRESSED`（opcode `2012`）线缆压缩；不支持 SCRAM-SHA-256 / `saslStart` / `saslContinue` / `authenticate` 用户认证与角色权限。
- **事务与流式能力**：不支持多文档 ACID 事务（`startTransaction` / `commitTransaction` / `abortTransaction`）、Change Streams（`$changeStream`）、Replica Set / Oplog / 分片集群与自定义 Read/Write Concern。
- **索引边界**：二级索引为内存等值哈希索引，**不支持** B-Tree 范围索引扫描（范围查询自动回退集合扫描）、TTL 过期索引（`expireAfterSeconds`）、全文文本索引（`$text`）、地理空间索引（`2dsphere` / `$geoNear`）、部分索引（`partialFilterExpression`）、稀疏索引、通配符索引与 Collation 排序规则。
- **未实现的高阶操作符与阶段**：
  - 查询/更新：`$expr`、`$where`、`$jsonSchema`、`$text`、`$geoWithin` / `$near`、`$mod`、`$bits*`、`$pullAll`、`$bit`、数组定位更新符（`$` / `$[]` / `$[<identifier>]` + `arrayFilters`）。
  - 聚合阶段：`$facet`、`$bucket` / `$bucketAuto`、`$graphLookup`、`$out`、`$merge`、`$unionWith`、`$replaceRoot`、`$sample`、`$redact`、以及 `$lookup` 的 `let` + 子 `pipeline` 写法。
  - 其他特性：GridFS、Capped Collection、Time-Series Collection、Views、`explain`、`renameCollection`、MongoDB 8.0 `bulkWrite` 顶层命令。
- **未支持调用的返回行为**：未支持命令返回 `{ok: 0, code: 59, codeName: "CommandNotFound", errmsg: "no such command: '<cmd>'"}`；未支持查询/更新操作符或聚合阶段返回 `{ok: 0, code: 2, codeName: "BadValue"}`；唯一索引冲突返回 `{ok: 0, code: 11000, codeName: "DuplicateKey"}`（批量写时位于 `writeErrors` 数组）；收到 `OP_COMPRESSED` 等未支持 opcode 会断开 TCP 连接。

---

## 5. S3 Storage（`s3`）

### 基本规格与配置项

- **默认监听**：`127.0.0.1:9000`（HTTP/1.1 XML）。
- **存储引擎**：本地流式文件实体（不将大对象整块读入内存，零缓冲流式写入临时文件后原子重命名）+ 内存元数据索引 + 每桶追加元数据日志。
- **配置参数（`Options`）**：
  - `access_key`（`string`，默认 `midbox`）：AWS SigV4 Access Key ID。
  - `secret_key`（`string`，默认 `midboxsecret`）：AWS SigV4 Secret Access Key。
  - `region`（`string`，默认 `us-east-1`）：`GetBucketLocation` 返回值与 SigV4 签名 Scope 区域。
  - `require_auth`（`bool`，默认 `false`）：开启后对所有请求校验 AWS SigV4 Header 签名或预签名 URL 参数。
- **推荐客户端**：`aws s3` / `aws s3api`（加 `--endpoint-url http://127.0.0.1:9000`）、`aws-sdk-go-v2`、`boto3`、`@aws-sdk/client-s3`、`minio-go`。

### 已实现功能

- **URL 路由**：同时支持 Path-Style（`http://127.0.0.1:9000/<bucket>/<key>`）与 Virtual-Hosted-Style（`<bucket>.localhost:9000`、`*.s3.*`、`*.<configuredHost>` 或匹配已有桶名子域）。
- **Service 与 Bucket API**：
  - `ListBuckets`（`GET /`）。
  - `CreateBucket`（`PUT /{bucket}`，校验标准 S3 桶名规范 3-63 字符）、`DeleteBucket`（`DELETE /{bucket}`，HTTP 协议要求空桶；控制台支持 `force` 强制删除）、`HeadBucket`（返回 `x-amz-bucket-region`）、`GetBucketLocation`（`?location`）。
  - `GetBucketCors` / `PutBucketCors` / `DeleteBucketCors`（`?cors`），并内置默认本地开发宽松 CORS 响应与 `OPTIONS` 预检处理（便于浏览器直连预签名 URL）。
- **Object 列表与批量删除**：
  - `ListObjects` v1（`marker`、`prefix`、`delimiter`、`max-keys`）与 `ListObjectsV2`（`list-type=2`、`continuation-token`、`start-after`、`prefix`、`delimiter`、`max-keys`），均支持 `CommonPrefixes` 目录分组。
  - `DeleteObjects`（`POST /{bucket}?delete`，支持 `Quiet` 模式）。
- **Object CRUD / Copy / Range / 条件请求**：
  - `PutObject`：流式写盘并实时计算 MD5 ETag，支持 `x-amz-meta-*` 自定义元数据、`x-amz-content-sha256` 载荷哈希校验及 `aws-chunked` 流式分块载荷解码。
  - `GetObject` / `HeadObject`：支持单段字节 `Range`（`206 Partial Content` / `416 InvalidRange`）、`If-Match`（`412`）、`If-None-Match`（`304`），以及查询参数响应头覆写（`response-content-type`、`response-content-disposition`、`response-cache-control`、`response-content-encoding`、`response-content-language`）。
  - `DeleteObject`（幂等返回 `204`）、`CopyObject`（`X-Amz-Copy-Source` 与 `X-Amz-Metadata-Directive: REPLACE`）。
- **Multipart 分片上传**：
  - `CreateMultipartUpload`（`POST ?uploads`）、`UploadPart`（`PUT ?uploadId=&partNumber=`，分片号 `1-10000`）、`UploadPartCopy`（支持 `X-Amz-Copy-Source` 与 `X-Amz-Copy-Source-Range`）、`CompleteMultipartUpload`（`POST ?uploadId=`，生成标准复合 `<md5>-<parts>` ETag）、`AbortMultipartUpload`（`DELETE ?uploadId=`）、`ListParts`（`GET ?uploadId=`）、`ListMultipartUploads`（`GET /{bucket}?uploads`）。
- **鉴权与预签名**：
  - 完整实现 AWS Signature Version 4（`AWS4-HMAC-SHA256`）Header 验签与 Query-String Presigned URL 生成及过期校验（有效期最长 7 天 / `604800` 秒）。
- **持久化**：对象实体存放在 `blobs/<bucket>/<sha256(key)>`，桶清单存放在 `meta/buckets.json`，每桶元数据追加在 `meta/bucket-<bucket>.jsonl`（操作数超过 `objects*2 + 512` 自动原子压缩），未完成分片状态持久化在 `multipart/<uploadID>/meta.json`。
- **控制台工作台（`storage`）**：
  - **Objects**：按前缀层级浏览目录与对象、上传/删除对象、在线预览图片（PNG/SVG 等）/JSON/文本（预览上限 256 KiB）、查看元数据与一键生成 GET/PUT/HEAD/DELETE 预签名 URL。
  - **Buckets**：创建/删除 Bucket、查看对象数/容量与 CORS 状态。
  - **Quick Start**：一键写入包含 JSON/Markdown/SVG/PNG/NDJSON/YAML 的示例桶（`seed_demo`），提供 `aws` CLI 与 SDK 示例。

### 当前不支持 / 已知边界

- **对象高级特性**：不支持对象版本控制（Versioning / `?versioning` / `?versions` / `versionId`）、Object Lock / Legal Hold / WORM 保留期、对象标签（Object Tagging / `?tagging`）。
- **访问控制与安全**：不支持 Bucket Policy（`?policy`）、ACL（`?acl`）、Public Access Block、IAM 多用户或 STS 临时令牌（`X-Amz-Security-Token`）、旧版 AWS SigV2 签名。
- **管理与加工能力**：不支持生命周期规则（`?lifecycle`）、事件通知（Bucket Notifications）、跨区域复制、服务端加密（SSE-S3 / SSE-KMS / SSE-C）、S3 Select（`?select`）、浏览器表单预签名 `POST` 上传（`multipart/form-data`）、SHA256 之外的附加校验和（`CRC32` / `CRC32C` / `SHA1`）。
- **细节边界**：`aws-chunked` 流式传输会实时解包数据，但不逐块校验分块签名；`GetObject` 仅支持单段 `Range`，不支持多段 Range（如 `bytes=0-1, 4-5`），也不支持 `If-Modified-Since` / `If-Unmodified-Since`。
- **未支持调用的返回行为**：未支持的 HTTP 方法或子资源返回 S3 XML 错误 `<Error><Code>MethodNotAllowed</Code></Error>`（HTTP `405`）；开启 `require_auth` 后缺少凭据或过期返回 HTTP `403` `AccessDenied`，签名不匹配返回 `403` `SignatureDoesNotMatch`；不存在的桶或对象返回 HTTP `404` `NoSuchBucket` / `NoSuchKey`。

---

## 6. MQTT Broker（`mqtt`）

### 基本规格与配置项

- **默认监听**：`127.0.0.1:1883`（单端口自动嗅探纯 TCP MQTT 与 HTTP `GET ` WebSocket 升级：`ws://127.0.0.1:1883/mqtt`）。
- **存储引擎**：并发安全 Topic Trie 路由树 + 内存会话与环形消息缓冲 + 原子落盘的 Retained 消息存储。
- **配置参数（`Options`）**：
  - `username`（`string`，默认 `""`）：可选认证用户名（与 `password` 均为空时允许匿名访问）。
  - `password`（`string`，默认 `""`）：可选认证密码。
  - `max_message_ring`（`int`，默认 `1000`，有效范围 `50-50000`）：控制台 Live Stream 内存环形缓冲区容量。
  - `persist_retained`（`bool`，默认 `true`）：是否将 Retained 消息原子持久化到 `retained.json`。
  - `sys_interval_sec`（`int`，默认 `10`，设 `0` 禁用）：`$SYS/broker/*` 系统遥测主题发布周期（秒）。
- **推荐客户端**：`mosquitto_pub` / `mosquitto_sub`、`MQTTX`、`eclipse-paho`（Go / Python / Java）、`mqtt.js`（TCP 与 Browser WebSocket 均可直连 `:1883`）。

### 已实现功能

- **协议与传输**：
  - 原生支持 **MQTT v3.1.1**（Protocol Version `4`）与 **MQTT v5.0**（Protocol Version `5`），单包载荷上限 16 MiB。
  - 原生支持 RFC 6455 WebSocket 传输（同一监听端口自动识别，协商 `mqtt` / `mqttv3.1` 子协议，处理 Ping/Pong/Close 控制帧）。
  - 完整报文集：`CONNECT`、`CONNACK`、`PUBLISH`、`PUBACK`、`PUBREC`、`PUBREL`、`PUBCOMP`、`SUBSCRIBE`、`SUBACK`、`UNSUBSCRIBE`、`UNSUBACK`、`PINGREQ`、`PINGRESP`、`DISCONNECT`。
- **路由、QoS 与订阅特性**：
  - QoS 0（至多一次）、QoS 1（`PUBACK` 至少一次）、QoS 2（完整四步 `PUBREC` -> `PUBREL` -> `PUBCOMP` 精确一次与入站去重）。
  - Topic Trie 路由支持单级通配符 `+`、多级通配符 `#`（含父级匹配，如 `a/b/#` 匹配 `a/b`），严格遵循 `$` 前缀主题隔离规范（根级 `+`/`#` 不匹配 `$SYS/*`）。
  - 支持 MQTT 5.0 共享订阅（`$share/{group}/{filter}`），组内优先在线成员轮询（Round-Robin）分发，且按规范不向共享订阅推送 Retained 消息。
- **会话、遗嘱与 Retained**：
  - **Retained 消息**：发布非空 Retained 载荷即保存并在新订阅时推送；发布空载荷即删除；支持 MQTT 5.0 `MessageExpiryInterval` 过期过滤；开启 `persist_retained` 时原子落盘到 `retained.json`。
  - **Last Will and Testament（LWT）**：异常断连或 MQTT 5.0 `DISCONNECT` 携带原因码 `0x04`（`DisconnectWithWill`）时发布遗嘱消息；正常 `DISCONNECT` 自动取消。
  - **持久会话与离线队列**：支持 v3.1.1 `CleanSession=0` 与 v5.0 `SessionExpiryInterval > 0` 保留订阅与未确认报文，离线期间为单会话缓存最多 `1000` 条 QoS 1/2 消息并在重连时回放；同 `ClientID` 重复连接触发接管（v5 发送 `ReasonSessionTakenOver` 并关闭旧连接）。
  - **KeepAlive**：按 `1.5 * keepAlive`（下限 1.5 秒）检测超时，超时发送 v5 `KeepAliveTimeout` 并断连。
- **MQTT 5.0 属性支持**：`PayloadFormatIndicator`、`MessageExpiryInterval`、`ContentType`、`ResponseTopic`、`CorrelationData`、`SubscriptionIdentifier`、`SessionExpiryInterval`、`AssignedClientID`（空 ClientID 自动分配）、`TopicAlias` / `TopicAliasMaximum`（上限 64）、`UserProperties`、订阅选项 `NoLocal` / `RetainAsPublished` / `RetainHandling`（0/1/2）及服务端能力通告属性。
- **`$SYS/broker/*` 遥测**：定期发布 `version`、`uptime`、`clients/connected`、`clients/total`、`messages/received`、`messages/sent`、`retained/count`。
- **控制台工作台（`pubsub`）**：
  - **Live Stream**：实时查看最近发布消息（支持按通配符过滤、UTF-8/Base64 载荷检查）与在线发布测试消息（支持 QoS 0/1/2、Retain、Content-Type）。
  - **Retained**：浏览、过滤与删除持久化 Retained 消息。
  - **Clients & Subs**：查看在线客户端与持久会话、订阅列表、离线队列长度，并支持手动踢下线/清除会话（`disconnect_client`）。
  - **Quick Start / Runtime**：一键注入 IoT 示例遥测与 Retained 消息（`seed_demo`），提供 TCP / WebSocket 连接示例。

### 当前不支持 / 已知边界

- **旧版协议**：不支持 MQTT v3.1（Protocol Version `3`），连接时返回 `CONNACK` `0x01`（`UnacceptableProtocolVersion`）。
- **增强认证与 ACL**：不支持 MQTT 5.0 `AUTH` 报文（packet type 15）与 SASL/SCRAM 挑战响应认证；不支持按 Topic 维度的发布/订阅 ACL 或多用户管理（仅支持单组静态 `username`/`password`）。
- **传输加密**：不支持 MQTTS（TLS `:8883`）与 WSS（`wss://`）。
- **持久会话重启边界**：**仅 Retained 消息会落盘到 `retained.json`**；客户端持久会话、订阅关系、Inflight 状态与离线队列全部保存在内存中，服务重启后会清空。
- **MQTT 5.0 细节边界**：
  - `WillDelayInterval` 属性会被编解码保留，但断连时遗嘱消息会立即发布，不延迟等待。
  - 离线 v5 会话的有限 `SessionExpiryInterval` 不会在后台按秒倒计时自动清除（会话保留在内存中直到重连覆盖、控制台手动断开或服务重启）。
  - `ReceiveMaximum` 与客户端 `MaximumPacketSize` 属性会被解析但未执行发送窗口流控；已发送未确认的 QoS 1/2 报文不在同连接内定时重传（在会话重连时重放）。
  - 不支持 Broker 桥接（Bridge）、集群路由与规则引擎 / Webhook 转发。
- **未支持调用的返回行为**：不支持的协议版本返回 `CONNACK` `0x01`（v3.1.1）或 `0x84`（v5.0）；鉴权失败返回 `0x04`（v3.1.1）或 `0x86`（v5.0）；非法 Topic Filter 在 `SUBACK` 返回 `0x80`（v3.1.1）或 `0x8F`（v5.0）；收到 `AUTH` 等未支持报文或畸形帧会按协议错误断开连接。
