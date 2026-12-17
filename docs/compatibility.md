# MidBox 中间件能力矩阵（与官方横向对比）

本文档基于 MidBox 当前源码逐项核对，将内置的 **6 款中间件** 与对应官方组件进行横向对比，明确标注每一项能力的 **支持 / 部分支持 / 不支持** 状态及未支持时的协议返回行为，便于在本地开发、CI 集成测试与轻量单机场景下快速评估兼容性。

## 状态图例

| 状态 | 含义 |
| :--- | :--- |
| **✅ 已支持** | 完整覆盖日常高频语义与线协议，官方 SDK / CLI 零改动直连可用 |
| **🟡 部分支持** | 已覆盖主流子集，右侧明确标明支持边界与缺失项 |
| **❌ 不支持** | 刻意不做（如集群/TLS）或尚未实现，右侧标明客户端调用时的返回行为 |

---

## 全局横向速览

| 中间件 | 对标官方参考版本 | 默认端口 | 线协议 | 存储引擎 | 推荐官方客户端 / CLI | 核心边界一句话 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Redis**（`redis`） | Redis 7.2（RESP2） | `:6379` | RESP2 / Pipeline | 内存 + SkipList + AOF + Lua 5.1 | `redis-cli`、`go-redis`、`redis-py`、`ioredis` | 支持 5 大类型、Pub/Sub、Lua 5.1（含 `cjson`/`bit`）；无 RESP3、Streams、阻塞 Pop、RDB、集群 |
| **Kafka**（`kafka`） | Apache Kafka 3.x | `:9092` | Kafka Wire（17 API Key） | 分段日志 + 4 KiB 稀疏索引 | `kcat`、`franz-go`、`kafka-go`、`kafkajs`、`confluent-kafka` | 支持 RecordBatch v2、长轮询 Fetch、消费组 Rebalance；仅支持 `none`/`gzip`，无事务、SASL、Compaction |
| **Elasticsearch**（`es`） | Elasticsearch 8.14 | `:9200` | HTTP/1.1 JSON REST | 内存倒排 + BM25 + 中英文分词 + WAL | `curl`、`go-elasticsearch` v8、`elasticsearch-py`、`@elastic/elasticsearch` | 支持 CRUD/`_bulk`/16 种 Query/9 种聚合/高亮；无 Painless、自定义分词插件、`nested`/`knn`/`date_histogram` |
| **MongoDB**（`mongo`） | MongoDB 7.0（wire 21） | `:27017` | `OP_MSG` / `OP_QUERY` + BSON | 内存 BSON + `_id`/二级哈希索引 + WAL | `mongosh`、`mongo-go-driver`、`pymongo`、`mongodb` | 支持 31 命令、17 种 BSON、13 聚合阶段、唯一索引；无 `OP_COMPRESSED`、SCRAM、多文档事务、范围/地理/全文索引 |
| **S3 Storage**（`s3`） | AWS S3 / MinIO | `:9000` | S3 HTTP XML + SigV4 | 流式本地文件实体 + 元数据日志 | `aws s3`/`s3api`、`aws-sdk-go-v2`、`boto3`、`@aws-sdk/client-s3`、`minio-go` | 支持 Path/Virtual-Host、SigV4/预签名、Multipart、Range；无 Versioning、ACL/Policy、Lifecycle、SSE |
| **MQTT Broker**（`mqtt`） | Mosquitto / EMQX（v3.1.1 & v5.0） | `:1883` | MQTT v3.1.1 & v5.0（TCP + WS） | Topic Trie + 内存会话 + Retained 落盘 | `mosquitto_pub/sub`、`MQTTX`、`paho`、`mqtt.js` | 支持 QoS 0/1/2、`+`/`#`/`$share/`、LWT、同端口 WS `/mqtt`；无 TLS/WSS、v5 `AUTH`、重启后仅保留 Retained |

### 全局通用边界（全部 6 款引擎适用）

| 能力维度 | 官方组件 | MidBox 状态 | 说明 |
| :--- | :--- | :--- | :--- |
| 分布式集群 / 主从复制 / HA | 支持分片、Raft/KRaft、副本故障转移 | **❌ 不支持** | 单进程单节点，刻意不做集群运维；线上高可用环境请切回官方组件（协议兼容无痛切换） |
| TLS / mTLS 传输加密 | 原生支持 TLS 端口与双向证书 | **❌ 不支持** | 全部监听明文 TCP/HTTP/WS（默认绑定 `127.0.0.1`），对外暴露请前置反代终结 TLS |
| 多用户 RBAC / 细粒度 ACL | 完整多角色权限体系 | **❌ 不支持** | 仅提供轻量单组静态凭据（Redis `password`、S3 `access_key`/`secret_key`、MQTT `username`/`password`） |
| 数据目录隔离与备份 | 各自独立数据目录与备份工具 | **✅ 已支持** | 按 Namespace 拆分 `namespaces/<ns>.json` 与 `data/<ns>/<service>/`，拷走目录即可完整备份 |

---

## 1. Redis（`redis`）— 对标 Redis 7.2

- **默认地址**：`127.0.0.1:6379`（纯 TCP）
- **配置参数（`Options`）**：`aof`（bool，默认 `true`）、`fsync`（`everysec`/`always`/`no`，默认 `everysec`）、`databases`（int `1-128`，默认 `16`）、`password`（string，默认 `""`）、`lua_time_limit_ms`（int，默认 `5000`）
- **控制台工作台（`redis`）**：支持 DB 0..N-1 切换、键列表与详情查看、String 编辑、一键示例数据（`demo`）、手动 AOF 压缩、Quick Start SDK 片段与底部交互式 Redis CLI。

### 与官方 Redis 7.2 横向对比

| 能力模块 | 官方 Redis 能力 | MidBox 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **线协议与连接** | RESP2 / RESP3、Inline、Pipeline、`HELLO`、`CLIENT`、`AUTH`（ACL） | **🟡 部分支持** | ✅ 完整 RESP2（单 Bulk 上限 512 MiB）、Inline、Pipeline、`PING`/`ECHO`/`QUIT`/`SELECT`/`INFO`/`TIME`/`DBSIZE`/`FLUSHDB`/`FLUSHALL`/`COMMAND`/`CONFIG`/`CLIENT SETNAME\|GETNAME\|ID\|SETINFO`；`AUTH <pass>` 与 `AUTH <user> <pass>`（忽略用户名）；`HELLO` 统一回退 `proto: 2`<br>❌ 不支持 RESP3 原生类型、多用户 `ACL`、`MONITOR`、`SLOWLOG` |
| **Key 与 TTL** | 通用键操作、Glob 匹配、`SCAN`、秒/毫秒过期、惰性+定期清理 | **✅ 已支持** | ✅ `DEL`、`UNLINK`、`EXISTS`、`TYPE`、`KEYS`（`*`/`?`/`[abc]`/`[^a]`/`\x`）、`SCAN`（`MATCH`/`COUNT`/`TYPE`）、`EXPIRE`/`PEXPIRE`/`EXPIREAT`/`PEXPIREAT`/`TTL`/`PTTL`/`PERSIST`、`RENAME`/`RENAMENX`；每 200 ms 采样 64 键清理<br>❌ 不支持 `DUMP`/`RESTORE`、`SORT`、`OBJECT`、`COPY`、`TOUCH` |
| **String** | 读写、条件设值、自增自减、子串、批量操作 | **✅ 已支持** | ✅ `SET`（`NX`/`XX`/`EX`/`PX`/`EXAT`/`PXAT`/`KEEPTTL`/`GET`）、`GET`、`SETEX`/`PSETEX`、`SETNX`、`MSET`/`MGET`、`INCR`/`DECR`/`INCRBY`/`DECRBY`/`INCRBYFLOAT`、`APPEND`、`STRLEN`、`GETSET`、`GETDEL`、`GETRANGE`<br>❌ 不支持 `MSETNX`、`SETRANGE`、`LCS`、`GETEX` |
| **Hash** | 字段读写、计数、扫描 | **✅ 已支持** | ✅ `HSET`/`HMSET`/`HSETNX`、`HGET`/`HMGET`/`HGETALL`、`HDEL`、`HEXISTS`、`HLEN`、`HKEYS`、`HVALS`、`HINCRBY`/`HINCRBYFLOAT`、`HSCAN`<br>❌ 不支持 `HRANDFIELD`、Redis 7.4 字段级过期（`HEXPIRE`） |
| **List** | 双端推弹、范围截断、阻塞弹出 | **🟡 部分支持** | ✅ `LPUSH`/`RPUSH`、`LPOP`/`RPOP`（支持 `count`）、`LLEN`、`LRANGE`、`LINDEX`、`LSET`、`LREM`、`LTRIM`<br>❌ 不支持阻塞命令（`BLPOP`/`BRPOP`/`BLMOVE`）、`LMOVE`/`LINSERT`/`LPOS` |
| **Set** | 集合增删、随机弹出、交并差集 | **🟡 部分支持** | ✅ `SADD`/`SREM`/`SMEMBERS`/`SISMEMBER`/`SCARD`、`SPOP`/`SRANDMEMBER`（支持 `count`）、`SINTER`/`SUNION`/`SDIFF`、`SSCAN`<br>❌ 不支持 `SINTERSTORE`/`SUNIONSTORE`/`SDIFFSTORE`、`SMISMEMBER`、`SMOVE` |
| **Sorted Set** | SkipList 有序集合、按分值/排名/字典序范围操作 | **🟡 部分支持** | ✅ 索引跳表实现：`ZADD`（`NX`/`XX`/`GT`/`LT`/`CH`）、`ZREM`、`ZSCORE`、`ZINCRBY`、`ZCARD`、`ZCOUNT`（含开区间 `(` 与 `±inf`）、`ZRANK`/`ZREVRANK`、`ZRANGE`（`WITHSCORES`/`REV`）、`ZREVRANGE`、`ZRANGEBYSCORE`（`WITHSCORES`/`LIMIT`）、`ZREMRANGEBYSCORE`、`ZSCAN`<br>❌ 不支持 `ZREVRANGEBYSCORE`、`ZRANGEBYLEX`、`ZREMRANGEBYRANK`、`ZPOPMIN`/`BZPOPMIN`、`ZINTERSTORE`/`ZUNIONSTORE` |
| **Lua 脚本与函数** | Lua 5.1（`EVAL`/`EVALSHA`/`SCRIPT` + `cjson`/`bit`/`cmsgpack`/`struct`）与 Redis 7 `FUNCTION`/`FCALL` | **🟡 部分支持** | ✅ 纯 Go 零 CGO Lua 5.1（`gopher-lua`）：`EVAL`/`EVALSHA`/`EVAL_RO`/`EVALSHA_RO`、`SCRIPT LOAD\|EXISTS\|FLUSH\|KILL`；原子独占执行、SHA1 字节码缓存 + `sync.Pool` 隔离 `fenv`、超时沙箱（`lua_time_limit_ms`）；内置 `redis.call`/`pcall`/`status_reply`/`error_reply`/`sha1hex`/`log`/`replicate_commands`、`cjson`（含 `cjson.null`）、`bit`（LuaBitOp）<br>❌ 不支持 Redis 7 `FUNCTION`/`FCALL`、`SCRIPT DEBUG`、`cmsgpack`/`struct` |
| **Pub/Sub** | 频道订阅、模式订阅、分片订阅 | **🟡 部分支持** | ✅ `PUBLISH`、`SUBSCRIBE`、`UNSUBSCRIBE`、`PUBSUB CHANNELS\|NUMSUB`（单订阅者缓冲 256 条，满载丢弃以保护发布吞吐）<br>❌ 不支持 `PSUBSCRIBE`/`PUNSUBSCRIBE`/`PUBSUB NUMPAT`/`SSUBSCRIBE` |
| **事务** | `MULTI`/`EXEC`/`DISCARD` + `WATCH` 乐观锁 | **🟡 部分支持** | ✅ 连接级 `MULTI`/`EXEC`/`DISCARD` 排队顺序执行<br>❌ 不支持 `WATCH`/`UNWATCH` 乐观锁；`EXEC` 逐条执行不持有跨命令全局锁（需要强原子性请使用 Lua 脚本） |
| **扩展数据结构** | Streams、Bitmaps、HyperLogLog、Geo、模块 | **❌ 不支持** | 未实现 `XADD`/`XREAD`、`SETBIT`/`BITCOUNT`、`PFADD`、`GEOADD` 及 RedisJSON/RediSearch |
| **持久化与内存** | AOF（含重写）、RDB 快照、`maxmemory` 淘汰 | **🟡 部分支持** | ✅ 原生 RESP2 `appendonly.aof` 追加（支持 Lua Effects Replication 与尾部截断容错）+ `BGREWRITEAOF`/`SAVE` 原子重写<br>❌ 不支持 RDB（`dump.rdb`）、`maxmemory` 上限与 LRU/LFU 淘汰 |
| **未支持报错行为** | 标准 RESP2 错误 | **✅ 对齐** | 未知命令返回 `-ERR unknown command '<cmd>'`；类型不匹配返回 `-WRONGTYPE ...`；未缓存 SHA 返回 `-NOSCRIPT ...` |

---

## 2. Kafka（`kafka`）— 对标 Apache Kafka 3.x

- **默认地址**：`127.0.0.1:9092`（纯 TCP，单帧上限 64 MiB）
- **配置参数（`Options`）**：`num_partitions`（int `1-256`，默认 `3`）、`auto_create_topics`（bool，默认 `true`）、`retention_mb`（int，默认 `256`）、`fsync`（`none`/`everysec`/`always`，默认 `everysec`）
- **控制台工作台（`stream`）**：Topics & Stream（分区/位置过滤、在线生产、Headers 查看）、Consumer Groups（成员/Offset/Lag 查看与重置）、Quick Start / Runtime（`seed_demo` 与 `kcat`/SDK 示例）及底部 Quick Produce 面板。

### 与官方 Apache Kafka 3.x 横向对比

| 能力模块 | 官方 Kafka 能力 | MidBox 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **协议探测与元数据** | `ApiVersions`、`Metadata`、KIP-482 灵活编码 | **✅ 已支持** | ✅ `ApiVersions`（Key 18，v0-v3，>v3 按 KIP-511 返回 `UNSUPPORTED_VERSION` 平滑降级）、`Metadata`（Key 3，v0-v9，支持自动建 Topic）；全部 17 个 API 均支持标准编码与 KIP-482 Flexible 编码 |
| **生产与拉取** | `Produce`、`Fetch`（长轮询/增量 Session）、`ListOffsets` | **✅ 已支持** | ✅ `Produce`（Key 0，v0-v9，含 `acks=0`）、`Fetch`（Key 1，v0-v11，支持 `min_bytes <= 0` 即时返回及 `max_wait_ms` 最长 30 s 长轮询写入唤醒）、`ListOffsets`（Key 2，v0-v5，支持 Earliest `-2` / Latest `-1` / 按时间戳）；默认按 `murmur2(key)` 路由分区<br>🟡 增量 Fetch Session（KIP-227）固定返回 `session_id=0` 全量拉取 |
| **消息格式与压缩** | RecordBatch v2、MessageSet v0/v1、`none`/`gzip`/`snappy`/`lz4`/`zstd` | **🟡 部分支持** | ✅ 写入解码 `RecordBatch v2`（magic 2 + CRC32C + Headers）与旧版 `MessageSet v0/v1`；读取按 Fetch 版本编码；压缩支持 `none`（0）与 `gzip`（1）<br>❌ 不支持 `Snappy`（2）、`LZ4`（3）、`Zstd`（4），收到时返回标准错误码 `76`（`UNSUPPORTED_COMPRESSION_TYPE`） |
| **Consumer Group 协议** | Classic 协议（`FindCoordinator`/`Join`/`Sync`/`Heartbeat`/`Leave`/`Offset*`）与 KIP-848 新协议 | **🟡 部分支持** | ✅ 完整 Classic 消费组协议：`FindCoordinator`（v0-v3）、`JoinGroup`（v0-v7）、`SyncGroup`（v0-v5，Leader 下发 + Follower 同步）、`Heartbeat`（v0-v4，后台 5 s 清理超时成员）、`LeaveGroup`（v0-v4）、`OffsetCommit`（v0-v8）、`OffsetFetch`（v0-v7）、`DescribeGroups`（v0-v5）、`ListGroups`（v0-v4）<br>❌ 不支持 KIP-848 新消费组协议（`ConsumerGroupHeartbeat`）与 `DeleteGroups` |
| **Topic 与管理 API** | `CreateTopics`/`DeleteTopics`/`CreatePartitions`/`DescribeConfigs`/`AlterConfigs`/`DeleteRecords` | **🟡 部分支持** | ✅ `CreateTopics`（Key 19，v0-v5，支持 `validate_only`）、`DeleteTopics`（Key 20，v0-v5）<br>❌ 不支持动态扩分区（`CreatePartitions`）、配置读写（`DescribeConfigs`/`AlterConfigs`）、`DeleteRecords`、`DescribeCluster` |
| **幂等与事务** | `InitProducerId`、序列号去重、多分区事务与 `read_committed` | **🟡 部分支持** | 🟡 实现 `InitProducerId`（Key 22，v0-v4）分配单调 ProducerID 以兼容默认开启幂等参数的现代客户端<br>❌ 不做序列号级重复去重，不支持事务 API（`AddPartitionsToTxn`/`EndTxn`/`TxnOffsetCommit`）与 `read_committed` 隔离 |
| **日志存储与保留** | 分段日志 + 稀疏索引、按时间/大小淘汰、Log Compaction | **🟡 部分支持** | ✅ 分区级分段日志（默认 16 MiB 段）+ 4 KiB 稀疏索引 + CRC32C 崩坏尾部截断修复；元数据 `metadata.json` 与 `offsets.json` 原子落盘；支持按总容量 `retention_mb` 滚动删除旧段<br>❌ 不支持 `cleanup.policy=compact` 日志压缩与按时间 `retention.ms` 淘汰；单节点固定 `replication_factor=1` |
| **认证与未支持行为** | SASL（PLAIN/SCRAM/OAUTH/GSSAPI）、ACL、TLS | **❌ 不支持** | 收到未支持 API Key 时记录日志并关闭 TCP 连接（主流客户端会先经 `ApiVersions` 探测支持清单避免下发） |

---

## 3. Elasticsearch（`es`）— 对标 Elasticsearch 8.14

- **默认地址**：`127.0.0.1:9200`（HTTP/1.1 JSON REST，全响应带 `X-Elastic-Product: Elasticsearch`，对外声明 `8.14.0` / Lucene `9.10.0`）
- **配置参数（`Options`）**：`cluster_name`（string，默认 `midbox-es`）、`auto_create_index`（bool，默认 `true`）、`default_size`（int `1-10000`，默认 `10`）、`fsync`（`everysec`/`always`/`no`，默认 `everysec`）
- **控制台工作台（`search`）**：Dev Console（类 Kibana 请求面板 + 表格/JSON/Raw 视图与模板）、Indices（索引/Mapping/抽样文档管理）、Quick Start / Runtime（`seed_demo`、手动 `compact` 与 SDK 示例）及底部快速搜索栏。

### 与官方 Elasticsearch 8.14 横向对比

| 能力模块 | 官方 Elasticsearch 能力 | MidBox 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **集群与 `_cat` 监控** | `/`、`_cluster/health`、`_cat/indices`、`_cat/health`、`_nodes` 等 | **✅ 已支持** | ✅ `GET/HEAD /`、`GET /_cluster/health[/{index}]`、`GET /_cat/indices[/{index}]`（`?v` / `?format=json` / ES v8 `Accept` 头）、`GET /_cat/health`<br>❌ 不支持 `_nodes`、`_cluster/stats`、`_tasks` |
| **索引、Mapping 与 Alias** | 索引 CRUD、`_mapping`、`_settings`、`_aliases`、`_refresh`、模板与 ILM | **🟡 部分支持** | ✅ `PUT/DELETE/HEAD/GET /{index}`（支持通配符删除）、`GET/PUT/POST /{index}/_mapping`、`GET /{index}/_settings`、`GET/POST /_aliases`、`POST /_refresh`（实时可见）；动态推断 `text`（自动附带 `.keyword`）、`keyword`/`long`/`double`/`boolean`/`date`/`object`<br>❌ 不支持 `PUT /{index}/_settings` 动态改配置、`_index_template`、`_ilm`、`_reindex` |
| **文档 CRUD 与批处理** | `_doc`、`_create`、`_source`、`_update`、`_bulk`、`_mget`、`_update_by_query` | **✅ 已支持** | ✅ `_doc` 自动/指定 ID 写入、`?op_type=create`、`_create`、`GET/HEAD/DELETE`、`_source`、`_update`（`doc` 局部合并 + `doc_as_upsert`）、NDJSON `/_bulk`（单请求 64 MiB / 单行 16 MiB，含 `index`/`create`/`update`/`delete`）、`/_mget`、`_count`、`_delete_by_query`<br>❌ 不支持 `_update` 的 Painless `script` 更新、`_update_by_query`、`_msearch`、`_ingest` 管道 |
| **分词与相关性打分** | Lucene BM25、内置/自定义 Analyzer、IK/Kuromoji 插件 | **🟡 部分支持** | ✅ Lucene BM25（`k1=1.2, b=0.75`）；内置 Unicode + CJK 分词器（英文小写分词 + 中日韩单字 unigram 与双字 bigram，开箱即用中文全文检索与短语匹配）<br>❌ 不支持自定义 Analyzer/Synonym/Stemmer、IK 等外部分词插件、`_analyze` 调试接口 |
| **Query DSL 全文与过滤** | 完整 Query DSL（全文、精确、布尔、范围、嵌套、向量、地理、脚本） | **🟡 部分支持** | ✅ 16 种高频查询：`match_all`、`match_none`、`match`（`operator`/`fuzziness: AUTO\|0\|1\|2`/`boost`/`minimum_should_match`）、`match_phrase`（`slop`）、`multi_match`（`best/most/cross_fields`/`phrase`/`phrase_prefix`/`^boost`/`tie_breaker`）、`term`/`terms`、`range`（数值/日期含 `now-7d` 等表达式）、`prefix`、`wildcard`、`regexp`、`exists`、`ids`、`query_string`（含 `?q=`）、`bool`（`must`/`should`/`filter`/`must_not`）、`constant_score`<br>❌ 不支持 `nested`、`has_child`/`has_parent`、`geo_*`、`knn`/`dense_vector`、`script_score`/`function_score`、Painless、`span_*`、`percolate`、`more_like_this`、顶层 `fuzzy`、`simple_query_string` |
| **分页、排序与高亮** | `from`/`size`、`sort`、`_source`、`highlight`、`scroll`/`search_after`/`PIT` | **🟡 部分支持** | ✅ `from`/`size`、`sort`（`_score`/`_id`/`_doc`/字段）、`_source`（bool/数组/通配符 `includes`/`excludes`）、`highlight`（含 CJK 区间合并）、`track_total_hits`<br>❌ 不支持 `_scroll`、`_pit`、`search_after`、`suggest` 自动补全 |
| **Aggregations 聚合** | Bucket / Metric / Pipeline 全套聚合 | **🟡 部分支持** | ✅ 9 种高频聚合且支持嵌套子聚合：Bucket（`terms`、`histogram`、`range`）、Metric（`avg`、`sum`、`min`、`max`、`stats`、`cardinality` 精确去重）<br>❌ 不支持 `date_histogram`、`date_range`、`top_hits`、`percentiles`、`extended_stats`、`composite`、`filter`/`filters`、`nested` 及 Pipeline 聚合 |
| **持久化与未支持行为** | Lucene Segment 刷盘、`_snapshot`、`_security` | **🟡 部分支持** | ✅ `wal.jsonl` 追加 + 满 4 MiB / 5,000 写自动原子压缩为 `snapshot.json`<br>❌ 不支持 `_snapshot`、`_security`（Basic Auth/API Key）；未支持路由返回 `404 no_handler_found`，未支持 Query 返回 `400 parsing_exception`，**注意：未支持聚合类型当前会被静默忽略** |

---

## 4. MongoDB（`mongo`）— 对标 MongoDB 7.0（Wire v21）

- **默认地址**：`127.0.0.1:27017`（纯 TCP，连接串 `mongodb://127.0.0.1:27017/test`）
- **配置参数（`Options`）**：`default_db`（string，默认 `test`）、`fsync`（`everysec`/`always`/`no`，默认 `everysec`）、`max_bson_mb`（int `1-128`，默认 `16`）
- **控制台工作台（`document`）**：Collections（多库切换、集合/索引管理、卡片与表格文档编辑）、Query & Pipeline（Find / Aggregate / 原始命令执行）、Quick Start / Runtime（`seed_demo`、手动 `compact` 与驱动示例）及底部 Quick Command 面板。

### 与官方 MongoDB 7.0 横向对比

| 能力模块 | 官方 MongoDB 能力 | MidBox 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **Wire 协议与 BSON** | `OP_MSG`、`OP_QUERY`、`OP_COMPRESSED`、完整 BSON v1.1 | **🟡 部分支持** | ✅ `OP_MSG`（2013，Section Kind 0 Body + Kind 1 Document Sequence + `moreToCome` + 可选 CRC32C）+ 握手用 `OP_QUERY`/`OP_REPLY`（声明 `7.0.14-midbox` / `wire 21`）；完整 17 种 BSON 类型（含保序 Document、12 字节 ObjectID、DateTime、Regex、Decimal128、MinKey/MaxKey）与 Extended JSON<br>❌ 不支持 `OP_COMPRESSED`（2012），收到不支持 opcode 将断连 |
| **握手、库与集合命令** | `hello`/`isMaster`/`ping`/`buildInfo`/`listDatabases`/`listCollections`/`create`/`drop` 等 | **✅ 已支持** | ✅ 共实现 **31 个命令**：`hello`、`isMaster`、`ping`、`buildInfo`、`getParameter`、`hostInfo`、`whatsmyuri`、`endSessions`、`connectionStatus`、`getLog`、`serverStatus`、`listDatabases`、`listCollections`、`create`、`drop`、`dropDatabase`、`collStats`、`dbStats`<br>❌ 不支持 `renameCollection`、`explain`、Views、Capped/Time-Series 集合、GridFS、MongoDB 8.0 `bulkWrite` |
| **文档 CRUD 与游标** | `insert`/`find`/`getMore`/`killCursors`/`update`/`findAndModify`/`delete`/`count`/`distinct` | **✅ 已支持** | ✅ 完整支持以上全部命令：含 `ordered`、`upsert`、`multi`、负数 `limit` 单批、`batchSize: 0` 延迟拉取、服务端游标（10 分钟空闲回收）以及整文档替换与聚合管道更新 |
| **查询过滤操作符** | 逻辑、比较、元素、正则、数组、表达式与地理/全文 | **🟡 部分支持** | ✅ `$and`/`$or`/`$nor`/`$not`/`$comment`、`$eq`/`$ne`/`$gt`/`$gte`/`$lt`/`$lte`/`$in`/`$nin`、`$exists`/`$type`/`$regex`（`i`/`m`/`s`）、`$size`/`$all`/`$elemMatch` 及点号嵌套/数组元素路径匹配<br>❌ 不支持 `$expr`、`$where`、`$jsonSchema`、`$text`、`$geoWithin`/`$near`、`$mod`、`$bits*` |
| **更新操作符** | 字段更新、数组增删排序截断、定位更新符 | **🟡 部分支持** | ✅ `$set`/`$setOnInsert`/`$unset`/`$inc`/`$mul`/`$min`/`$max`/`$rename`/`$currentDate`、`$push`（`$each`/`$position`/`$sort`/`$slice`）、`$addToSet`（`$each`）、`$pull`/`$pop` 及聚合管道更新<br>❌ 不支持 `$pullAll`、`$bit`、数组定位符（`$` / `$[]` / `$[<id>]` + `arrayFilters`） |
| **聚合管道（Aggregate）** | 完整 Pipeline 阶段与表达式引擎 | **🟡 部分支持** | ✅ **13 个阶段**（`$set` 为 `$addFields` 别名）：`$match`、`$project`、`$addFields`/`$set`、`$unset`、`$sort`、`$skip`、`$limit`、`$count`、`$unwind`、`$group`（9 累加器：`$sum`/`$avg`/`$min`/`$max`/`$push`/`$addToSet`/`$first`/`$last`/`$count`）、`$sortByCount`、`$lookup`（同库哈希连接）；支持常用算术/字符串/条件/比较表达式与 `$$ROOT`<br>❌ 不支持 `$facet`、`$bucket`/`$bucketAuto`、`$graphLookup`、`$out`/`$merge`、`$unionWith`、`$replaceRoot`、`$sample`、`$redact` 及 `$lookup` 子 `pipeline` |
| **索引能力** | B-Tree 范围/复合/唯一/多键/TTL/全文/地理/部分索引 | **🟡 部分支持** | ✅ `createIndexes`/`listIndexes`/`dropIndexes`；支持 `_id` 与单键/复合/数组多键（Multikey）内存等值哈希索引 + `unique: true` 唯一约束（冲突返回 `E11000 DuplicateKey`）<br>❌ 不支持 B-Tree 范围扫描（范围查询自动回退集合扫描）、TTL 索引、`$text` 全文索引、`2dsphere` 地理索引、部分/稀疏/通配符索引与 Collation |
| **事务、变更流与认证** | 多文档 ACID 事务、Change Streams、SCRAM-SHA-256 | **❌ 不支持** | 未实现 `startTransaction`/`commitTransaction`/`abortTransaction`、`$changeStream`、Replica Set/Oplog、SCRAM/`authenticate` |
| **持久化与未支持行为** | WiredTiger 引擎、标准错误码 | **🟡 部分支持** | ✅ CRC32 二进制 `mongo.wal` 追加（重启自动截断坏尾）+ `mongo.snap` 原子压缩快照；未知命令返回 `code 59 CommandNotFound`，未支持操作符/阶段返回 `code 2 BadValue` |

---

## 5. S3 Storage（`s3`）— 对标 AWS S3 / MinIO

- **默认地址**：`127.0.0.1:9000`（HTTP/1.1 XML）
- **配置参数（`Options`）**：`access_key`（默认 `midbox`）、`secret_key`（默认 `midboxsecret`）、`region`（默认 `us-east-1`）、`require_auth`（bool，默认 `false`）
- **控制台工作台（`storage`）**：Objects（前缀目录树、上传/删除、256 KiB 内文本/JSON/图片在线预览、一键生成预签名 URL）、Buckets（桶列表/容量/CORS 管理）、Quick Start / Runtime（`seed_demo` 与 `aws`/SDK 示例）。

### 与官方 AWS S3 / MinIO 横向对比

| 能力模块 | 官方 S3 能力 | MidBox 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **URL 路由与 CORS** | Path-Style、Virtual-Hosted-Style、Bucket CORS | **✅ 已支持** | ✅ 同时支持 Path-Style 与 Virtual-Hosted-Style（`<bucket>.localhost` / `*.s3.*` / 已有桶名子域）；完整 `Get/Put/DeleteBucketCors` + 本地开发默认 CORS 与 `OPTIONS` 预检 |
| **Bucket 生命周期** | `ListBuckets`、`Create/Delete/HeadBucket`、`GetBucketLocation` | **✅ 已支持** | ✅ 完整实现上述全部接口并校验 3-63 字符标准桶名规范（HTTP `DeleteBucket` 要求空桶，控制台支持 `force` 强删） |
| **Object 列表与批量删** | `ListObjects` v1/v2（`prefix`/`delimiter`/`max-keys`/分页）、`DeleteObjects` | **✅ 已支持** | ✅ 完整实现 v1（`marker`）与 v2（`list-type=2`/`continuation-token`/`start-after`/`CommonPrefixes`），以及 `POST ?delete` 批量删除（含 `Quiet` 模式） |
| **Object CRUD / Copy / Range** | `Put/Get/Head/Delete/CopyObject`、条件请求、Range、响应头覆写 | **🟡 部分支持** | ✅ 流式零缓冲读写 + 实时 MD5 ETag + `x-amz-meta-*` + `x-amz-content-sha256` + `aws-chunked` 解包；支持 `CopyObject`（含 `REPLACE` 元数据）、单段 `Range`（`206`/`416`）、`If-Match`（`412`）、`If-None-Match`（`304`）与 `response-content-*` 查询参数覆写<br>❌ 不支持多段 `Range`（如 `bytes=0-1, 4-5`）、`If-Modified-Since`/`If-Unmodified-Since`、非 SHA256 附加校验和（CRC32/CRC32C/SHA1） |
| **Multipart 分片上传** | Create / UploadPart / UploadPartCopy / Complete / Abort / ListParts / ListUploads | **✅ 已支持** | ✅ 完整 7 个分片接口（分片号 `1-10000`），支持 `UploadPartCopy`（含 `X-Amz-Copy-Source-Range`），流式合并并生成标准复合 `<md5>-<parts>` ETag |
| **鉴权与预签名** | AWS SigV4 Header、Query 预签名 URL、POST 表单上传、STS / IAM / ACL / Policy | **🟡 部分支持** | ✅ 完整 `AWS4-HMAC-SHA256` Header 验签与最长 7 天预签名 URL 生成/过期校验（`require_auth=false` 时兼容免签与签名请求）<br>❌ 不支持 Bucket Policy（`?policy`）、ACL（`?acl`）、IAM/STS（`X-Amz-Security-Token`）、SigV2、浏览器 `multipart/form-data` POST 上传；`aws-chunked` 解包但不逐块校验分块签名 |
| **高级对象治理** | Versioning、Object Lock/WORM、Tagging、Lifecycle、Replication、SSE、S3 Select | **❌ 不支持** | 未实现版本控制（`?versioning`/`versionId`）、标签（`?tagging`）、生命周期（`?lifecycle`）、事件通知、SSE-S3/KMS/C、S3 Select |
| **持久化与未支持行为** | 持久化实体与标准 S3 XML 错误码 | **✅ 已支持** | ✅ 实体落 `blobs/<bucket>/<sha256(key)>`，元数据日志 `meta/bucket-*.jsonl` 自动原子压缩；未支持方法/子资源返回 `405 MethodNotAllowed`，鉴权失败返回 `403 AccessDenied`/`SignatureDoesNotMatch`，缺失返回 `404 NoSuchBucket`/`NoSuchKey` |

---

## 6. MQTT Broker（`mqtt`）— 对标 Mosquitto / EMQX（v3.1.1 & v5.0）

- **默认地址**：`127.0.0.1:1883`（同端口自动识别纯 TCP MQTT 与 RFC 6455 WebSocket `ws://127.0.0.1:1883/mqtt`）
- **配置参数（`Options`）**：`username`（默认 `""`）、`password`（默认 `""`）、`max_message_ring`（int `50-50000`，默认 `1000`）、`persist_retained`（bool，默认 `true`）、`sys_interval_sec`（int，默认 `10`，`0` 禁用）
- **控制台工作台（`pubsub`）**：Live Stream（通配符实时流 + 在线发布）、Retained（保留消息浏览与删除）、Clients & Subs（在线客户端/持久会话查看与踢下线）、Quick Start / Runtime（`seed_demo` 与 TCP/WS 示例）及底部 Quick Publish 面板。

### 与官方 MQTT v3.1.1 / v5.0 Broker 横向对比

| 能力模块 | 官方 Broker 能力 | MidBox 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **协议版本与传输** | MQTT v3.1 / v3.1.1 / v5.0、TCP、WebSocket、TLS/WSS | **🟡 部分支持** | ✅ 完整 MQTT **v3.1.1**（版本 4）与 **v5.0**（版本 5）全套 14 种核心报文（单包上限 16 MiB），单端口自动识别 TCP 与 RFC 6455 WebSocket `/mqtt`（协商 `mqtt`/`mqttv3.1`）<br>❌ 不支持过时的 MQTT v3.1（版本 3，返回 `CONNACK 0x01`）、不支持 MQTTS（`:8883`）与 WSS |
| **QoS 与路由匹配** | QoS 0/1/2、`+`/`#` 通配符、`$` 主题隔离、`$share/` 共享订阅 | **✅ 已支持** | ✅ QoS 0 / QoS 1（`PUBACK`）/ QoS 2（四步 `PUBREC`/`PUBREL`/`PUBCOMP` + 去重）；Topic Trie 支持 `+`/`#` 与 `$` 根级隔离；支持 `$share/{group}/{filter}` 在线成员轮询分发 |
| **Retained 与 LWT 遗嘱** | Retained 消息存储/过期/清除、异常断连 LWT、延迟遗嘱 | **🟡 部分支持** | ✅ Retained 增删、新订阅推送、v5 `MessageExpiryInterval` 过期过滤与 `retained.json` 原子持久化；异常断连或 v5 `0x04 DisconnectWithWill` 立即触发 LWT<br>🟡 v5 `WillDelayInterval` 属性可解析保留但断连时立即发布（不延迟） |
| **会话管理与 KeepAlive** | CleanSession/CleanStart、离线队列、同 ClientID 接管、KeepAlive、流控重传 | **🟡 部分支持** | ✅ v3.1.1 `CleanSession=0` 与 v5 `SessionExpiryInterval > 0` 保留订阅与最多 1,000 条离线 QoS 1/2 消息（重连回放）；同 ClientID 接管（v5 发 `ReasonSessionTakenOver`）；`1.5 * keepAlive` 超时断连<br>❌ 持久会话/订阅/离线队列仅存内存，**重启后仅 Retained 消息保留**；v5 离线会话不按秒倒计时自动清除；`ReceiveMaximum` 不做窗口流控；同连接内不定时重传未确认报文（重连时重放） |
| **MQTT 5.0 属性与 `$SYS`** | 完整 v5 属性、TopicAlias、订阅选项、`$SYS/broker/*` | **✅ 已支持** | ✅ `PayloadFormatIndicator`、`MessageExpiryInterval`、`ContentType`、`ResponseTopic`、`CorrelationData`、`SubscriptionIdentifier`、`SessionExpiryInterval`、`AssignedClientID`、`TopicAlias`（上限 64）、`UserProperties`、订阅选项 `NoLocal`/`RetainAsPublished`/`RetainHandling`（0/1/2），以及 7 项 `$SYS/broker/*` 遥测主题 |
| **认证、ACL 与桥接** | 用户名密码、v5 `AUTH` 增强认证、Topic ACL、Bridge/规则引擎 | **🟡 部分支持** | 🟡 支持单组静态 `username`/`password` 认证（留空允许匿名）<br>❌ 不支持 v5 `AUTH`（packet 15）/ SCRAM、Topic 维度 ACL、Broker Bridge、集群与 Webhook 转发 |
| **未支持报错行为** | 标准 `CONNACK` / `SUBACK` / `DISCONNECT` 原因码 | **✅ 对齐** | 不支持协议版本返回 `0x01`/`0x84`；鉴权失败返回 `0x04`/`0x86`；非法 Topic Filter 在 `SUBACK` 返回 `0x80`/`0x8F`；收到 `AUTH` 或畸形报文按协议错误断连 |

---

## 快速选型建议

- **放心直接使用 MidBox**：本地开发与多服务联调、CI/CD 集成测试（免 Docker、百毫秒冷启动）、原型演示、离线/边缘单机工具、中小型可控单机负载。
- **建议切回官方组件**：需要跨节点高可用/主从复制/自动故障转移、需要原生存取控制（IAM/SCRAM/多租户 ACL/mTLS）、或强依赖某引擎特定高阶能力（如 Redis Streams/RDB、Kafka 事务/LZ4/Compaction、ES Painless/kNN/自定义分词插件、MongoDB 多文档事务/地理空间/Change Streams、S3 版本控制/SSE-KMS、MQTT 磁盘持久会话/规则引擎）。
