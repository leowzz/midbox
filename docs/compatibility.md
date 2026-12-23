# MidBox 中间件能力矩阵与兼容边界

本文档基于 MidBox 当前源码逐项核对，将内置的 **16 款中间件**（13 款进程内纯 Go 引擎 + 3 款托管原生引擎 `postgres`、`mysql`、`livekit`）与对应官方组件做横向对比，明确标注每项能力的 **支持 / 部分支持 / 不支持** 状态与未支持时的协议返回行为，便于在本机开发、内网联调与 CI 集成测试中快速评估兼容性。

> **设计前提（内网 Dev 零鉴权 + 同端口自动 TLS）**
> MidBox 仅面向本机与内网开发环境，**严禁暴露公网或用于生产**。全部内置引擎与控制面均面向开发态零摩擦直连（忽略客户端密码、Token、SigV4/SigV2 签名、SASL 凭据或 AMQP vhost，LiveKit 默认签发 `devkey`/`secret` 开发凭据）；其中 15 款引擎与控制面均支持**同端口自动识别明文与 SSL/TLS**（全局 Dev Root CA 持久化于 `~/.midbox/tls/ca.crt`，可运行 `midbox tls trust` 一键写入系统信任库）。替换开发组件时只需改 `host:port`，业务侧认证与 TLS 配置可原样保留。

**快速导航**：[全局横向速览](#全局横向速览) · [全局通用边界](#全局通用边界) · [1. Redis](#1-redis) · [2. Kafka](#2-kafka) · [3. Elasticsearch](#3-elasticsearch) · [4. MongoDB](#4-mongodb) · [5. S3](#5-s3-storage) · [6. MQTT](#6-mqtt-broker) · [7. SMTP](#7-smtp-mail-catcher) · [8. RabbitMQ](#8-rabbitmq) · [9. NATS](#9-nats) · [10. OTLP](#10-otlp-telemetry) · [11. PostgreSQL](#11-postgresql) · [12. Webhook](#12-webhook-catcher) · [13. LLM Replay Proxy](#13-llm-replay-proxy) · [14. Nacos](#14-nacos) · [15. LiveKit](#15-livekit) · [16. MySQL](#16-mysql) · [选型建议](#快速选型建议)

## 状态图例

| 状态 | 含义 |
| :--- | :--- |
| **✅ 已支持** | 完整覆盖日常高频语义与线协议，官方 SDK / CLI 零改动直连可用 |
| **🟡 部分支持** | 已覆盖主流子集，右侧明确标明支持边界与缺失项 |
| **🟡 宽松直通** | 为实现开发态零侵入直替，按协议接受认证握手但故意不做凭据校验 |
| **❌ 不支持** | 刻意不做（如分布式集群、生产级鉴权/ACL）或尚未实现，右侧标明客户端调用时的返回行为 |

---

## 全局横向速览

| 中间件 | 对标官方版本 | 默认端口 | 线协议（均支持同端口自动 TLS） | 存储引擎 | 推荐官方客户端 / CLI | 核心边界一句话 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Redis**（`redis`） | Redis 7.2（RESP2） | `:6379` | RESP2 / Inline / Pipeline | 内存 + SkipList + AOF + Lua 5.1 | `redis-cli`、`go-redis`、`redis-py`、`ioredis` | 5 大类型、Bitmaps、Streams（含消费组）、`BLPOP`/`BRPOP`、`PSUBSCRIBE`、`WATCH`+原子 `EXEC`、Lua 5.1；无 RESP3、HyperLogLog/Geo、RDB、集群 |
| **Kafka**（`kafka`） | Apache Kafka 3.x | `:9092` | Kafka Wire（26 API Key） | 分段日志 + 4 KiB 稀疏索引 | `kcat`、`franz-go`、`kafka-go`、`kafkajs`、`confluent-kafka` | RecordBatch v2、5 种压缩（`none`/`gzip`/`snappy`/`lz4`/`zstd`）、长轮询 Fetch、消费组 Rebalance、7 个 Admin API、`retention_ms`、宽松 SASL；无事务、Compaction |
| **Elasticsearch**（`es`） | Elasticsearch 8.14 | `:9200` | HTTP/1.1 JSON REST | 内存倒排 + BM25 + 中英文分词 + WAL | `curl`、`go-elasticsearch` v8、`elasticsearch-py`、`@elastic/elasticsearch` | CRUD/`_bulk`/`_msearch`/`_scroll`/`search_after`/`_reindex`/`_update_by_query`/`_analyze`、19 Query（含 `nested`/`fuzzy`/`simple_query_string`）、16 聚合；无 Painless、外部插件、`knn` |
| **MongoDB**（`mongo`） | MongoDB 7.0（wire 21） | `:27017` | `OP_MSG` / `OP_QUERY` / `OP_COMPRESSED` + BSON | 内存 BSON + `_id`/二级哈希/TTL 索引 + WAL | `mongosh`、`mongo-go-driver`、`pymongo`、`mongodb` | 37 命令、17 种 BSON、21 聚合阶段（含 `$facet`/`$lookup` 子管道/`$out`/`$merge`）、定位数组更新、`$expr`、TTL 索引、`explain`、`OP_COMPRESSED`；无多文档事务、范围/地理/全文索引 |
| **S3 Storage**（`s3`） | AWS S3 / MinIO | `:9000` | S3 HTTP XML | 流式本地文件实体 + 元数据日志 | `aws s3`/`s3api`、`aws-sdk-go-v2`、`boto3`、`@aws-sdk/client-s3`、`minio-go` | Path/Virtual-Host、任意密钥/SigV4/预签名 URL/浏览器 POST 宽松直通、Multipart、多段 Range、附加校验和、Object Tagging 与 Versioning；无鉴权/ACL/Policy、Lifecycle、SSE |
| **MQTT Broker**（`mqtt`） | Mosquitto / EMQX（v3.1.1 & v5.0） | `:1883` | MQTT v3.1.1 & v5.0（TCP / WS `/mqtt`） | Topic Trie + 持久化会话/离线队列 + Retained | `mosquitto_pub/sub`、`MQTTX`、`paho`、`mqtt.js` | QoS 0/1/2（重传与 `ReceiveMaximum` 流控）、`+`/`#`/`$share/`、延迟遗嘱、`SessionExpiryInterval`、`sessions.json`、同端口 TCP/`mqtts`/WS/`wss`；无 Bridge/集群/ACL |
| **SMTP Mail Catcher**（`smtp`） | Mailpit / MailHog（RFC 5321/5322） | `:1025` | SMTP / ESMTP + 隐式 SMTPS / `STARTTLS` | 原子 `.eml` 文件 + `index.jsonl` | `swaks`、`net/smtp`、`smtplib`、`nodemailer` | `EHLO`/`SIZE`/`8BITMIME`/`PIPELINING`、宽松 `AUTH` 直通、多收件人、点号反转义、递归 MIME/RFC 2047、中英文 OTP 提取、沙箱 HTML 预览；无外发中继、IMAP/POP3 |
| **RabbitMQ**（`rabbitmq`） | RabbitMQ 3.x（AMQP 0-9-1） | `:5672` | AMQP 0-9-1（含同端口 `amqps`） | `topology.json` + WAL/Snapshot | `amqp091-go`、`pika`、`amqplib`、Spring AMQP | `direct`/`fanout`/`topic`/`headers` 路由、持久化队列、QoS 预取、`Ack`/`Nack`/`Reject`/多跳 DLX、TTL、`Confirm.Select`、`mandatory` 退回；无 AMQP 1.0、Management `:15672`、Streams/Quorum/事务 |
| **NATS**（`nats`） | NATS Server 2.x（Core + JetStream） | `:4222` | NATS Wire（含原地 TLS 升级） | Subject Trie + `history.jsonl` + `jetstream/` | `nats` CLI、`nats.go`、`nats.py`、`nats.js` | `*`/`>` 通配符、Queue Groups、`PUB`/`HPUB` + Headers、Request-Reply、`503 No Responders`、内置 JetStream（Streams/Pull & Push Consumers/Acks/Direct Get/KV 兼容与持久化）；无 Object Store、Mirror/Source、集群 |
| **OTLP Telemetry**（`otlp`） | OpenTelemetry Collector + Prom / Loki | `:4318`（HTTP）<br>`:4317`（gRPC） | OTLP HTTP & gRPC（h2c/TLS）+ Prom Remote Write + Loki Push | 紧凑有界环形存储 + JSONL WAL | OTel SDK、Prometheus、Promtail/Alloy、`curl` | OTLP/HTTP `/v1/{traces,metrics,logs}`、OTLP/gRPC `:4317`、Prom Remote Write、Loki Push（JSON & Snappy Protobuf）及零开销自监控；无 PromQL/TraceQL/LogQL、外部导出管线 |
| **PostgreSQL**（`postgres`） | PostgreSQL 16 / 17 / 18（托管原生） | `:5432` | PG Wire v3（明文 + `SSLRequest` TLS） | 原生 PGDATA + CoW 快照（APFS/reflink） | `psql`、`pgx`、`lib/pq`、`psycopg`、`pg`、JDBC | 100% 原生 SQL/JSONB/事务/外键/索引 + `trust` 零鉴权 + 同端口 SSL/TLS + 亚秒级 CoW 快照与回滚（`clean`/`_last`）；单节点开发态，需本地或自动缓存 PG 运行时 |
| **Webhook Catcher**（`webhook`） | Webhook.site / RequestBin / Beeceptor | `:9789` | HTTP/1.1 & HTTPS | `bodies/*.bin` + `index.jsonl` + `rules.json` + `targets.json` | `curl`、`fetch`、`net/http`、`requests`、`midbox webhook` | 零配置全量捕获、路径规则（状态码/延迟/`fail_first_n`/Challenge 回显）、持久化 Targets 路径映射与自动转发、签名诊断、一键重放与 `webhook wait`；无公网隧道与重型脚本编排 |
| **LLM Replay Proxy**（`llmproxy`） | VCR / Hoverfly / WireMock（LLM 录放） | `:20490` | HTTP/1.1 & HTTPS & WS / WSS（RFC 6455） | `cassettes/<sha256>.json` | OpenAI / Anthropic / Gemini SDK、`curl`、标准 WS 客户端 | 协议无关透传（`/v1/chat/completions`、`/v1/responses`、`/v1/messages` 等）、32 KiB 零缓冲 SSE 流式透传、WS 双向帧录放与离线逐轮回放、自动凭据脱敏、`auto/record/replay` 热切；不做模糊语义匹配、gRPC 双向流与生产路由限流 |
| **Nacos**（`nacos`） | Apache Nacos 3.x / 2.x | `:8848`（HTTP）<br>`:9848`（gRPC） | Nacos HTTP v1/v2/v3 + gRPC v2/v3（h2c/TLS） | 真实托管配置文件（`configs/`）+ JSONL 历史 | `nacos-client` 3.x/2.x、`nacos-sdk-go/v2`、Spring Cloud Alibaba、`curl` | 真实明文配置文件落盘托管、HTTP v1/v2 与 3.x `/v3/{client,admin,console}`、gRPC 能力协商与 3.x 模糊订阅（Fuzzy Watch）、历史回滚、服务发现与全局世界快照 Diff/Canary/Fork 集成；单节点开发态，无集群 Raft 与鉴权 ACL |
| **LiveKit**（`livekit`） | LiveKit Server 1.x（托管原生） | `:7880`（HTTP/WS）<br>`:7881`（ICE/TCP）<br>`:7882`（UDP Mux） | HTTP / WS 信令 + Twirp RoomService + WebRTC ICE/TCP & UDP | 托管原生 `livekit-server` 子进程 + 生成式 `livekit.yaml` | `livekit-client`、`livekit-agents`、`livekit-server-sdk`、`lk` CLI | 零 Docker 原生托管 SFU、内置 `devkey`/`secret` 凭据与 HS256 JWT 签发、Twirp 房间/参与者巡检、`127.0.0.1` 自动回环候选与 `custom_yaml` 深度合并；单节点开发态，不含内置 TURN/Ingress/Egress 集群 |
| **MySQL**（`mysql`） | MySQL 8.4 LTS / 8.0 / 5.7（托管原生） | `:3306` | MySQL Wire v10（明文 + `SSLRequest` TLS） | 原生 InnoDB datadir + CoW 快照（APFS/reflink） | `mysql` CLI、`go-sql-driver/mysql`、`mysql2`、`PyMySQL`、JDBC | 100% 原生 InnoDB SQL/JSON/事务/外键/索引 + 本地免密登录 + 同端口 SSL/TLS + 亚秒级 CoW 快照与回滚（`clean`/`_last`）与跨版本切换自动保护快照；单节点开发态，无主从复制/MGR |

### 全局通用边界

| 能力维度 | 官方组件 | MidBox 状态 | 说明 |
| :--- | :--- | :--- | :--- |
| **分布式集群 / 主从复制 / HA** | 分片、Raft/KRaft、副本故障转移 | **❌ 不支持** | 单进程单节点，刻意不做集群运维；线上高可用环境请切回官方组件（协议兼容无痛切换） |
| **TLS / SSL 同端口自动识别** | 独立 TLS 端口与证书配置 | **✅ 已支持** | **14 款引擎与 Console 均支持明文 + SSL/TLS 同端口共存**（LiveKit 为本机 HTTP/WS 信令 + WebRTC DTLS 媒体）：<br>• 11 款客户端先发包协议（Redis / Kafka / ES / MongoDB / S3 / MQTT 含 WS / Webhook / LLM Replay Proxy 含 WS / RabbitMQ / Nacos HTTP & gRPC / OTLP HTTP & gRPC）及 Console 自动嗅探 TLS ClientHello；<br>• PostgreSQL 通过 `SSLRequest` 协商、NATS 宣告 `tls_available: true` 原地升级、SMTP 同端口支持隐式 SMTPS 与 `STARTTLS`；<br>• 默认在机器级 `~/.midbox/tls/ca.crt`（`MIDBOX_TLS_DIR` 可覆盖）持久化 Dev Root CA（可经 `GET /api/tls/ca.crt` 下载或 `midbox tls trust` 一键信任），按 SNI 动态签发叶子证书，支持自定义 `tls_cert`/`tls_key`，对 mTLS 客户端证书宽松放行 |
| **鉴权 / 认证 / ACL** | 密码、Token、SigV4、SASL、RBAC/ACL | **🟡 宽松直通** | 全部内置引擎与控制面均不做生产级鉴权校验（LiveKit 使用可配置的 `devkey`/`secret` 开发凭据）。注：双向挑战签名协议（如 Kafka/MongoDB 的 SCRAM-SHA-256）因客户端侧会校验由未知密码派生的 `ServerSignature`，无密码服务端无法伪造，其余单向/明文/Token/签名协议均完全直通 |
| **数据隔离与目录备份** | 各自独立数据目录与备份工具 | **✅ 已支持** | 按 Namespace 拆分 `namespaces/<ns>.json` 与 `data/<ns>/<service>/`，拷贝目录即可完整备份 |

---

## 1. Redis

- **服务标识与对标**：`redis` · 对标 Redis 7.2（RESP2） · 默认 `127.0.0.1:6379`（TCP / 同端口自动 TLS `rediss://`）
- **配置参数（`Options`）**：`aof`（bool，默认 `true`）、`fsync`（`everysec`/`always`/`no`，默认 `everysec`）、`aof_rewrite_min_mb`（int `0-1024`，默认 `16`，`0` 禁用）、`aof_rewrite_percentage`（int `0-1000`，默认 `100`，`0` 禁用）、`databases`（int `1-128`，默认 `16`）、`lua_time_limit_ms`（int，默认 `5000`）
- **控制台工作台（`redis`）**：DB 0..N-1 切换、键列表与详情、String 编辑、一键示例数据（`demo`）、手动 AOF 压缩、Quick Start SDK 片段与底部交互式 Redis CLI

| 能力模块 | 官方 Redis 能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **线协议与连接** | RESP2 / RESP3、Inline、Pipeline、`HELLO`、`CLIENT`、`AUTH`（ACL） | **🟡 部分支持** | ✅ 完整 RESP2（单 Bulk 上限 512 MiB）、Inline、Pipeline、`PING`/`ECHO`/`QUIT`/`SELECT`/`INFO`/`TIME`/`DBSIZE`/`FLUSHDB`/`FLUSHALL`/`COMMAND`/`CONFIG`/`CLIENT SETNAME\|GETNAME\|ID\|SETINFO`；零鉴权宽松放行任意 `AUTH <pass>`、`AUTH <user> <pass>` 与 `HELLO 2 AUTH <user> <pass>`；`HELLO` 统一回退 `proto: 2`<br>❌ 不支持 RESP3 原生类型、多用户 `ACL`、`MONITOR`、`SLOWLOG` |
| **Key 与 TTL** | 通用键操作、Glob 匹配、`SCAN`、秒/毫秒过期 | **✅ 已支持** | ✅ `DEL`、`UNLINK`、`EXISTS`、`TYPE`、`KEYS`（`*`/`?`/`[abc]`/`[^a]`/`\x`）、`SCAN`（`MATCH`/`COUNT`/`TYPE`）、`EXPIRE`/`PEXPIRE`/`EXPIREAT`/`PEXPIREAT`/`TTL`/`PTTL`/`PERSIST`、`RENAME`/`RENAMENX`、`COPY`（含 `DB`/`REPLACE`）；每 200 ms 采样 64 键定期清理<br>❌ 不支持 `DUMP`/`RESTORE`、`SORT`、`OBJECT`、`TOUCH` |
| **String** | 读写、条件设值、自增自减、子串、批量操作 | **✅ 已支持** | ✅ `SET`（`NX`/`XX`/`EX`/`PX`/`EXAT`/`PXAT`/`KEEPTTL`/`GET`）、`GET`、`GETEX`、`SETEX`/`PSETEX`、`SETNX`、`MSET`/`MSETNX`/`MGET`、`INCR`/`DECR`/`INCRBY`/`DECRBY`/`INCRBYFLOAT`、`APPEND`、`STRLEN`、`GETSET`、`GETDEL`、`GETRANGE`/`SETRANGE`<br>❌ 不支持 `LCS` |
| **Hash** | 字段读写、计数、扫描 | **✅ 已支持** | ✅ `HSET`/`HMSET`/`HSETNX`、`HGET`/`HMGET`/`HGETALL`、`HDEL`、`HEXISTS`、`HLEN`、`HKEYS`、`HVALS`、`HINCRBY`/`HINCRBYFLOAT`、`HSCAN`<br>❌ 不支持 `HRANDFIELD`、Redis 7.4 字段级过期（`HEXPIRE`） |
| **List** | 双端推弹、范围截断、阻塞弹出 | **✅ 已支持** | ✅ `LPUSH`/`RPUSH`、`LPOP`/`RPOP`（支持 `count`）、`BLPOP`/`BRPOP`（零轮询事件唤醒 + 超时/断连清理）、`LLEN`、`LRANGE`、`LINDEX`、`LSET`、`LREM`、`LTRIM`<br>❌ 不支持 `BLMOVE`/`LMOVE`、`LINSERT`、`LPOS` |
| **Set** | 集合增删、随机弹出、交并差集 | **✅ 已支持** | ✅ `SADD`/`SREM`/`SMEMBERS`/`SISMEMBER`/`SMISMEMBER`/`SCARD`、`SPOP`/`SRANDMEMBER`（支持 `count`）、`SINTER`/`SUNION`/`SDIFF`、`SINTERSTORE`/`SUNIONSTORE`/`SDIFFSTORE`、`SSCAN`<br>❌ 不支持 `SMOVE` |
| **Sorted Set** | SkipList 有序集合、分值/排名范围操作 | **✅ 已支持** | ✅ 索引跳表：`ZADD`（`NX`/`XX`/`GT`/`LT`/`CH`）、`ZREM`、`ZSCORE`、`ZINCRBY`、`ZCARD`、`ZCOUNT`（含开区间 `(` 与 `±inf`）、`ZRANK`/`ZREVRANK`、`ZRANGE`（`WITHSCORES`/`REV`）、`ZREVRANGE`、`ZRANGEBYSCORE`/`ZREVRANGEBYSCORE`（`WITHSCORES`/`LIMIT`）、`ZREMRANGEBYSCORE`/`ZREMRANGEBYRANK`、`ZPOPMIN`/`ZPOPMAX`、`ZINTERSTORE`/`ZUNIONSTORE`（`WEIGHTS`/`AGGREGATE`）、`ZSCAN`<br>❌ 不支持 `ZRANGEBYLEX`、`BZPOPMIN`/`BZPOPMAX` |
| **Lua 脚本与函数** | Lua 5.1（`EVAL`/`EVALSHA`/`SCRIPT`）与 Redis 7 `FUNCTION` | **🟡 部分支持** | ✅ 纯 Go 零 CGO Lua 5.1（`gopher-lua`）：`EVAL`/`EVALSHA`/`EVAL_RO`/`EVALSHA_RO`、`SCRIPT LOAD\|EXISTS\|FLUSH\|KILL`；原子独占执行、SHA1 字节码缓存 + `sync.Pool` 隔离 `fenv`、超时沙箱（`lua_time_limit_ms`）；内置 `redis.call`/`pcall`/`status_reply`/`error_reply`/`sha1hex`/`log`/`replicate_commands`、`cjson`（含 `cjson.null`）、`bit`（LuaBitOp）<br>❌ 不支持 Redis 7 `FUNCTION`/`FCALL`、`SCRIPT DEBUG`、`cmsgpack`/`struct` |
| **Pub/Sub** | 频道订阅、模式订阅、分片订阅 | **✅ 已支持** | ✅ `PUBLISH`、`SUBSCRIBE`、`UNSUBSCRIBE`、`PSUBSCRIBE`、`PUNSUBSCRIBE`、`PUBSUB CHANNELS\|NUMSUB\|NUMPAT`（单订阅者缓冲 256 条，满载丢弃以保护发布吞吐）<br>❌ 不支持分片订阅（`SSUBSCRIBE`/`SPUBLISH`） |
| **事务** | `MULTI`/`EXEC`/`DISCARD` + `WATCH` 乐观锁 | **✅ 已支持** | ✅ 连接级 `MULTI`/`EXEC`/`DISCARD` + `WATCH`/`UNWATCH` 乐观锁（被监视键变更或 `FLUSHDB`/`FLUSHALL` 时 `EXEC` 返回 Null Array 中止）；`EXEC` 持有全局执行锁，与普通写命令及 Lua 脚本互斥实现真正原子执行 |
| **Bitmaps 与 Streams** | 位图运算、事件流与消费组 | **✅ 已支持** | ✅ **Bitmaps**：`SETBIT`、`GETBIT`、`BITCOUNT`（含 `BYTE`/`BIT` 模式）、`BITPOS`、`BITOP`（`AND`/`OR`/`XOR`/`NOT`）<br>✅ **Streams**：`XADD`（`*`/显式 ID/`MAXLEN`）、`XLEN`、`XRANGE`/`XREVRANGE`、`XREAD`（含 `BLOCK`）、`XDEL`、`XTRIM`、`XGROUP CREATE\|DESTROY\|SETID\|DELCONSUMER`、`XREADGROUP`、`XACK`、`XPENDING`、`XINFO STREAM\|GROUPS`（均支持 AOF 持久化） |
| **扩展数据结构** | HyperLogLog、Geo、模块 | **❌ 不支持** | 未实现 `PFADD`/`PFCOUNT`、`GEOADD`/`GEOSEARCH` 及 RedisJSON/RediSearch |
| **持久化与内存** | AOF（含重写）、RDB、`maxmemory` 淘汰 | **🟡 部分支持** | ✅ 原生 RESP2 `appendonly.aof` 追加（支持 Lua Effects Replication 与尾部截断容错）+ 后台非阻塞 Snapshot+Delta 自动重写 + `BGREWRITEAOF`/`SAVE` 原子重写<br>❌ 不支持 RDB（`dump.rdb`）、`maxmemory` 上限与 LRU/LFU 淘汰 |
| **未支持报错行为** | 标准 RESP2 错误 | **✅ 已支持** | 未知命令返回 `-ERR unknown command '<cmd>'`；类型不匹配返回 `-WRONGTYPE ...`；未缓存 SHA 返回 `-NOSCRIPT ...` |

---

## 2. Kafka

- **服务标识与对标**：`kafka` · 对标 Apache Kafka 3.x · 默认 `127.0.0.1:9092`（TCP / 同端口自动 TLS，单帧上限 64 MiB）
- **配置参数（`Options`）**：`num_partitions`（int `1-256`，默认 `3`）、`auto_create_topics`（bool，默认 `true`）、`retention_mb`（int，默认 `256`）、`retention_ms`（int64，默认 `0` 不限）、`fsync`（`none`/`everysec`/`always`，默认 `everysec`）
- **控制台工作台（`stream`）**：Topics & Stream（分区/位置过滤、在线生产、Headers 查看）、Consumer Groups（成员/Offset/Lag 查看与重置）、Quick Start / Runtime（`seed_demo` 与 `kcat`/SDK 示例）及底部 Quick Produce 面板

| 能力模块 | 官方 Kafka 能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **协议探测与元数据** | `ApiVersions`、`Metadata`、`DescribeCluster`、KIP-482 灵活编码 | **✅ 已支持** | ✅ `ApiVersions`（Key 18，v0-v3，>v3 按 KIP-511 返回 `UNSUPPORTED_VERSION` 平滑降级）、`Metadata`（Key 3，v0-v9，支持自动建 Topic）、`DescribeCluster`（Key 60，v0-v1）；全部 **26 个 API** 均支持标准编码与 KIP-482 Flexible 编码 |
| **生产与拉取** | `Produce`、`Fetch`（长轮询/增量 Session）、`ListOffsets` | **✅ 已支持** | ✅ `Produce`（Key 0，v0-v9，含 `acks=0`）、`Fetch`（Key 1，v0-v11，支持 `min_bytes <= 0` 即时返回及 `max_wait_ms` 最长 30 s 长轮询写入唤醒）、`ListOffsets`（Key 2，v0-v5，支持 Earliest `-2` / Latest `-1` / 按时间戳）；默认按 `murmur2(key)` 路由分区<br>🟡 增量 Fetch Session（KIP-227）固定返回 `session_id=0` 全量拉取 |
| **消息格式与压缩** | RecordBatch v2、MessageSet v0/v1、5 种压缩 | **✅ 已支持** | ✅ 写入解码 `RecordBatch v2`（magic 2 + CRC32C + Headers）与旧版 `MessageSet v0/v1`；读取按 Fetch 版本编码；纯 Go 完整支持 `none`（0）、`gzip`（1）、`snappy`（2，兼容 Xerial 分块帧与 Raw 块）、`lz4`（3）、`zstd`（4），内置解压大小上限防护 |
| **Consumer Group 协议** | Classic 消费组协议与 KIP-848 新协议 | **✅ 已支持** | ✅ 完整 Classic 协议：`FindCoordinator`（v0-v3）、`JoinGroup`（v0-v7）、`SyncGroup`（v0-v5，Leader 下发 + Follower 同步）、`Heartbeat`（v0-v4，后台 5 s 清理超时成员）、`LeaveGroup`（v0-v4）、`OffsetCommit`（v0-v8）、`OffsetFetch`（v0-v7）、`DescribeGroups`（v0-v5）、`ListGroups`（v0-v4）、`DeleteGroups`（Key 42，v0-v2）<br>❌ 不支持 KIP-848 新消费组协议（`ConsumerGroupHeartbeat`） |
| **Topic 与管理 API** | `CreateTopics`/`DeleteTopics`/`CreatePartitions`/`*Configs`/`DeleteRecords` | **✅ 已支持** | ✅ 完整支持 `CreateTopics`（Key 19，v0-v5，含 `validate_only` 与 Topic 级配置）、`DeleteTopics`（Key 20，v0-v5）、`CreatePartitions`（Key 37，v0-v3，支持扩容并拒绝缩容）、`DescribeConfigs`（Key 32，v0-v4）、`AlterConfigs`（Key 33，v0-v2）、`IncrementalAlterConfigs`（Key 44，v0-v1）、`DeleteRecords`（Key 21，v0-v2，调整低水位并回收旧段）、`DescribeCluster`（Key 60，v0-v1） |
| **幂等与事务** | `InitProducerId`、序列号去重、多分区事务与 `read_committed` | **🟡 部分支持** | 🟡 实现 `InitProducerId`（Key 22，v0-v4）分配单调 ProducerID 以兼容默认开启幂等参数的现代客户端<br>❌ 不做序列号级去重，不支持事务 API（`AddPartitionsToTxn`/`EndTxn`/`TxnOffsetCommit`）与 `read_committed` 隔离 |
| **日志存储与保留** | 分段日志 + 稀疏索引、按时间/大小淘汰、Log Compaction | **🟡 部分支持** | ✅ 分区级分段日志（默认 16 MiB 段）+ 4 KiB 稀疏索引 + CRC32C 崩坏尾部截断修复；元数据 `metadata.json` 与 `offsets.json` 原子落盘；支持按容量 `retention_mb`/`retention.bytes` 与按时间 `retention_ms`/`retention.ms` 滚动删除旧段（保留活跃热段）<br>❌ 不支持 `cleanup.policy=compact`；单节点固定 `replication_factor=1` |
| **认证与未支持行为** | SASL（PLAIN/SCRAM/OAUTH/GSSAPI）、ACL | **🟡 宽松直通** | ✅ 实现 `SaslHandshake`（Key 17，v1）与 `SaslAuthenticate`（Key 36，v0-v2）：忽略凭据并直接放行 `PLAIN`/`OAUTHBEARER` 等任意单步 SASL 握手<br>❌ 不做真实凭据校验与 ACL；SCRAM 因客户端侧校验服务端密码签名无法无密码伪造；收到未支持 API Key 时关闭连接 |

---

## 3. Elasticsearch

- **服务标识与对标**：`es` · 对标 Elasticsearch 8.14 · 默认 `127.0.0.1:9200`（HTTP/1.1 & HTTPS 同端口自动 TLS，全响应带 `X-Elastic-Product: Elasticsearch`，对外声明 `8.14.0` / Lucene `9.10.0`）
- **配置参数（`Options`）**：`cluster_name`（string，默认 `midbox-es`）、`auto_create_index`（bool，默认 `true`）、`default_size`（int `1-10000`，默认 `10`）、`fsync`（`everysec`/`always`/`no`，默认 `everysec`）
- **控制台工作台（`search`）**：Dev Console（类 Kibana 请求面板 + 表格/JSON/Raw 视图与模板）、Indices（索引/Mapping/抽样文档管理）、Quick Start / Runtime（`seed_demo`、手动 `compact` 与 SDK 示例）及底部快速搜索栏

| 能力模块 | 官方 Elasticsearch 能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **集群与 `_cat` 监控** | `/`、`_cluster/health`、`_cat/indices`、`_cat/health`、`_nodes` | **✅ 已支持** | ✅ `GET/HEAD /`、`GET /_cluster/health[/{index}]`、`GET /_cat/indices[/{index}]`（`?v` / `?format=json` / ES v8 `Accept` 头）、`GET /_cat/health`<br>❌ 不支持 `_nodes`、`_cluster/stats`、`_tasks` |
| **索引、Mapping 与 Alias** | 索引 CRUD、`_mapping`、`_settings`、`_aliases`、`_refresh`、`_reindex`、模板与 ILM | **✅ 已支持** | ✅ `PUT/DELETE/HEAD/GET /{index}`（支持通配符删除）、`GET/PUT/POST /{index}/_mapping`、`GET/PUT /{index}/_settings`（持久化动态配置）、`GET/POST /_aliases`、`POST /_refresh`（实时可见）、`POST /_reindex`（跨索引迁移含查询过滤）；动态推断 `text`（自动附带 `.keyword`）、`keyword`/`long`/`double`/`boolean`/`date`/`object`/`nested`<br>❌ 不支持 `_index_template`、`_ilm` |
| **文档 CRUD 与批处理** | `_doc`、`_create`、`_source`、`_update`、`_bulk`、`_mget`、`_msearch`、`_update_by_query` | **✅ 已支持** | ✅ `_doc` 自动/指定 ID 写入、`?op_type=create`、`_create`、`GET/HEAD/DELETE`、`_source`、`_update`（`doc` 局部合并 + `doc_as_upsert`）、NDJSON `/_bulk`（单请求 64 MiB / 单行 16 MiB，含 `index`/`create`/`update`/`delete`）、`/_mget`、NDJSON `/_msearch`（含 `/{index}/_msearch`）、`_count`、`_delete_by_query`、`_update_by_query`（支持 `doc`/字段更新与 `query` 过滤）<br>❌ 不支持 Painless `script` 更新与 `_ingest` 管道 |
| **分词与相关性打分** | Lucene BM25、内置/自定义 Analyzer、`_analyze`、IK/Kuromoji 插件 | **🟡 部分支持** | ✅ Lucene BM25（`k1=1.2, b=0.75`）；内置 Unicode + CJK 分词器（英文小写分词 + 中日韩单字 unigram 与双字 bigram，开箱即用中文全文检索与短语匹配）；支持 `POST /_analyze` 与 `/{index}/_analyze` 分词调试接口<br>❌ 不支持自定义 Analyzer/Synonym/Stemmer、IK 等外部分词插件 |
| **Query DSL 全文与过滤** | 完整 Query DSL（全文、精确、布尔、范围、嵌套、向量、地理、脚本） | **🟡 部分支持** | ✅ **19 种高频查询**：`match_all`、`match_none`、`match`（`operator`/`fuzziness: AUTO\|0\|1\|2`/`boost`/`minimum_should_match`）、`match_phrase`（`slop`）、`multi_match`（`best/most/cross_fields`/`phrase`/`phrase_prefix`/`^boost`/`tie_breaker`）、`fuzzy`（顶层编辑距离模糊查询）、`simple_query_string`（`+`/`\|`/`-`/`"phrase"`/`*` 前缀与 UTF-8 词法）、`nested`（逐对象独立作用域匹配，支持 `score_mode`）、`term`/`terms`、`range`（数值/日期含 `now-7d` 表达式）、`prefix`、`wildcard`、`regexp`、`exists`、`ids`、`query_string`（含 `?q=`）、`bool`（`must`/`should`/`filter`/`must_not`）、`constant_score`<br>❌ 不支持 `has_child`/`has_parent`、`geo_*`、`knn`/`dense_vector`、`script_score`/`function_score`、Painless、`span_*`、`percolate`、`more_like_this` |
| **分页、排序与高亮** | `from`/`size`、`sort`、`_source`、`highlight`、`scroll`/`search_after`/`PIT` | **✅ 已支持** | ✅ `from`/`size`、`sort`（`_score`/`_id`/`_doc`/字段，返回 `sort` 值）、`search_after` 深度游标分页、`POST /_search?scroll=...` + `POST /_search/scroll` + `DELETE /_search/scroll`（含 TTL 过期清理）、`_source`（bool/数组/通配符 `includes`/`excludes`）、`highlight`（含 CJK 区间合并）、`track_total_hits`<br>❌ 不支持 `_pit`（Point-in-Time）、`suggest` 自动补全 |
| **Aggregations 聚合** | Bucket / Metric / Pipeline 全套聚合 | **✅ 已支持** | ✅ **16 种高频聚合**且支持嵌套子聚合：Bucket（`terms`、`histogram`、`range`、`date_histogram`、`date_range`、`filter`、`filters`）、Metric（`avg`、`sum`、`min`、`max`、`stats`、`extended_stats`、`percentiles`、`cardinality` 精确去重、`top_hits`）<br>❌ 不支持 `composite`、`nested` 聚合及 Pipeline 聚合 |
| **持久化与未支持行为** | Lucene Segment 刷盘、`_snapshot`、`_security` | **🟡 部分支持** | ✅ `wal.jsonl` 追加 + 满 4 MiB / 5,000 写自动原子压缩为 `snapshot.json`；零鉴权忽略任意 `Authorization`（Basic/ApiKey/Bearer）头，并实现 `GET /_security/_authenticate` 返回默认 superuser 响应<br>❌ 不支持 `_snapshot`、真实安全鉴权；未支持路由返回 `404 no_handler_found`，未支持 Query 或未知聚合返回 `400 parsing_exception` |

---

## 4. MongoDB

- **服务标识与对标**：`mongo` · 对标 MongoDB 7.0（Wire v21） · 默认 `127.0.0.1:27017`（TCP / 同端口自动 TLS，连接串 `mongodb://127.0.0.1:27017/test`）
- **配置参数（`Options`）**：`default_db`（string，默认 `test`）、`fsync`（`everysec`/`always`/`no`，默认 `everysec`）、`max_bson_mb`（int `1-128`，默认 `16`）；另支持可选高级键 `ttl_interval_ms`（默认 `1000`）
- **控制台工作台（`document`）**：Collections（多库切换、集合/索引管理、卡片与表格文档编辑）、Query & Pipeline（Find / Aggregate / 原始命令执行）、Quick Start / Runtime（`seed_demo`、手动 `compact` 与驱动示例）及底部 Quick Command 面板

| 能力模块 | 官方 MongoDB 能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **Wire 协议与 BSON** | `OP_MSG`、`OP_QUERY`、`OP_COMPRESSED`、完整 BSON v1.1 | **✅ 已支持** | ✅ `OP_MSG`（2013，Section Kind 0 Body + Kind 1 Document Sequence + `moreToCome` + 可选 CRC32C）、`OP_COMPRESSED`（2012，`noop`/`snappy`/`zlib`/`zstd` 与 `hello` 压缩协商，拒绝嵌套并防 OOM）+ 握手用 `OP_QUERY`/`OP_REPLY`（声明 `7.0.14-midbox` / `wire 21`）；完整 17 种 BSON 类型（含保序 Document、12 字节 ObjectID、DateTime、Regex、Decimal128、MinKey/MaxKey）与 Extended JSON |
| **握手、库与集合命令** | `hello`/`isMaster`/`ping`/`buildInfo`/`list*`/`create`/`drop`/`renameCollection`/`explain` | **✅ 已支持** | ✅ 共实现 **37 个命令**：`hello`、`isMaster`、`ping`、`buildInfo`、`getParameter`、`hostInfo`、`whatsmyuri`、`endSessions`、`getnonce`、`authenticate`、`saslStart`、`saslContinue`、`connectionStatus`、`getLog`、`serverStatus`、`listDatabases`、`listCollections`、`create`、`drop`、`dropDatabase`、`renameCollection`（支持 `dropTarget`）、`collStats`、`dbStats`、`explain`（只读返回 `IXSCAN` / `COLLSCAN` 计划与统计）<br>❌ 不支持 Views、Capped/Time-Series 集合、GridFS、MongoDB 8.0 `bulkWrite` |
| **文档 CRUD 与游标** | `insert`/`find`/`getMore`/`killCursors`/`update`/`findAndModify`/`delete`/`count`/`distinct` | **✅ 已支持** | ✅ 完整支持以上全部命令：含 `ordered`、`upsert`、`multi`、负数 `limit` 单批、`batchSize: 0` 延迟拉取、服务端游标（10 分钟空闲回收）以及整文档替换与聚合管道更新 |
| **查询过滤操作符** | 逻辑、比较、元素、正则、数组、表达式与地理/全文 | **✅ 已支持** | ✅ `$and`/`$or`/`$nor`/`$not`/`$comment`、`$eq`/`$ne`/`$gt`/`$gte`/`$lt`/`$lte`/`$in`/`$nin`、`$exists`/`$type`/`$regex`（`i`/`m`/`s`）、`$size`/`$all`/`$elemMatch`、`$expr`（执行完整聚合表达式）、`$mod` 及点号嵌套/数组元素路径匹配<br>❌ 不支持 `$where`、`$jsonSchema`、`$text`、`$geoWithin`/`$near`、`$bits*` |
| **更新操作符** | 字段更新、数组增删排序截断、定位更新符 | **✅ 已支持** | ✅ `$set`/`$setOnInsert`/`$unset`/`$inc`/`$mul`/`$min`/`$max`/`$rename`/`$currentDate`、`$push`（`$each`/`$position`/`$sort`/`$slice`）、`$addToSet`（`$each`）、`$pull`/`$pullAll`/`$pop`、数组定位符（`$` / `$[]` / `$[<id>]` + `arrayFilters`）以及聚合管道更新<br>❌ 不支持 `$bit` |
| **聚合管道（Aggregate）** | 完整 Pipeline 阶段与表达式引擎 | **✅ 已支持** | ✅ **21 个阶段**（`$set` 为 `$addFields` 别名、`$replaceWith` 为 `$replaceRoot` 简写）：`$match`、`$project`、`$addFields`/`$set`、`$unset`、`$sort`、`$skip`、`$limit`、`$count`、`$unwind`、`$group`（9 累加器：`$sum`/`$avg`/`$min`/`$max`/`$push`/`$addToSet`/`$first`/`$last`/`$count`）、`$sortByCount`、`$lookup`（等值哈希连接与 `let` + 子 `pipeline`）、`$facet`、`$bucket`、`$out`、`$merge`、`$unionWith`、`$replaceRoot`/`$replaceWith`、`$sample`；支持常用算术/字符串/条件/比较表达式与 `$$ROOT`<br>❌ 不支持 `$bucketAuto`、`$graphLookup`、`$redact` |
| **索引能力** | B-Tree 范围/复合/唯一/多键/TTL/全文/地理/部分索引 | **🟡 部分支持** | ✅ `createIndexes`/`listIndexes`/`dropIndexes`；支持 `_id` 与单键/复合/数组多键（Multikey）内存等值哈希索引、`unique: true` 唯一约束（冲突返回 `E11000 DuplicateKey`），以及 **TTL 索引**（`expireAfterSeconds` + 后台按 `ttl_interval_ms` 周期自动清理并写 WAL）<br>❌ 不支持 B-Tree 范围扫描（范围查询回退集合扫描）、`$text` 全文索引、`2dsphere` 地理索引、部分/稀疏/通配符索引与 Collation |
| **事务、变更流与认证** | 多文档 ACID 事务、Change Streams、SCRAM/PLAIN 认证 | **🟡 宽松直通** | ✅ 零鉴权实现 `getnonce`、`authenticate`、`saslStart`/`saslContinue`，忽略凭据直接放行 `PLAIN`/`MONGODB-X509`/`MONGODB-AWS`/旧版 `authenticate`<br>❌ 未实现多文档事务、`startTransaction`/`commitTransaction`/`abortTransaction`、`$changeStream`、Replica Set/Oplog；SCRAM-SHA-256/1 因客户端校验服务端密码签名无法无密码直通 |
| **持久化与未支持行为** | WiredTiger 引擎、标准错误码 | **🟡 部分支持** | ✅ CRC32 二进制 `mongo.wal` 追加（重启自动截断坏尾）+ `mongo.snap` 原子压缩快照；未知命令返回 `code 59 CommandNotFound`，未支持操作符/阶段返回 `code 2 BadValue` |

---

## 5. S3 Storage

- **服务标识与对标**：`s3` · 对标 AWS S3 / MinIO · 默认 `127.0.0.1:9000`（HTTP/1.1 & HTTPS 同端口自动 TLS）
- **配置参数（`Options`）**：`region`（string，默认 `us-east-1`）
- **控制台工作台（`storage`）**：Objects（前缀目录树、上传/删除、256 KiB 内文本/JSON/图片在线预览、一键生成预签名 URL）、Buckets（桶列表/容量/CORS 管理）、Quick Start / Runtime（`seed_demo` 与 `aws`/SDK 示例）

| 能力模块 | 官方 S3 能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **URL 路由与 CORS** | Path-Style、Virtual-Hosted-Style、Bucket CORS | **✅ 已支持** | ✅ 同时支持 Path-Style 与 Virtual-Hosted-Style（`<bucket>.localhost` / `*.s3.*` / 已有桶名子域）；完整 `Get/Put/DeleteBucketCors` + 本地开发默认 CORS 与 `OPTIONS` 预检 |
| **Bucket 生命周期** | `ListBuckets`、`Create/Delete/HeadBucket`、`GetBucketLocation` | **✅ 已支持** | ✅ 完整实现上述全部接口并校验 3-63 字符标准桶名规范（HTTP `DeleteBucket` 要求空桶，控制台支持 `force` 强删） |
| **Object 列表与批量删** | `ListObjects` v1/v2（`prefix`/`delimiter`/`max-keys`/分页）、`DeleteObjects` | **✅ 已支持** | ✅ 完整实现 v1（`marker`）与 v2（`list-type=2`/`continuation-token`/`start-after`/`CommonPrefixes`），以及 `POST ?delete` 批量删除（含 `Quiet` 模式） |
| **Object CRUD / Copy / Range** | `Put/Get/Head/Delete/CopyObject`、条件请求、Range、附加校验和、响应头覆写 | **✅ 已支持** | ✅ 流式零缓冲读写 + 实时 MD5 ETag + `x-amz-meta-*` + `x-amz-content-sha256` + `aws-chunked` 解包；支持附加流式校验和（`CRC32`/`CRC32C`/`SHA1`/`SHA256`，含 `aws-chunked` trailer 校验与不匹配 `400 BadDigest`）；支持 `CopyObject`（含 `REPLACE` 元数据）、单段与多段 `Range`（`206`/`multipart/byteranges`/`416`）、完整 RFC 9110 条件请求（`If-Match` `412`、`If-None-Match` `304`、`If-Modified-Since` `304`、`If-Unmodified-Since` `412`）与 `response-content-*` 查询参数覆写 |
| **Multipart 分片上传** | Create / UploadPart / UploadPartCopy / Complete / Abort / ListParts / ListUploads | **✅ 已支持** | ✅ 完整 7 个分片接口（分片号 `1-10000`），支持 `UploadPartCopy`（含 `X-Amz-Copy-Source-Range`），流式合并并生成标准复合 `<md5>-<parts>` ETag |
| **鉴权与预签名** | AWS SigV4 Header、Query 预签名 URL、浏览器 POST 表单上传、STS / IAM / ACL / Policy | **🟡 宽松直通** | ✅ 零鉴权模式：任意 `Authorization`（SigV4/SigV2）、`X-Amz-Security-Token`、任意密钥签名的预签名 URL、浏览器 `multipart/form-data` POST（含任意 `Policy`/`X-Amz-Signature`）及匿名请求均直接放行；控制台支持生成标准格式预签名 URL；保留 `aws-chunked` 解包与附加数据校验和<br>❌ 刻意不做签名/过期/Policy/ACL/IAM 校验 |
| **高级对象治理** | Versioning、Tagging、Object Lock/WORM、Lifecycle、Replication、SSE、S3 Select | **🟡 部分支持** | ✅ **Object Versioning**：`GET/PUT ?versioning`（`Enabled`/`Suspended`）、按 `?versionId` 精确读/删历史版本、无 `versionId` 删除自动生成 `DeleteMarker`、`GET ?versions` 列出对象版本与删除标记（含分页）<br>✅ **Object Tagging**：`GET/PUT/DELETE ?tagging`、`x-amz-tagging` 上传头与 `x-amz-tagging-count` 响应头（支持按 `versionId` 与元数据日志持久化）<br>❌ 不支持 Object Lock/WORM、Lifecycle（`?lifecycle`）、事件通知、Replication、SSE-S3/KMS/C、S3 Select |
| **持久化与未支持行为** | 持久化实体与标准 S3 XML 错误码 | **✅ 已支持** | ✅ 实体落 `blobs/<bucket>/<sha256(key)>`，元数据日志 `meta/bucket-*.jsonl` 自动原子压缩；未支持方法/子资源返回 `405 MethodNotAllowed`，缺失返回 `404 NoSuchBucket`/`NoSuchKey` |

---

## 6. MQTT Broker

- **服务标识与对标**：`mqtt` · 对标 Mosquitto / EMQX（v3.1.1 & v5.0） · 默认 `127.0.0.1:1883`（同端口自动识别 TCP、`mqtts://`、RFC 6455 WebSocket `ws://127.0.0.1:1883/mqtt` 与 `wss://`）
- **配置参数（`Options`）**：`max_message_ring`（int `50-50000`，默认 `1000`）、`persist_retained`（bool，默认 `true`）、`persist_sessions`（bool，默认 `true`）、`sys_interval_sec`（int，默认 `10`，`0` 禁用）
- **控制台工作台（`pubsub`）**：Live Stream（通配符实时流 + 在线发布）、Retained（保留消息浏览与删除）、Clients & Subs（在线客户端/持久会话查看与踢下线）、Quick Start / Runtime（`seed_demo` 与 TCP/WS 示例）及底部 Quick Publish 面板

| 能力模块 | 官方 Broker 能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **协议版本与传输** | MQTT v3.1 / v3.1.1 / v5.0、TCP、WebSocket、TLS/WSS | **✅ 已支持** | ✅ 完整 MQTT **v3.1.1**（版本 4）与 **v5.0**（版本 5）全套核心报文（单包上限 16 MiB），单端口自动识别 TCP、`mqtts://`、RFC 6455 WebSocket `/mqtt` 与 `wss://`（协商 `mqtt`/`mqttv3.1`）<br>❌ 不支持过时的 MQTT v3.1（版本 3，返回 `CONNACK 0x01`） |
| **QoS 与路由匹配** | QoS 0/1/2、`+`/`#` 通配符、`$` 主题隔离、`$share/` 共享订阅 | **✅ 已支持** | ✅ QoS 0 / QoS 1（`PUBACK`）/ QoS 2（四步 `PUBREC`/`PUBREL`/`PUBCOMP` + 去重）；Topic Trie 支持 `+`/`#` 与 `$` 根级隔离；支持 `$share/{group}/{filter}` 在线成员轮询分发 |
| **Retained 与 LWT 遗嘱** | Retained 消息存储/过期/清除、异常断连 LWT、延迟遗嘱 | **✅ 已支持** | ✅ Retained 增删、新订阅推送、v5 `MessageExpiryInterval` 过期过滤与 `retained.json` 原子持久化；异常断连或 v5 `0x04 DisconnectWithWill` 触发 LWT，完整支持 v5 `WillDelayInterval` 延迟发布（按 `min(WillDelayInterval, SessionExpiryInterval)` 倒计时，期间同 ClientID 重连自动取消） |
| **会话管理、持久化与流控** | CleanSession/CleanStart、离线队列持久化、会话过期回收、KeepAlive、QoS 重传与流控 | **✅ 已支持** | ✅ v3.1.1 `CleanSession=0` 与 v5 `SessionExpiryInterval > 0` 保留订阅与最多 1,000 条离线 QoS 1/2 消息（重连回放），开启 `persist_sessions` 时经 `sessions.json` 防抖原子持久化，重启自动恢复；后台按 `SessionExpiryInterval` 到期清理离线会话；支持同 ClientID 接管（v5 发 `ReasonSessionTakenOver`）与 `1.5 * keepAlive` 超时断连；支持同连接内 QoS 1（`DUP=true`）/ QoS 2（`PUBREL`）定时重传与 v5 `ReceiveMaximum` 窗口流控及 FIFO 续发 |
| **MQTT 5.0 属性与 `$SYS`** | 完整 v5 属性、TopicAlias、订阅选项、`$SYS/broker/*` | **✅ 已支持** | ✅ `PayloadFormatIndicator`、`MessageExpiryInterval`、`ContentType`、`ResponseTopic`、`CorrelationData`、`SubscriptionIdentifier`、`SessionExpiryInterval`、`AssignedClientID`、`TopicAlias`（上限 64）、`UserProperties`、订阅选项 `NoLocal`/`RetainAsPublished`/`RetainHandling`（0/1/2），以及 7 项 `$SYS/broker/*` 遥测主题 |
| **认证、ACL 与桥接** | 用户名密码、v5 `AUTH` 增强认证、Topic ACL、Bridge/规则引擎 | **🟡 宽松直通** | ✅ 零鉴权模式：`CONNECT` 携带任意 `username`/`password` 或匿名一律放行，MQTT v5.0 `AUTH`（packet 15）直接回复成功（`0x00`）<br>❌ 不做真实密码校验、Topic 维度 ACL、Broker Bridge、集群与 Webhook 转发 |
| **未支持报错行为** | 标准 `CONNACK` / `SUBACK` / `DISCONNECT` 原因码 | **✅ 已支持** | 不支持协议版本返回 `0x01`/`0x84`；非法 Topic Filter 在 `SUBACK` 返回 `0x80`/`0x8F`；畸形报文按协议错误断连 |

---

## 7. SMTP Mail Catcher

- **服务标识与对标**：`smtp` · 对标 Mailpit / MailHog（RFC 5321/5322） · 默认 `127.0.0.1:1025`（同端口自动识别明文 SMTP/ESMTP、隐式 SMTPS 与 `STARTTLS` 升级）
- **配置参数（`Options`）**：`max_messages`（int `10-50000`，默认 `500`）、`max_size_mb`（int `1-100`，默认 `10`）、`persist`（bool，默认 `true`）、`starttls`（bool，默认 `false`，是否在 `EHLO` 宣告 `250-STARTTLS`）
- **控制台工作台（`mail`）**：Inbox（SplitBrowser 列表 + 沙箱 `<iframe sandbox="">` HTML 预览 / 纯文本 / Headers / Raw `.eml` / 附件下载 / 一键复制 OTP 验证码）、Send Test Email 抽屉与 Quick Start（`seed_demo` 及 Go/Python/Node/`swaks` 示例）

| 能力模块 | 官方 SMTP / Mailpit 能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **ESMTP 命令与状态机** | `HELO`/`EHLO`、`MAIL FROM`、`RCPT TO`、`DATA`、`RSET`、`NOOP`、`VRFY`、`HELP`、`QUIT` | **✅ 已支持** | ✅ 完整支持以上全部命令；`EHLO` 声明 `SIZE`、`8BITMIME`、`PIPELINING`、`AUTH PLAIN LOGIN CRAM-MD5 XOAUTH2 ANONYMOUS`；支持 `MAIL FROM` 的 `SIZE=`/`BODY=` 与空发件人 `<>`、多 `RCPT TO`、RFC 5321 点号反转义（dot-unstuffing）、有界行内存防护与严格 EOF 校验（未以 `\r\n.\r\n` 结束时不落盘截断邮件） |
| **认证、TLS 与大小限制** | `AUTH`、`STARTTLS`/SMTPS、`SIZE` 限制 | **🟡 宽松直通** | ✅ 零鉴权模式：匿名直接发信，宽松接受任意凭据的 `AUTH PLAIN`/`LOGIN`/`CRAM-MD5`/`XOAUTH2`/`ANONYMOUS`（一律返回 `235`）；同端口自动识别隐式 SMTPS 且始终受理 `STARTTLS` 升级（`starttls=true` 时在 `EHLO` 宣告 `250-STARTTLS`）；严格执行 `max_size_mb`（超限返回 `552`）<br>❌ 不做真实密码校验 |
| **MIME 解析与 OTP 提取** | 多层 Multipart、编码解码、附件下载、验证码识别 | **✅ 已支持** | ✅ 纯标准库解析 RFC 2047 UTF-8/Latin-1 邮件头、递归 Multipart（提取 `text/plain`、`text/html` 与附件）、`base64`/`quoted-printable` 解码、安全附件下载（防路径穿越）及中英文 4-8 位 OTP 验证码自动提取 |
| **存储、外发与收件协议** | 邮件持久化、SMTP 外发中继、IMAP/POP3 | **🟡 部分支持** | ✅ 开启 `persist` 时原子落盘 `<DataDir>/messages/<id>.eml` + `index.jsonl` 索引，支持启动恢复、按 `max_messages` 自动淘汰与索引压缩<br>❌ 仅本地捕获不执行真实 MX/SMTP 外发中继，不支持 DKIM/SPF/DMARC 校验与 IMAP/POP3 |
| **未支持报错行为** | RFC 5321 标准响应码 | **✅ 已支持** | 未知命令返回 `500`、参数错误 `501`、命令顺序错 `503`、超大小上限 `552` |

---

## 8. RabbitMQ

- **服务标识与对标**：`rabbitmq` · 对标 RabbitMQ 3.x（AMQP 0-9-1） · 默认 `127.0.0.1:5672`（同端口自动识别明文 `amqp://` 与 TLS `amqps://`）
- **配置参数（`Options`）**：`vhost`（string，默认 `/`）、`max_queue_messages`（int `100-5000000`，默认 `100000`）、`fsync`（`everysec`/`always`/`no`，默认 `everysec`）
- **控制台工作台（`amqp`）**：Queues（无损 Peek / 绑定 / 清空 / 删除 / 新建队列）、Exchanges（绑定管理 / 新建交换机）、Publish & Live Activity、Quick Start（`seed_demo`、活跃连接与 `amqp091-go`/`pika`/`amqplib`/Spring AMQP 示例）及底部 `⌘J` Quick Publish 面板

| 能力模块 | 官方 RabbitMQ 能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **线协议、帧与多路复用** | AMQP 0-9-1 帧编解码、Field Table、Channel 多路复用、Heartbeat、认证 | **✅ 已支持** | ✅ 完整 `AMQP\x00\x00\x09\x01` 握手、`Method`/`Header`/`Body`/`Heartbeat` 帧与 `0xCE` 帧尾校验、16 种 Field Table/Array 类型（嵌套深度上限 32）、全套 14 项 `BasicProperties`、多路复用 `Channel.Open`/`Flow`/`Close`、`Connection.Tune` 心跳；零鉴权宽松放行任意 `PLAIN`/`AMQPLAIN`/`EXTERNAL` 凭据及任意客户端 `vhost` |
| **Exchange 与路由** | `direct`/`fanout`/`topic`/`headers`、内置交换机、E2E 绑定 | **✅ 已支持** | ✅ 内置 `""`、`amq.direct`、`amq.fanout`、`amq.topic`、`amq.headers`；完整支持 `direct`、`fanout`、`topic`（`*`/`#` 通配符）与 `headers`（`x-match: all/any` 与跨类型数值比较）；支持 `Exchange.Declare`/`Delete`（`passive`/`durable`/`auto-delete`/`internal`）<br>❌ 不支持 Exchange-to-Exchange（`Exchange.Bind`）与 Alternate Exchange |
| **Queue、消费与 QoS** | 队列属性、`Basic.Publish`/`Get`/`Consume`/`Cancel`、`Basic.Qos`、`Ack`/`Nack`/`Reject`/`Recover` | **✅ 已支持** | ✅ 支持自动命名 `amq.gen-*`、`durable`/`exclusive`/`auto-delete`、`Queue.Bind`/`Unbind`/`Purge`/`Delete`；支持多帧 `Basic.Publish` 与 `mandatory` 未路由 `Basic.Return`、消费者轮询派发、单连接 FIFO 投递保序（严格单调 `deliveryTag` 及 `Consume-Ok`/`Recover-Ok` 顺序保证）、单消费者与 Channel 级 `Basic.Qos` 预取、`Ack`/`Nack`/`Reject`（`multiple`/`requeue`）与 `Basic.Recover` |
| **Publisher Confirms、TTL 与 DLX** | `Confirm.Select`、消息/队列 TTL、死信交换机（`x-dead-letter-*`） | **✅ 已支持** | ✅ 支持 `Confirm.Select` 同步发布确认、`x-message-ttl` 与单条消息 `expiration` 过期清理，以及 `x-dead-letter-exchange`/`x-dead-letter-routing-key` 死信转发（写入 `x-death` 并在多跳 DLX 中保留 `x-first-death-*`，最大跳数 8） |
| **高阶特性与管理面** | AMQP 1.0、Quorum/Stream/Priority 队列、事务 `Tx.*`、Management HTTP `:15672` | **❌ 不支持** | 未实现 AMQP 1.0、独立 `:5671` 端口（TLS 直接复用 `:5672` 同端口自动识别）、Quorum/Stream/Priority 队列、`Tx.Select/Commit/Rollback`、Management HTTP API `:15672`（由 MidBox 统一控制台取代）、Federation/Shovel 与集群 |
| **持久化与未支持行为** | 拓扑与消息持久化、标准 AMQP 错误码 | **✅ 已支持** | ✅ 原子 `topology.json` + JSONL WAL（`messages.wal`）与原子快照压缩（`messages.snap`，支持最大 64 MiB 单条消息重放）；标准 AMQP 错误码：`403 ACCESS_REFUSED`、`404 NOT_FOUND`、`405 RESOURCE_LOCKED`、`406 PRECONDITION_FAILED`、`501 FRAME_ERROR`、`504 CHANNEL_ERROR`、`505 UNEXPECTED_FRAME` |

---

## 9. NATS

- **服务标识与对标**：`nats` · 对标 NATS Server 2.x（Core + JetStream） · 默认 `127.0.0.1:4222`（NATS Wire 协议，支持 `tls_available: true` 原地 TLS 升级）
- **配置参数（`Options`）**：`jetstream`（bool，默认 `true`，启用内置 JetStream）、`max_payload_kb`（int `64-65536`，默认 `1024`）、`max_message_ring`（int `50-50000`，默认 `1000`）、`persist_history`（bool，默认 `true`）
- **控制台工作台（`nats`）**：Live Stream（Subject 通配符过滤、Headers/Payload/Reply-To 抽屉、在线 Publish 与 Request-Reply 测试器）、Subscriptions、Clients（支持 Kick）、Quick Start（`seed_demo` 及 `nats` CLI / `nats.go` / `nats.py` / `nats.js` 示例）及底部 `⌘J` Quick Publish 面板

| 能力模块 | 官方 NATS Server 能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **连接与认证** | `INFO`/`CONNECT`、`PING`/`PONG`、`auth_token`、`user`/`pass`、NKey/JWT/TLS | **🟡 宽松直通** | ✅ 完整 `INFO`/`CONNECT` 握手（宣告 `tls_available: true` 与 `jetstream: true` 并支持原地 TLS 升级）、`PING`/`PONG` 保活、`verbose`/`pedantic`/`echo`/`headers`/`no_responders` 选项；零鉴权模式（`auth_required: false`），忽略并放行任意 `auth_token`/`user`/`pass`/`jwt`/`sig`/`nkey`<br>❌ 不做真实校验、Account 多租户与 WebSocket |
| **Subject 路由与 Queue Group** | 零分配 `*`/`>` 通配符、Queue Group 负载均衡、`UNSUB <sid> <max_msgs>` | **✅ 已支持** | ✅ Subject Trie 支持 `*`（单段）与 `>`（尾段）通配符、Queue Group 轮询分发（含并发 `max_msgs` 耗尽自动回退其他在线成员不丢消息）、`echo:false` 自发屏蔽与 `UNSUB <sid> [max_msgs]` 自动退订 |
| **Headers 与 Request-Reply** | `PUB`/`HPUB`、`MSG`/`HMSG`、`NATS/1.0` Headers、`503 No Responders` | **✅ 已支持** | ✅ 完整 `PUB`/`HPUB` 与 `MSG`/`HMSG` 编解码、严格校验 `NATS/1.0` 头块与 `max_payload_kb` 上限、向未声明 `headers:true` 的订阅者自动降级为 `MSG`、支持 Reply-To 请求-响应及无订阅者时即时返回 `503 No Responders` `HMSG` |
| **JetStream（Streams / Consumers / KV）** | `$JS.API.*` Streams、Pull/Push Consumers、Acks、Direct Get、KV、Object Store、Mirror/Source | **🟡 部分支持** | ✅ **Streams**：`INFO` 宣告 `jetstream: true`、`$JS.API.INFO`、`$JS.API.STREAM.{CREATE,UPDATE,INFO,DELETE,NAMES,LIST,PURGE,MSG.GET,MSG.DELETE}`；Subject 重叠检测、幂等建流、`limits`/`workqueue`/`interest` 保留策略、`max_msgs`/`max_bytes`/`max_age`/`max_msgs_per_subject`/`max_msg_size`/`discard`、发布 CAS 校验（`Nats-Expected-Stream`/`Last-Msg-Id`/`Last-Sequence`/`Last-Subject-Sequence`）、`Nats-Msg-Id` 去重窗口、`Nats-Rollup`、`Nats-TTL` 与 Direct Get（`$JS.API.DIRECT.GET.*`）<br>✅ **Pull/Push Consumers 与 Acks**：`$JS.API.CONSUMER.{CREATE,DURABLE.CREATE,INFO,DELETE,NAMES,LIST,MSG.NEXT}`，支持全部 6 种 `deliver_policy`、`filter_subject`/`filter_subjects`、`deliver_subject` + `deliver_group` 队列组隔离、`headers_only`、`max_ack_pending`、`ack_wait` 重投、Pull `batch`/`expires`/`no_wait`/`max_bytes`/`idle_heartbeat` 及 `$JS.ACK.*`（`+ACK`/`-NAK` 延迟/`+WPI`/`+TERM`/`+NXT`/`AckSync`）<br>✅ **持久化与 KV 兼容**：文件型 Stream、消息、去重窗口、KV Bucket 与 Durable Consumer Ack Floor 原子持久化至 `<data_dir>/jetstream/{meta.json,streams/*.jsonl}` 并支持重启恢复；原生兼容 NATS Key-Value（`KV_<bucket>` / `$KV.<bucket>.>` 的 `Create`/`Update` CAS/`Get`/`Delete`/`Purge`/`History`/`Keys`/`Watch`）<br>❌ 不支持 Object Store、Stream Mirror/Source、Republish、Subject Mapping、Consumer Pause/Priority Groups 与多副本 Raft |
| **拓扑扩展** | Leaf Nodes、Gateways、Supercluster | **❌ 不支持** | 单进程单节点开发态；不实现 Leaf Nodes、Gateways 与集群复制 |
| **未支持报错行为** | 标准 `-ERR` 与 `$JS.API.*` 错误 JSON | **✅ 已支持** | 未知指令返回 `-ERR 'Unknown Protocol Operation'`，非法 Subject/Header 返回 `-ERR 'Invalid Subject'`/`-ERR 'Invalid Header'`，超载荷返回 `-ERR 'Maximum Payload Violation'`；JetStream API 冲突/缺失返回标准 `err_code`（如 `10058`/`10059`/`10060`/`10065`/`10070`/`10071`）与 `404`/`405`/`408` 状态 `HMSG` |

---

## 10. OTLP Telemetry

- **服务标识与对标**：`otlp` · 对标 OpenTelemetry Collector（HTTP & gRPC）+ Prom Remote Write / Loki Push · 默认 `127.0.0.1:4318`（HTTP/HTTPS）与 `127.0.0.1:4317`（gRPC HTTP/2 `h2c` & `h2` TLS）
- **配置参数（`Options`）**：`self_monitor`（bool，默认 `true`）、`scrape_interval_sec`（int `1-300`，默认 `20`）、`max_records`（int `100-500000`，默认 `10000`，单信号统一默认上限）、`max_spans` / `max_metrics` / `max_logs`（int `0-500000`，默认 `0` 表示跟随 `max_records`）、`retention_hours`（int `0-8760`，默认 `6`，`0` 禁用按时间过期）、`persist`（bool，默认 `true`）、`grpc_port`（int，默认 `4317`，`0` 禁用 gRPC；默认端口冲突时自动递增扫描，自定义端口严格绑定）
- **控制台工作台（`observability`）**：Traces（过滤列表 + 父子 Trace Waterfall 瀑布图 + Span Attributes/Events 抽屉）、Metrics（高亮 `midbox.*` 序列 + 响应式 SVG Sparkline + 采样点表）、Logs（严重级/服务/Trace 过滤 + 点击 `trace_id` 跳转 Waterfall）与 Quick Start（HTTP/gRPC/Prom/Loki 端点、`seed_demo` 及多语言 SDK 示例）

| 能力模块 | 官方 OTel Collector 能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **OTLP/HTTP 摄入与编码** | `/v1/traces`、`/v1/metrics`、`/v1/logs`（JSON & Protobuf、gzip、CORS） | **✅ 已支持** | ✅ 完整支持 `POST /v1/traces`、`/v1/metrics`、`/v1/logs` 与 `GET /health`；同时支持 OTLP JSON（`application/json`）与零依赖手写 OTLP Protobuf v1 解码（`application/x-protobuf`）、`Content-Encoding: gzip` 解压及浏览器 CORS 预检；Metrics 支持 `Gauge`、`Sum` 与 `Histogram`（含 packed/unpacked 桶边界）<br>❌ 不支持 `Summary`、`ExponentialHistogram` |
| **OTLP/gRPC 摄入（`:4317`）** | `TraceService`/`MetricsService`/`LogsService` `Export`（HTTP/2 `h2c` & TLS、gzip） | **✅ 已支持** | ✅ 独立 gRPC 监听端口（默认 `:4317`，`grpc_port: 0` 可关闭），基于 Go 标准库 `http.Protocols` 同端口同时支持明文 `h2c` 与自动 TLS（`h2` ALPN，复用 Dev Root CA）；支持标准 5 字节 gRPC 帧与 `grpc-encoding: gzip` 解压、完整 `Grpc-Status` / `Grpc-Message` Trailers 与 Trailers-Only 错误响应，覆盖三个 `Export` Unary 方法 |
| **Prometheus Remote Write** | `POST /api/v1/write`（Snappy Protobuf `prompb.WriteRequest`） | **✅ 已支持** | ✅ 复用 `:4318` 提供 `POST /api/v1/write` 与 `/prom/api/v1/write`，支持 Snappy、gzip 及未压缩 `prompb.WriteRequest` 解码；自动提取 `__name__`、`service_name`/`service`/`job`（缺省回退 `prometheus`）与其余 Labels 写入 Metrics 存储，平滑跳过 NaN/Inf staleness 样本与 exemplar/metadata，成功返回 `204 No Content` |
| **Loki Push 摄入** | `POST /loki/api/v1/push`（JSON & Snappy Protobuf `logproto.PushRequest`） | **✅ 已支持** | ✅ 复用 `:4318` 提供 `POST /loki/api/v1/push`，同时支持 JSON（含可选 gzip 与 Loki v3 structured metadata）及 Snappy/未压缩 `logproto.PushRequest` Protobuf（兼容隐式 Snappy 与转义 PromQL stream 标签）；自动映射 `service_name`/`service`/`app`/`job`（缺省回退 `loki`）、严重级别推断与 `trace_id`/`span_id` 关联写入 Logs 存储，成功返回 `204 No Content` |
| **MidBox 零开销自监控** | Collector 自监控指标、内部 Trace 与日志 | **✅ 已支持** | ✅ 通过 `core.TelemetryHub`（关闭时 `atomic.Bool` 零开销快路径）自动采集宿主进程指标（`midbox.process.*`）、各运行中间件指标（`midbox.service.*`）、控制台 `/api/*` HTTP Trace、Supervisor 生命周期 Span/Log 与 `slog` 日志镜像；显式排除 `/api/health`、`/api/overview` 与 `/services/*/inspect` 彻底避免自监控反馈死循环 |
| **紧凑存储、持久化与查询** | 后端存储、PromQL/TraceQL/LogQL、导出管线 | **🟡 部分支持** | ✅ O(1) 有界紧凑环形内存存储（字符串驻留 + 冷字段紧凑二进制编码，满容覆盖零堆分配）+ 异步无阻塞 Snapshot+Delta JSONL WAL 压缩（`traces.jsonl`/`metrics.jsonl`/`logs.jsonl`）+ 滚动时间保留（默认 6 小时）；支持按服务/Trace/时间窗口（`15m`/`1h`/`6h`/`24h`/`7d`/`all`）/严重级/关键词过滤检索<br>❌ 不支持 PromQL/TraceQL/LogQL、尾部采样、告警规则与外部导出管线 |
| **未支持报错行为** | 标准 HTTP / gRPC / OTLP 状态码 | **✅ 已支持** | HTTP 端：非 `POST` 返回 `405`，畸形 JSON/Protobuf/gzip/Snappy 返回 `400`，未知路径返回 `404`，超请求体上限返回 `413`；gRPC 端返回标准 `Grpc-Status`（`UNIMPLEMENTED`、`INVALID_ARGUMENT`、`RESOURCE_EXHAUSTED` 等） |

---

## 11. PostgreSQL

- **服务标识与对标**：`postgres` · 托管原生 PostgreSQL 16 / 17 / 18 · 默认 `127.0.0.1:5432`（PG Wire v3，同端口明文与 `SSLRequest` TLS，默认连接串 `postgresql://postgres@127.0.0.1:5432/midbox`）
- **配置参数（`Options`）**：`version`（`18`/`17`/`16`，默认 `18`）、`database`（string，默认 `midbox`）、`username`（string，默认 `postgres`）、`binary_dir`（string，默认空）、`download_url`（string，默认空）、`auto_download`（bool，默认 `true`）、`shared_buffers`（string，默认 `32MB`）、`max_connections`（int `5-1000`，默认 `50`）、`durability`（`safe`/`fast`，默认 `safe`）、`extensions` / `shared_preload_libraries`（扩展叠加与预加载库）
- **控制台工作台（`sql`）**：Browser（多库切换与建删库、Schema/表列表含行数与磁盘大小排序、分页排序过滤数据网格、列/索引/外键结构抽屉）、Query（SQL 控制台、`⌘↵` 执行、JSON/CSV 导出、查询历史）、Snapshots（CoW 快照创建、一键回滚、`_last` 自动备份与 `clean` 基线重置）、Extensions（扩展浏览、离线导入与一键启停）、Quick Start（实时指标、`seed`、多语言驱动片段与运行时属性，停服态亦可访问）。详细用法见 [**`docs/postgres.md`**](./postgres.md)

| 能力模块 | 官方 PostgreSQL 能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **SQL、数据类型与事务** | 完整 PostgreSQL SQL、JSONB、CTE、窗口函数、ACID 事务、外键、索引 | **✅ 已支持** | ✅ 直接拉起托管原生 `postgres` 进程执行真实 PostgreSQL 16/17/18 内核，100% 兼容 DDL/DML/JSONB/数组/UUID/CTE/窗口函数/事务隔离/约束与标准 SQLSTATE 错误码；Prisma/GORM/SQLAlchemy/Drizzle/Hibernate 与全部官方驱动零改造直连 |
| **线协议与 SSL/TLS** | PG Wire v3（Simple / Extended Query）、`SSLRequest` 协商 | **✅ 已支持** | ✅ 客户端直连原生 `postgres` 端口，完整支持 Simple/Extended Query、COPY 与连接池；自动从 MidBox Dev Root CA 导出服务器证书与 `0600` 私钥启用 `ssl = on`，同端口同时接受 TLS 与明文连接（本地二进制未编译 OpenSSL 时自动回退 `ssl = off`） |
| **托管运行时与扩展管理** | 需手工安装或运行 Docker 镜像 | **✅ 已支持** | ✅ 按 `explicit`（`binary_dir`）-> `cache`（`$MIDBOX_RUNTIME_DIR` 或 `~/.midbox/runtimes`）-> `system` PATH（核对主版本）-> 自动下载（GitHub Releases `theseus-rs/postgresql-binaries`：18.7.0 / 17.12.0 / 16.16.0，支持 `download_url` 镜像覆盖，覆盖 macOS/Linux/Windows）四级解析；支持 `midbox runtime list\|status\|install\|import\|remove\|compact\|ext` 离线与扩展叠加管理 |
| **CoW 快照与快速回滚** | 依赖手工 `pg_dump`/LVM/ZFS/容器镜像 | **✅ 已支持** | ✅ 首次 `initdb` 并建默认库后自动捕获 `clean` 系统基线；支持 `midbox snapshot list\|create\|apply\|delete` 与控制台一键操作。macOS APFS 使用 `cp -cRp`、Linux 使用 `cp --reflink=always` 零拷贝克隆（不支持的文件系统自动回退纯 Go 拷贝）；Quiesce 优雅停库 -> 原子切换 -> 重启就绪，回滚前自动保存 `_last`，失败自动恢复原 `active/` |
| **鉴权与落盘耐久策略** | `scram-sha-256`、`pg_hba.conf`、强落盘刷盘 | **🟡 部分支持** | ✅ `initdb --auth=trust` 并生成 `trust` 规则 `pg_hba.conf`（任意密码放行）；默认 `durability=safe` 开启 `fsync`/`synchronous_commit`/`full_page_writes` 防崩溃损库，纯临时 CI/压测可切 `durability=fast`；多命名空间或端口冲突自动递增端口；启动前精准校验 `postmaster.pid`，自动清理复用锁文件并回收 `PPID == 1` 孤儿进程<br>❌ 不做密码/角色访问控制 |
| **高可用与多节点** | 流复制、逻辑复制槽集群、Patroni/HA | **❌ 不支持** | 单机单实例开发/CI 定位；线上生产环境请使用官方 PostgreSQL 或托管数据库服务 |

---

## 12. Webhook Catcher

- **服务标识与对标**：`webhook` · 本地直替 Webhook.site / RequestBin / Beeceptor · 默认 `127.0.0.1:9789`（HTTP/1.1 & HTTPS 同端口自动 TLS，复用 Dev Root CA）
- **配置参数（`Options`）**：`max_requests`（int `10-50000`，默认 `500`）、`max_body_mb`（int `1-64`，默认 `4`）、`default_status`（int `100-599`，默认 `200`）、`default_content_type`（string，默认 `application/json`）、`default_body`（string，默认 `{"ok":true}`）、`persist`（bool，默认 `true`）
- **控制台工作台（`webhook`）**：Requests（`SplitBrowser` 捕获列表、方法过滤、Pretty JSON/Raw/Headers/Query/Response/Replays 详情、现场签名校验、一键 Copy cURL 与 1-Click Replay）、Targets（持久化下游目标、路径前缀映射、自动转发与默认目标管理）、Rules（规则表与编辑器）、Quick Start（`seed_demo`、`curl`/Agent `wait`/多语言示例）及底部 `⌘J` Quick Send 面板

| 能力模块 | 常见 Webhook 调试/Mock 工具能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **零配置捕获与双协议** | 任意路径捕获 HTTP/HTTPS、完整 Header/Query/Body | **✅ 已支持** | ✅ 无需预先创建端点，任意方法与路径直接捕获并返回默认响应（附带 `X-Midbox-Webhook-ID`）；同端口自动支持明文 HTTP 与 HTTPS（Dev Root CA）；保留原始 Body 字节（有界截断防 OOM）并自动格式化 JSON / 识别二进制 Base64 |
| **持久化 Targets、路径映射与自动转发** | 本地目标服务管理、路径重写、自动转发、一键重放 | **✅ 已支持** | ✅ 持久化下游目标（`targets.json`），支持 `base_url`、路径前缀路由（`path_prefix`）、路径剥离与重写（`strip_prefix` / `rewrite_prefix`）、自定义附加请求头、默认目标与 `auto_forward` 实时自动转发（带 `X-Midbox-Webhook-Hop` 环路防护）；捕获列表自动关联匹配目标并支持一键 Replay，配套 `midbox webhook target list\|add\|delete\|default` CLI |
| **路径规则与故障注入** | 自定义状态码/响应体、延迟、重试故障模拟、Challenge 回显 | **✅ 已支持** | ✅ 支持 `prefix`/`exact`/`wildcard` 路径与方法匹配；支持自定义状态码、响应头、响应体、`delay_ms`（0-30000 ms）、`fail_first_n`（前 N 次返回故障状态码后恢复，支持 `reset_rule` 重置计数）、`echo_field`（自动回显 Query 或 JSON Challenge 字段）与规则级 `forward_url` 旁路转发 |
| **重放、签名诊断与 CLI 等待** | 重放调试、常见签名验签、自动化测试断言 | **✅ 已支持** | ✅ 支持将任意捕获请求原样或微调后重放到映射目标、命名目标或任意 URL 并记录每次重放历史（状态码/耗时/响应体）；严格遵守零鉴权不拦截原则，提供纯诊断式签名校验（`auto`/`hmac-sha256`/`github`/`stripe`/`svix`）；提供 `midbox webhook wait --path ... --wait 10s` 零轮询阻塞等待与 `midbox webhook rule\|target\|replay\|send` 快捷命令 |
| **公网隧道与重型 Mock** | 公网暴露 URL（ngrok/cloudflared）、OpenAPI/JS 脚本编排 | **❌ 不支持** | 专注本机、内网与 CI 离线闭环；如需接收公网回调可将现有隧道工具指向 `:9789` |

---

## 13. LLM Replay Proxy

- **服务标识与对标**：`llmproxy` · 面向 AI Agent 评测与离线回归的确定性 HTTP / SSE / WebSocket 录放代理 · 默认 `127.0.0.1:20490`（同端口自动支持明文 HTTP/WS 与 HTTPS/WSS，复用 Dev Root CA）
- **配置参数（`Options`）**：`mode`（`auto`/`record`/`replay`，默认 `auto`）、`upstream_url`（string，支持 `http://`/`https://`/`ws://`/`wss://`，默认空）、`upstream_timeout_sec`（int `5-600`，默认 `120`）、`redact_headers`（string，默认 `Authorization,Proxy-Authorization,X-Api-Key,Api-Key,Cookie,Set-Cookie`）、`allow_insecure_tls`（bool，默认 `false`）
- **环境变量导出**：`LLMPROXY_HOST`、`LLMPROXY_PORT`、`LLMPROXY_URL`、`LLMPROXY_OPENAI_BASE_URL`（`http://<host>:<port>/v1`）
- **控制台工作台（`llmproxy`）**：录制条目（`SplitBrowser` + 响应式三列同屏展示请求体 / 响应体 / 脱敏请求与响应头、顶部 `auto`/`record`/`replay` 热切、复制 Key/cURL、发测试请求抽屉、`seed_demo` 与删除/清空）与 Quick Start（实时命中率指标、`curl`/Python OpenAI SDK/`midbox.yaml`/CLI 接入片段）

> **与 `webhook` 的职责划分**：`webhook` 面向回调抓包、路径规则、故障注入与“把旧请求重发给下游”；`llmproxy` 面向**确定性离线回放（不调上游、零费用、自动脱敏凭据）**，两者独立解耦、互不替代。

| 能力模块 | 常见 LLM 网关 / 录放代理能力 | 状态 | 已实现范围 / 边界与不支持说明 |
| :--- | :--- | :--- | :--- |
| **HTTP / HTTPS 协议无关透传** | OpenAI `/v1/chat/completions`、`/v1/responses`、`/v1/embeddings`、Anthropic `/v1/messages`、Gemini、自定义 REST 与二进制响应 | **✅ 已支持** | ✅ 不限制路径与 JSON Schema，任意 Method / Path / Query / Body 原样转发；响应体以原始字节 Base64 落盘并原样回放（支持 JSON、SSE、图片/音频等二进制）；`/v1/responses` 等带 `previous_response_id` 的链式调用只要首轮回放返回相同 ID，后续轮次即可稳定命中 |
| **SSE / Chunked 实时流式透传** | 边收边推（低 TTFT）、中途断流保护 | **✅ 已支持** | ✅ 录制时收到上游响应头后立即写回客户端，按 32 KiB 分块读取并逐块 `http.Flusher.Flush()`，同时旁路缓冲落盘，不拖慢首字耗时（TTFT）；若流中途出错或被客户端取消未读至 `EOF`，不写入半截脏 Cassette |
| **WebSocket（`ws://` / `wss://`）双向录放** | OpenAI Realtime API、语音/流式双向会话录制与离线回放 | **🟡 部分支持** | ✅ 完整纯 Go RFC 6455 实现：识别 `Upgrade: websocket`，透明握手并支持上游 `ws://` 与 TLS `wss://`，实时双向转发文本/二进制/`Ping`/`Pong`/`Close` 帧并记录带时间戳的完整消息序列；离线 `replay` 模式下本地完成 `101` 握手并按录制轮次逐轮交互回放（支持服务端先推 greeting 与透明应答 `Ping`）<br>⚠️ 为保证帧内容可读且确定性回放，握手时主动剥离 `Sec-WebSocket-Extensions`（不协商 `permessage-deflate` 压缩） |
| **确定性缓存键与热切模式** | `auto` / `record` / `replay` 切换、忽略 Header 与 JSON 键顺序 | **✅ 已支持** | ✅ HTTP 缓存键为 `SHA-256(METHOD + path + sorted_query + canonical_sorted_JSON_body)`，WS 缓存键为 `SHA-256("WS" + path + sorted_query)`；忽略全部请求头（含 `Authorization`）与 JSON 键序/空白，回放时可传任意假 Key；支持控制台与 `midbox inspect llmproxy set_mode` 运行时热切模式；`auto` 模式下 `upstream_url` 留空亦可正常启动（命中回放、未命中返 `502`）<br>⚠️ 若业务请求体包含动态时间戳、随机 UUID / `request_id` / `tool_call_id`，会导致哈希变化而未命中（评测需固定种子/时钟） |
| **凭据脱敏与世界快照联动** | 敏感头自动打码、随快照/Fork 隔离复制 | **✅ 已支持** | ✅ 落盘前自动将 `Authorization`、`Proxy-Authorization`、`X-Api-Key`、`Api-Key`、`Cookie`、`Set-Cookie` 及自定义 `redact_headers` 替换为 `[REDACTED]`（不写入明文密钥）；Cassette 存于 `<DataDir>/cassettes/`，自动纳入 `midbox snapshot world`、`ns fork`、`snapshot export/import` 与 `diff` |
| **文件上传（`multipart/form-data`）回放** | Whisper 语音转写、`/v1/files` 上传 | **🟡 部分支持** | ✅ 在线透传与录制可正常工作<br>❌ 客户端每次随机生成的 `multipart boundary` 会导致非 JSON 请求体原始字节哈希变化，再次请求时回放容易 miss |
| **高级路由、模糊匹配与 gRPC** | 语义/模板模糊命中、多上游负载均衡、限流计费、HTTP/2 双向 gRPC | **❌ 不支持** | 刻意不做生产 LLM 网关能力：每实例单 `upstream_url`，仅做精确规范化 SHA-256 命中，不支持 HTTP/2 gRPC 双向流、语义相似匹配、密钥池轮询与生产级限流计费 |

---

## 14. Nacos

- **服务标识与对标**：`nacos` · 对标 Apache Nacos 3.x / 2.x / 1.x（Config Center & Service Discovery） · 默认 `127.0.0.1:8848`（HTTP/HTTPS 同端口自动 TLS）与 `127.0.0.1:9848`（Nacos 2.x / 3.x gRPC `h2c` & `h2` TLS，自动按 `HTTP 端口 + 1000` 绑定）
- **配置参数（`Options`）**：`grpc_port`（int，默认 `0` 表示自动 `HTTP 端口 + 1000`，`-1` 禁用 gRPC，正数严格绑定）、`persist`（bool，默认 `true`）、`max_history_per_config`（int `5-1000`，默认 `50`）、`heartbeat_timeout_ms`（int，默认 `15000`）、`ip_delete_timeout_ms`（int，默认 `30000`）
- **环境变量导出**：`NACOS_HOST`、`NACOS_PORT`、`NACOS_SERVER_ADDR`、`NACOS_URL`、`NACOS_NAMESPACE`、`NACOS_GRPC_PORT`
- **控制台工作台（`nacos`）**：配置管理（`SplitBrowser` + 命名空间/分组筛选 + 在线编辑发布 + 历史版本与一键回滚 + 托管文件路径复制）、服务发现（服务列表 + 实例抽屉启停/健康切换/注册/摘除）、命名空间管理与 Quick Start（`seed_demo`、HTTP v3/v1/Go/Spring Cloud Alibaba/Python/CLI 快照示例）

| 能力模块 | 官方 Nacos 3.x / 2.x 能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **配置中心（HTTP v1 / v2 / v3）** | 配置发布/查询/删除、批量删除、模糊/精确检索、CAS `md5`、HTTP 长轮询、历史版本 | **✅ 已支持** | ✅ 完整支持 Nacos 3.x `/nacos/v3/client/cs/config`（返回 `{content, md5, contentType, lastModified, beta}`）、`/v3/admin/cs/config*` 与 `/v3/console/cs/config*`（含 `list`、`searchDetail`、`batchDelete`、`history/list`、`history/previous`、`history/configs`，支持表单与 JSON 请求体）；同时完整兼容 Nacos 1.x/2.x `/v1/cs/configs`、`/v1/cs/configs/listener` 阻塞长轮询与 `/v2/cs/*` |
| **真实配置文件托管** | 仅存内嵌 Derby / MySQL 表 | **✅ 已支持** | ✅ 每个配置均原子落盘为明文文件 `<DataDir>/configs/<namespace>/<group>/<dataId>`，并配合 `<DataDir>/meta/` 索引与 `history.jsonl`；重启时直接读取磁盘文件并重算 MD5，且自动发现手工放入 `<DataDir>/configs/` 的新文件 |
| **Nacos 2.x / 3.x gRPC（`:9848`）** | `/Request/request`、`/BiRequestStream/requestBiStream`、能力协商与 3.x Fuzzy Watch | **✅ 已支持** | ✅ 纯 Go 零外部依赖实现 `Payload` Protobuf 与 HTTP/2 `h2c`/TLS 双向流：支持 `ServerCheckRequest`（声明 `supportAbilityNegotiation: true`）、`ConnectionSetupRequest` -> `SetupAckRequest` 能力协商、`HealthCheckRequest`、精确配置/服务订阅推送，以及 **Nacos 3.x 模糊订阅（`ConfigFuzzyWatchRequest` / `NamingFuzzyWatchRequest`）**（支持 `ns>>groupPat>>namePat` 通配符初始/增量 `SyncRequest` 与实时 `ChangeNotifyRequest` 推送）；连接断开自动摘除临时实例 |
| **服务发现（HTTP v1 / v2 / v3）** | 实例注册/更新/摘除/查询、心跳续约与超时淘汰、服务 CRUD | **✅ 已支持** | ✅ 支持 Nacos 3.x `/nacos/v3/client/ns/instance*`、`/v3/admin/ns/{instance,service,health,ops}*`、`/v3/console/ns/*`（支持 JSON 与表单参数），以及 `/v1/ns/*`、`/v2/ns/*`；自动拆分 `GROUP@@serviceName` 写法；后台定时标记超时临时实例不健康并摘除 |
| **命名空间、核心接口与认证** | Namespace CRUD、节点状态与能力、登录 Token、RBAC/ACL | **🟡 宽松直通** | ✅ 完整支持 `public` 与自定义命名空间（v1/v2 与 v3 `/v3/{admin,console}/core/namespace*` 含 `exist`）、`/v3/{admin,console}/core/state`、`/v3/{admin,console}/core/cluster/nodes`；零鉴权放行任意凭据，`/v1/auth/login`、`/v3/auth/user/login` 等均签发开发态 Token<br>❌ 不做真实密码、RBAC/ACL、Beta/灰度发布与 AI/MCP 专属注册表 |
| **全局世界快照联动** | 跨存储一致性快照、配置级 Diff、Canary 扫描与命名空间 Fork | **✅ 已支持** | ✅ 实现 `core.StateDigestProvider` 与 `core.CanaryScanner`：`midbox snapshot create/apply/export/import` 与 `ns fork` 自动 CoW 克隆并原子回滚所有托管配置文件、命名空间、历史版本与持久化服务；`midbox diff` 精确报告新增/删除/修改的配置键；`midbox canary` 扫描全部配置与服务元数据 |

---

## 15. LiveKit

- **服务标识与对标**：`livekit` · 托管原生 LiveKit Server 1.x（WebRTC SFU） · 默认 `127.0.0.1:7880`（HTTP/WS 信令与 Twirp RoomService）、`:7881`（WebRTC ICE/TCP）与 `:7882`（单端口 UDP Mux，端口冲突时均自动递增）
- **配置参数（`Options`）**：`version`（`1`，默认 `1`）、`api_key`（string，默认 `devkey`）、`api_secret`（string，默认 `secret`）、`rtc_tcp_port`（int，默认 `7881`，`0` 禁用）、`rtc_udp_port`（int，默认 `7882`，`0` 禁用）、`rtc_force_tcp`（bool，默认 `false`）、`node_ip`（string，默认 `127.0.0.1`，回环 IP 自动开启 `enable_loopback_candidate`）、`log_level`（`debug`/`info`/`warn`/`error`，默认 `info`）、`binary_dir`（string，默认空）、`download_url`（string，默认空）、`auto_download`（bool，默认 `true`）、`custom_yaml`（string，高级配置，深度合并至生成的 `livekit.yaml`）
- **环境变量导出**：`LIVEKIT_HOST`、`LIVEKIT_PORT`、`LIVEKIT_URL`（`ws://...`）、`LIVEKIT_HTTP_URL`（`http://...`）、`LIVEKIT_API_KEY`、`LIVEKIT_API_SECRET`、`LIVEKIT_RTC_TCP_PORT`、`LIVEKIT_RTC_UDP_PORT`
- **控制台工作台（`livekit`）**：Rooms（房间列表、创建/删除房间、参与者巡检与强制移除、`seed_demo`）、Token Mint（签发 HS256 参与者访问 JWT 并附带权限开关与快捷复制）、Quick Start（实时指标、缓存运行时状态、多语言 SDK 与 `livekit-agents` 接入片段，停服态亦可查看运行时状态）

| 能力模块 | 官方 LiveKit Server 能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **WebRTC SFU 与信令内核** | HTTP/WS 信令、WebRTC 音视频与 DataChannel、ICE/TCP、单端口 UDP Mux | **✅ 已支持** | ✅ 直接拉起托管原生 `livekit-server` 子进程（1.14.1），100% 兼容 `livekit-client`、`livekit-agents`（语音 AI Agent）及全套官方 Server SDK；回环 `node_ip` 自动启用 `enable_loopback_candidate` 与 `allow_tcp_fallback`，本机语音/视频联调免部署 `coturn`；支持 `custom_yaml` 深度合并自定义 `rtc`/`room`/`turn` 等嵌套配置 |
| **Twirp RoomService 与 JWT 签发** | 房间与参与者管理 API、HS256 Access Token | **✅ 已支持** | ✅ 内置零依赖纯 Go Twirp 客户端与 HS256 JWT 签发器：支持控制台与 `midbox inspect livekit` 执行 `rooms`、`room.create`、`room.delete`、`participants`、`participant.remove`、`token.mint` 与 `seed_demo`；实时轮询汇总活跃房间数、参与者数与子进程 CPU/RSS 资源占用 |
| **托管运行时解析与生命周期** | 需手工安装 `livekit-server` 或运行 Docker 镜像 | **✅ 已支持** | ✅ 按 `explicit`（`binary_dir`）-> `cache`（`~/.midbox/runtimes/livekit`）-> `system` PATH -> 自动下载（Linux/Windows 官方 GitHub Releases、macOS 官方 Homebrew Core OCI Bottle，支持 `download_url` 镜像覆写）四级解析；独立进程组隔离、`livekit.pid` 三态自检与孤儿进程清理、停服优雅关闭，停服态支持离线 `runtime.status` 查询 |
| **端口冲突自动递增与环境注入** | 固定默认 `7880`/`7881`/`7882` | **✅ 已支持** | ✅ 默认 HTTP/WS 端口与 RTC TCP/UDP 端口在多命名空间或外部占用时均自动扫描空闲端口，并通过 `midbox env` 实时导出实际绑定的 `LIVEKIT_*` 连接与 RTC 端口变量 |
| **分布式集群、TURN 与录制管线** | Redis 协调多节点、内置 TURN/TLS、Egress/Ingress 服务 | **❌ 不支持** | 单节点开发态 `development: true` 模式，未内置公网 TURN/TLS 证书终止、多节点 Redis 调度及 Egress/Ingress 伴随服务；生产部署请切换官方集群或 LiveKit Cloud |

---

## 16. MySQL

- **服务标识与对标**：`mysql` · 托管原生 MySQL Community Server（`8.4` LTS / `8.0` / `5.7`） · 默认 `127.0.0.1:3306`（TCP 明文与同端口 `SSLRequest` TLS，端口冲突自动递增）
- **配置参数（`Options`）**：`version`（`8.4`/`8.0`/`5.7`，默认 `8.4`，按版本隔离数据目录并在切换前自动拍摄保护快照）、`database`（string，默认 `midbox`）、`username`（string，默认 `root`）、`binary_dir`（string，默认空）、`download_url`（string，默认空）、`auto_download`（bool，默认 `true`）、`buffer_pool_size`（string，默认 `64M`）、`max_connections`（int `5-1000`，默认 `50`）、`durability`（`safe`/`fast`，默认 `safe`）、`sql_mode`（string，高级配置，默认空）、`custom_conf`（string，高级配置，追加到 `my.cnf` `[mysqld]` 段）
- **环境变量导出**：`MYSQL_HOST`、`MYSQL_PORT`、`MYSQL_USER`、`MYSQL_PASSWORD`、`MYSQL_DATABASE`、`MYSQL_URL`、`MYSQL_DSN`
- **控制台工作台（`sql`）**：Browser（多库切换与建/删库、表列表与行列排序/过滤/分页、表结构/索引/外键检查、行详情抽屉）、SQL Query（编辑器、历史记录、CSV/JSON 导出、快捷模板）、Snapshots（CoW 快照创建、一键回滚、`_last` 自动备份与 `clean` 基线，停服态离线可管理）、Quick Start（实时指标、`seed`、多语言驱动示例与缓存运行时状态）及 `⌘J` Quick SQL Dock

| 能力模块 | 官方 MySQL 能力 | 状态 | 已实现范围 / 缺失项与报错说明 |
| :--- | :--- | :--- | :--- |
| **原生 MySQL 内核与 SQL 兼容性** | MySQL 8.4 LTS / 8.0 / 5.7 完整 InnoDB 引擎、SQL、JSON、事务、外键、索引、视图、存储过程 | **✅ 已支持** | ✅ 直接拉起托管原生 `mysqld` 子进程，100% 兼容原生 SQL 语法、InnoDB ACID 事务、`JSON` 类型与函数、外键约束、多版本隔离（`v8.4`/`v8.0`/`v5.7` 独立数据目录）及所有标准客户端（`mysql` CLI、`go-sql-driver/mysql`、`mysql2`、`PyMySQL`、JDBC 等）；默认关闭 `performance_schema` 与 `mysqlx` 并设 `innodb_buffer_pool_size=64M` 降低本机内存占用 |
| **零鉴权开发态与同端口 TLS** | 密码认证、`caching_sha2_password` / `mysql_native_password`、SSL/TLS | **✅ 已支持** | ✅ 通过 `--initialize-insecure` 与幂等 `--init-file` 为 `root@%`、`root@localhost` 及配置用户名确保本地免密超级权限；同时在 8.4 上通过 `loose_mysql_native_password=ON` 兼容老旧驱动；自动导出 Dev Root CA 叶子证书并启用同端口明文 + `SSLRequest` TLS 共存 |
| **托管运行时解析与生命周期** | 手工安装 `mysqld` 或维护 Docker 容器 | **✅ 已支持** | ✅ 按 `explicit`（`binary_dir`）-> `cache`（`~/.midbox/runtimes/mysql/<series>`）-> `system` PATH（含 Homebrew / `/usr/local/mysql`，自动排除 MariaDB）-> 自动下载（Oracle `cdn.mysql.com/archives` 永久归档，Linux amd64 优先 `-minimal.tar.xz` 约 61-66 MiB，支持 HTTP Range 断点续传与 `download_url` 镜像覆写）四级解析；独立进程组隔离、`mysqld.pid` 三态自检与孤儿清理、`SIGTERM` 优雅停机，Linux 自动桥接 Ubuntu 24.04 `libaio.so.1t64` |
| **CoW 快照、跨版本保护与 Fork** | `mysqldump` 逻辑导入导出 | **✅ 已支持** | ✅ 首次初始化自动保留系统基线快照 `clean`；通过 `QuiesceHooks` 优雅停库 -> 清理 `mysqld.pid`/socket -> APFS/reflink CoW 克隆 -> 重启就绪；回滚前自动备份 `_last`；切换 `8.4`/`8.0`/`5.7` 时经 `PrepareConfigUpdate` 自动拍摄保护快照；支持命名空间 `ns fork`、便携快照导入导出、世界状态 `diff` 与 `canary` 扫描 |
| **主从复制、Group Replication 与 Binlog 订阅** | 主从同步、MGR 高可用、CDC Binlog | **❌ 不支持** | 单节点开发态定位，默认关闭 binlog（`loose_skip_log_bin=ON`）以降低快照体积与磁盘 IO；如需临时开启 binlog 可在 `custom_conf` 中覆盖；生产高可用请切回官方集群或托管云数据库 |

---

## 快速选型建议

- **放心直接使用 MidBox**：本机与内网开发环境联调（仅改 `host:port` 即可替代现有开发组件，业务认证与 TLS 配置零修改）、CI/CD 集成测试与 AI Agent / 实时语音评测（免 Docker、亚秒级全开冷启动、世界状态快照、`llmproxy` 离线确定性回放、`nacos` 托管配置文件与 `livekit` 本地 SFU）、原型与本地演示。
- **请切回官方组件**：任何公网暴露或生产环境；需要真实身份鉴权/访问控制（密码/IAM/SCRAM/多租户 ACL/mTLS 校验）；跨节点高可用、主从复制或自动故障转移；或强依赖特定引擎高阶能力（如 Redis RDB/HyperLogLog/Geo、Kafka 事务/Compaction、ES Painless/kNN/自定义分词插件、MongoDB 多文档事务/地理空间/Change Streams、S3 SSE-KMS/Lifecycle/Policy、MQTT 集群桥接/规则引擎、SMTP 外发中继、RabbitMQ AMQP 1.0/Quorum/Streams、NATS Object Store/多副本 Raft、Nacos 集群 Raft/RBAC、OTLP PromQL/TraceQL/LogQL、LiveKit 多节点/公网 TURN/Egress，或生产级 LLM 多上游路由/限流/gRPC 双向流网关）。
