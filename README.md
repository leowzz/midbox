# MidBox

**一个单文件 Go 二进制，内置全套真协议中间件与统一控制台——告别本地和 CI 的 Docker 中间件全家桶。**

> A single-binary, polyglot embedded middleware stack with a unified web console — real wire protocols, zero Docker, copy-a-folder backups.

## 使命与定位

**使命**：把“写代码之前先运维一排基础设施”的成本压缩到零，同时在单进程里提供真正可用的并发与查询性能。

- **适用场景**：
  - **本地开发与联调**：一条命令替代整套 `docker-compose.yml`，多项目（Workspace）独立端口与数据目录隔离；
  - **CI / 集成测试**：免 service container，百毫秒冷启动，官方 SDK 零改造直连；
  - **单机轻生产 / 边缘 / 内部工具**：所有数据落在单个目录（拷走即备份），胜任可控规模的单机真实负载。
- **刻意不做（边界）**：
  - 不做分布式集群、主从复制与高可用（核心线上请换回真实组件，协议兼容无痛切换）；
  - 不堆砌冷门边缘特性，聚焦日常 80% 高频能力，未支持命令明确返回标准错误码；
  - 不做外部集群运维平台，控制台只专注管理本进程内嵌的中间件。

## 核心原则

1. **真协议，零侵入**：监听真实端口、对齐官方协议与错误码，客户端一行代码不改。
2. **单文件，零依赖**：纯 Go 零 CGO 编译，前端控制台通过 `embed.FS` 内嵌，无 Docker / JVM / Python 依赖。
3. **对路引擎，不硬凑（Polyglot Embedded）**：不把所有模型强塞进 SQLite，按访问特征匹配最轻最快的嵌入式引擎（内存 + AOF、Pebble LSM、SQLite WAL、Bleve 倒排、分段顺序日志、本地文件实体）。
4. **统一控制面**：一套插件化 `core.Registry` + `core.Supervisor` 管理全部中间件的启停、热改配置、端口校验与数据浏览。

## 当前内置与规划

- **Redis（`:6379`，已内置）**：内存数据结构 + 索引跳表（SkipList）ZSet，1 万成员 `ZRANGE` O(log N) 亚毫秒级；原生 RESP2 AOF 持久化（`everysec` / `always` / `no`）与原子 `BGREWRITEAOF`；支持 Pipeline 及 65+ 常用命令（String / Hash / List / Set / ZSet / TTL / PubSub / MULTI-EXEC / Multi-DB / AUTH）。
- **S3 Storage（`:9000`，已内置）**：本地流式文件实体 + 元数据索引，支持 Path/Virtual-Host 路由、Multipart 分片上传、Range 下载、AWS SigV4 与预签名 URL，配套 Storage Workbench。
- **Kafka（`:9092`，已内置）**：分段顺序追加日志（Segmented Append-Only Log）+ 稀疏偏移索引，原生 Kafka Wire 协议（Produce / Fetch / Metadata / Consumer Group / Offset 管理），配套 Stream Workbench。
- **MQTT Broker（`:1883`，已内置）**：Topic Trie 路由 + Retained WAL，支持 MQTT v3.1.1 & v5.0、QoS 0/1/2、共享订阅与 WebSocket 传输，配套 Pub/Sub Workbench。
- **Elasticsearch（`:9200`，已内置）**：倒排索引 + BM25 相关性排序 + WAL，支持中英文/Unicode 分词、全文/布尔/范围查询与聚合及 ES REST API，配套 Search Workbench。
- **MongoDB（`:27017`，已内置）**：BSON 编解码 + 二级索引存储 + WAL，原生 OP_MSG Wire 协议，支持 CRUD、查询过滤与 Aggregation Pipeline，配套 Document Workbench。
- **规划扩展**：MySQL / PostgreSQL（SQLite WAL + Group Commit）、Vector DB / Qdrant（Embedded HNSW + Snapshot）。

## 快速开始

```bash
# 编译单文件（零 CGO）
make build

# 启动统一控制面（默认控制台 http://127.0.0.1:8080，默认自动拉起已启用中间件）
./dist/midbox serve

# 指定启动多个中间件
./dist/midbox serve --enable redis,s3,kafka,es,mongo,mqtt

# 仅启动控制面，按需在控制台手动开启中间件
./dist/midbox serve --no-autostart

# 查看已编译注册的中间件清单
./dist/midbox list
```

任何官方 SDK / CLI（`redis-cli`、`aws s3` / `minio-go`、`kcat` / `franz-go`、`mosquitto` / `paho`、`curl` / ES SDK、`mongosh` / Mongo Driver）直接连对应端口即可使用。

## 架构目录

```text
cmd/midbox/                 CLI 入口与插件注册
internal/config/            多项目配置模型与原子持久化 (midbox.json)
internal/core/              控制面接口 (Service / Inspector / Registry / Supervisor)
internal/console/           控制面 REST API + embed.FS 统一 Web 控制台
internal/services/redis/    嵌入式 Redis (RESP2 / SkipList ZSet / Store / AOF)
internal/services/s3/       嵌入式 S3 对象存储 (HTTP XML / SigV4 / Local FS Blobs)
internal/services/kafka/    嵌入式 Kafka (Kafka Wire / Segmented Log / Consumer Groups)
internal/services/mqtt/     嵌入式 MQTT Broker (MQTT v3.1.1 & v5 / Topic Trie / WS)
internal/services/es/       嵌入式 Elasticsearch (ES HTTP JSON / Inverted Index / BM25)
internal/services/mongo/    嵌入式 MongoDB (OP_MSG / BSON / Secondary Index / Aggregation)
web/src/workbenches/        按引擎懒加载的统一 Web 控制台工作台 (React 19 + Vite)
```

## 测试与压测

```bash
make test
make bench
```
