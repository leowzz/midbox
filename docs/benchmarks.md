# MidBox 性能与资源占用基准报告

本文档记录 MidBox 单文件二进制在真实运行态下的**冷热启动耗时、OS 内存占用（RSS）、Go 堆内存、文件描述符与磁盘占用**，以及全部 **16 款中间件**（13 款进程内纯 Go 引擎 + 3 款托管原生引擎 PostgreSQL 16/17/18、MySQL 8.4/8.0/5.7 与 LiveKit 1.x）的**微基准与真实线协议基准压测数据**。

> 本轮数据基于**持久化安全加固后的默认配置**实测（含原子落盘 `fsync` + 目录 `SyncDir`、PostgreSQL 默认 `durability=safe` 开启 `fsync`/`synchronous_commit`/`full_page_writes`、S3 全链路 `fsync` 落盘）。

## 核心亮点速览

| 维度 | 实测表现 | 参考背景 |
| :--- | :--- | :--- |
| **单文件体积** | **19.4 MiB**（`20,294,114 bytes`） | `CGO_ENABLED=0` 纯 Go，仅 4 个依赖，含 16 款中间件与内嵌 React 19 控制台 |
| **13 款内置引擎全开** | 含 `fsync` 冷启动 **约 301-318 ms** · 空载 RSS **22.4 MB** | 对比 Docker Compose 全家桶（通常 4.0-7.0 GB 内存、数十秒启动） |
| **托管原生内核按需启停** | PostgreSQL 18 热启动 **151.6 ms**（CoW 快照 **310-341 ms**，RSS **66.2 MB**）· LiveKit 1.14 启动 **149.8 ms**（停服 **9.1 ms**，RSS **43.2 MB**） | 不启用时主进程零额外内存与 CPU 开销 |
| **零堆分配热路径** | NATS 路由 **16.0 ns** · OTLP 缓存看板 **26.0 ns** · Webhook 规则 **27.5 ns** · OTLP 50k 满容写 **120.6 ns** | 均为 **0 B/op · 0 allocs/op** |
| **真实线协议峰值** | Redis Pipeline **约 182 万 ops/s** · NATS **约 155 万 msg/s** · Kafka **31.9 万 msg/s** · Nacos 内存读 **约 1,357 万 ops/s** | S3 1 MB 读 **14.5 GB/s** / 全 `fsync` 写 **58.5 MB/s** |

## 测试环境

| 项目 | 规格 |
| :--- | :--- |
| CPU / 系统 | Apple M4（10 核，arm64） · macOS 15.8.1（APFS） |
| Go 工具链 | `go1.27.0`（`CGO_ENABLED=0`，仅 4 个纯 Go 依赖：`gopher-lua`、`klauspost/compress`、`pierrec/lz4/v4`、`ulikunitz/xz`） |
| 产物规格 | `dist/midbox` **19.4 MiB**（`20,294,114 bytes`） |
| 复现命令 | `make build`、`go test -run='^$' -bench=. -benchmem -benchtime=500ms ./internal/services/...` |

---

## 一、单进程资源占用与启动速度

### 1.1 13 款纯 Go 内置引擎全开实测

在独立临时配置与数据目录中依次运行编译后的单文件 `./dist/midbox serve`（含 Redis、Kafka、ES、MongoDB、S3、MQTT、SMTP、Webhook、LLM Replay Proxy、RabbitMQ、NATS、Nacos、OTLP 全部 13 款纯 Go 引擎）。启动耗时计时至 `/api/overview` 报告全部目标引擎就绪；Go Heap 取自 `/api/overview`，OS RSS 取自稳态 `ps`，FD 数按 `lsof -p <pid>` 数值描述符统计：

| 运行场景 | 就绪耗时 | 优雅停服 | OS RSS | Go Heap | 打开 FD | 数据落盘 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **仅控制台**（`--no-autostart`，0 引擎） | **93.73 ms** | 1.16 ms | **14.81 MB** | 0.55 MB | 9 | 0.0 KB |
| **13 引擎全开 · 默认空载**（`otlp.self_monitor=true`） | **317.80 ms** | — | **22.42 MB** | 1.47 MB | 31 | — |
| **13 引擎全开 · 全部灌入 Demo 数据**（`seed_demo` 共 **835.53 ms**） | — | 101.00 ms | **25.70 MB** | 2.53 MB | 49 | 95.9 KB |
| **13 引擎全开 · 含持久化数据冷重启恢复** | **301.30 ms** | 89.25 ms | **25.98 MB** | 2.55 MB | 49 | 115.6 KB |

> 说明：持久化加固后首次启动会同步落盘机器级/工作区元数据与各服务配置目录（APFS 上每次 `fsync` + 目录 `SyncDir` 约 4-5 ms），同时确保异常断电不损毁配置与索引；优雅停服采用并发关闭，13 引擎全开停服仅约 89-101 ms。

### 1.2 托管原生内核引擎（PostgreSQL 18 & LiveKit 1.14）实测

与 13 款进程内纯 Go 引擎不同，`postgres` 与 `livekit` 采用**按需托管原生子进程**模型（不启用时主进程零内存与 CPU 开销，运行时二进制缓存于 `~/.midbox/runtimes/`）。

#### PostgreSQL 18（默认崩溃安全模式 `durability=safe`）

| 指标项 | 实测结果 | 说明 |
| :--- | ---: | :--- |
| **首次冷初始化**（同步 `initdb` + 启动 + 建库 + 自动 `clean` 快照） | **1,098.01 ms** | 同步初始化 UTF-8 集群、创建默认库与首份基线快照 |
| **已有数据目录热启动** | **151.59 ms** | 直接拉起 `postgres` 至 PG Wire `Ping` 就绪 |
| **优雅停机**（`SIGINT` Fast Shutdown） | **34.13 ms** | 执行 shutdown checkpoint 安全落盘并清理退出 |
| **灌入示例表**（`seed`，`users` + `orders` 外键表） | **13.25 ms** | 经控制面 `Inspector` + 纯 Go PG Wire v3 执行 |
| **APFS CoW 快照创建**（`snapshots.create`） | **340.76 ms** | Quiesce 停库 -> APFS `cp -cRp` 零拷贝克隆 46.5 MB PGDATA -> 重启就绪 |
| **APFS CoW 快照回滚**（`snapshots.apply`） | **309.77 ms** | Quiesce 停库 -> 自动备份 `_last` -> CoW 替换 `active/` -> 重启就绪 |
| **空载子进程树内存（OS RSS）** | **66.17 MB** | 汇总全部 10 个 PG 进程（postmaster + checkpointer/walwriter 等） |
| **初始 PGDATA 磁盘占用** | **46.48 MB** | APFS / Linux reflink 下新建多个快照几乎不增加额外物理空间 |

> 提示：若在纯临时 CI / 压测中需要更快初始化与写入，可将 `durability` 切换为 `fast`（关闭 `fsync` / `synchronous_commit` / `full_page_writes`）。

#### LiveKit 1.14.1（托管原生 WebRTC SFU）

| 指标项 | 实测结果 | 说明 |
| :--- | ---: | :--- |
| **缓存热启动至 HTTP 就绪** | **149.80 ms** | 生成 `livekit.yaml` 并拉起 `livekit-server` 至 `GET /` 返回 `OK` |
| **优雅停机** | **9.09 ms** | 独立进程组信号优雅退出并清理 `livekit.pid` |
| **空载子进程内存（OS RSS）** | **43.19 MB** | 单个 `livekit-server` 托管进程，不启用时零开销 |

### 1.3 混合实负载基线（6 款核心数据面引擎并发压测）

| 引擎与负载内容 | 总耗时 | 折合吞吐 / 延迟 |
| :--- | ---: | :--- |
| **Redis**：真实 RESP2 TCP Pipeline 10,000 次操作（5,000 `SET` + 5,000 `GET`，批次 100） | **8.93 ms** | 约 **112.0 万 ops/s** |
| **Elasticsearch**：真实 HTTP `/_bulk` 写入 1,000 篇中英文文档 | **13.99 ms** | 约 **7.15 万 docs/s** |
| **Elasticsearch**：真实 HTTP 100 次复合搜索（中文 BM25 + `range` 过滤 + `terms` 聚合） | **59.00 ms** | 平均 **0.59 ms / 次** |
| **S3 Storage**：真实 HTTP 50 次 64 KB `PUT` + `GET`（总计 6.4 MB，每次 `PUT` 含全链路 `fsync` + `SyncDir`） | **764.76 ms** | 约 **8.17 MB/s**（单次持久化 `PUT` 约 14-15 ms） |
| **Kafka**：经控制面 API 创建 3 分区 Topic + 写入 500 条分段日志消息 | **92.25 ms** | 平均 **0.18 ms / 条** |
| **MongoDB**：经控制面 API 创建集合 + 写入 500 篇 BSON 文档 | **28.93 ms** | 平均 **0.06 ms / 篇** |
| **MQTT**：经控制面 API 发布 500 条消息（含 50 条 `retain=true` 触发 `fsync` + `SyncDir` 原子落盘） | **517.08 ms** | Retained 刷盘约 9-10 ms/次；非保留亚毫秒级 |

---

## 二、16 款引擎基准压测（`go test -bench=. -benchmem`）

以下数据均通过 `go test -run='^$' -bench=. -benchmem -benchtime=500ms ./internal/services/...` 在 Apple M4 上实测取得。

### 2.0 16 款引擎核心指标一页速览

| 引擎 | 核心内存 / 路由微基准 | 真实线协议端到端基准 |
| :--- | :--- | :--- |
| **Redis** | `GET` **97.4 ns**（约 1,027 万 ops/s）· `SET` **159.8 ns** | RESP2 Pipeline 100 `SET` **55.1 µs**（约 **182 万 ops/s**） |
| **Kafka** | 分段日志追加 **290.6 万 msgs/s**（2 allocs） | Wire Produce+Fetch **31.9 万 msgs/s**（51.0 µs） |
| **Elasticsearch** | 文档分词倒排写入 **13.5 µs**（约 7.42 万 docs/s） | 5,000 文档聚合 **0.51 ms** · BM25 复合检索 **2.04 ms** |
| **MongoDB** | `_id` 点查 **187.1 ns**（约 534 万 ops/s）· 写入 **608 ns** | BSON `OP_MSG` 插入+查询 **28.1 µs**（约 3.56 万 ops/s） |
| **S3 Storage** | 1 MB 全 `fsync` 写 **58.5 MB/s** · 1 MB 读 **14.47 GB/s** | HTTP 64 KB `PUT`+`GET` **9.12 MB/s**（14.4 ms，含全链路落盘） |
| **MQTT Broker** | Topic Trie 匹配 **418.6 ns**（约 239 万 match/s） | 10 订阅者并发扇出 **4.51 µs**（约 222 万投递/s） |
| **SMTP** | — | TCP `net/smtp` + MIME/OTP 解析 **65.3 µs**（约 1.53 万封/s） |
| **RabbitMQ** | — | 双 TCP AMQP 发布+消费 **16.6 µs**（约 6.04 万 msg/s） |
| **NATS** | Subject 匹配 **16.0 ns**（**0 B / 0 allocs**） | 双 TCP `PUB`->`MSG` **645.6 ns**（约 **155 万 msg/s**） |
| **OTLP** | 50k 满容写 **120.6 ns** · Dashboard 缓存 **26.0 ns**（均 **0 B / 0 allocs**） | HTTP JSON / Protobuf 摄入 **3.02-3.15 µs**（约 31.8-33.1 万 req/s） |
| **PostgreSQL** | — | PG Wire v3 `SELECT 1` **18.4 µs**（5.44 万 qps）· `safe` 写+读 **60.8 µs** |
| **Webhook** | 路径规则匹配 **27.5 ns**（**0 B / 0 allocs**）· Stripe 验签 **501 ns** | TCP HTTP POST 捕获 **37.7 µs**（约 2.65 万 req/s） |
| **LLM Replay Proxy** | 规范化 JSON 缓存键 **1.98 µs**（约 50.5 万 ops/s） | 离线 Cassette 回放：Handler **16.9 µs** · TCP **67.3 µs**（约 1.49 万 req/s） |
| **Nacos** | 内存配置读 **73.7 ns**（约 **1,357 万 ops/s**，1 alloc）· 写 **455.9 ns** | HTTP v3 配置读：Handler **2.68 µs** · TCP **34.0 µs**（约 2.94 万 req/s） |
| **LiveKit** | HS256 JWT 签发 **1.15 µs**（约 87.0 万 tokens/s）· YAML 合并 **2.95 µs** | 托管原生 `livekit-server` Twirp `ListRooms` **65.7 µs**（约 1.52 万 req/s） |
| **MySQL** | — | MySQL Wire v10 `SELECT 1` **23.5 µs**（4.25 万 qps）· InnoDB 写+读 **52.6 µs** |

### 2.1 Redis（`internal/services/redis`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkStoreSet` | 159.8 ns | 约 626 万 ops/s | 159 B | 3 | 内存 KV 写入 |
| `BenchmarkStoreGet` | 97.40 ns | 约 1,027 万 ops/s | 47 B | 2 | 内存 KV 读取 |
| `BenchmarkZRangeTop10Of10k` | 754.7 ns | 约 133 万 ops/s | 1,768 B | 13 | 10,000 成员 SkipList `ZRANGE 0 9` |
| `BenchmarkTCPPipeline100Set` | 55,096 ns | 约 **182 万 ops/s** | 35,921 B | 1,400 | 真实 RESP2 TCP 100 条 Pipeline `SET` |
| `BenchmarkLuaUnlockScript` | 2,286 ns（2.29 µs） | 约 **43.7 万 ops/s** | 15,919 B | 50 | `EVALSHA` 分布式锁 CAS 校验脚本（池化 Lua VM） |
| `BenchmarkLuaSlidingWindowRateLimit` | 3,410 ns（3.41 µs） | 约 **29.3 万 ops/s** | 16,348 B | 62 | `EVALSHA` 滑动窗口限流（`ZREMRANGEBYSCORE`+`ZCARD`+`ZADD`） |

### 2.2 Kafka（`internal/services/kafka`）

| 基准项 | 延迟（ns/op） | 实测吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkProduceStorage` | 22,388 ns | **2,906,413 msgs/s** | 608 B | 2 | 分段顺序日志批量追加（含失败回滚保护） |
| `BenchmarkFetchStorage` | 11,910 ns | 约 8.40 万 batch/s | 95,928 B | 150 | 4 KiB 稀疏索引定位 + 批量读取 |
| `BenchmarkWireProduceFetch` | 51,012 ns | **318,982 msgs/s** | 96,831 B | 125 | 真实 TCP Kafka Wire 编解码 + 读写往返 |

### 2.3 Elasticsearch（`internal/services/es`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkIndexDoc` | 13,476 ns | 约 **7.42 万 docs/s** | 12,312 B | 162 | 单篇文档分词、动态 Mapping 与倒排写入（含写序锁） |
| `BenchmarkSearchBM25` | 2,040,990 ns（**2.04 ms**） | 约 490 qps | 222,712 B | 117 | 5,000 篇文档 `bool` + BM25 + `range` 过滤 |
| `BenchmarkSearchAggs` | 505,780 ns（**0.51 ms**） | 约 1,977 qps | 523,264 B | 132 | 5,000 篇文档 `terms` + `avg` + `stats` 聚合 |

### 2.4 MongoDB（`internal/services/mongo`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkInsert` | 608.4 ns | 约 **164 万 docs/s** | 775 B | 15 | 文档写入 + 索引维护 |
| `BenchmarkFindByID` | 187.1 ns | 约 **534 万 ops/s** | 255 B | 10 | `_id` O(1) 哈希索引点查 |
| `BenchmarkFindBySecondaryIndex` | 228.9 ns | 约 **437 万 ops/s** | 256 B | 11 | 二级索引 O(1) 等值查询 |
| `BenchmarkWireInsertFind` | 28,051 ns | 约 **3.56 万 ops/s** | 4,250 B | 113 | 真实 TCP BSON `OP_MSG` 插入 + 查询往返 |

### 2.5 S3 Storage（`internal/services/s3`）

> 说明：加固后每次对象写入均执行 Blob `fsync` + 父目录 `SyncDir` + 元数据日志 `fsync`（单次落盘约 14 ms，受 APFS 物理刷盘延迟支配），确保断电不丢元数据与对象体；读取路径依然走零全量缓冲流式直读。

| 基准项 | 延迟（ns/op） | 实测吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkPutObject1KB` | 14,093,141 ns | 0.07 MB/s | 2,809 B | 30 | 1 KB 原子临时文件 + `fsync` + `SyncDir` + Journal `Sync` |
| `BenchmarkPutObject1MB` | 17,925,630 ns | **58.50 MB/s** | 7,094 B | 30 | 1 MB 流式写入 + 全链路 `fsync`（仅 7.1 KB 堆分配） |
| `BenchmarkGetObject1KB` | 9,234 ns | 110.89 MB/s | 586 B | 6 | 1 KB 文件读取 |
| `BenchmarkGetObject1MB` | 72,478 ns | **14,467.53 MB/s** | 585 B | 6 | 1 MB 流式读取（Page Cache 命中，仅 585 B 分配） |
| `BenchmarkHTTPPutGet64KB` | 14,368,719 ns | **9.12 MB/s** | 58,209 B | 234 | 真实 HTTP 64 KB 全持久化 `PUT` + `GET` 往返 |

### 2.6 MQTT Broker（`internal/services/mqtt`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkTopicRouterMatch` | 418.6 ns | 约 **239 万 match/s** | 544 B | 4 | Topic Trie 通配符（`+` / `#`）匹配 |
| `BenchmarkBrokerFanOut/subs=1` | 516.2 ns | 约 **194 万 msg/s** | 664 B | 7 | 单订阅者 Broker 扇出 |
| `BenchmarkBrokerFanOut/subs=10` | 4,513 ns | 约 **22.2 万 msg/s** | 3,352 B | 37 | 10 订阅者并发扇出（折合 222 万投递/s） |
| `BenchmarkBrokerFanOut/subs=50` | 20,668 ns | 约 **4.84 万 msg/s** | 16,231 B | 160 | 50 订阅者并发扇出（折合 242 万投递/s） |

### 2.7 SMTP Mail Catcher（`internal/services/smtp`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkSMTPDeliver` | **65,337 ns**（65.34 µs） | 约 **1.53 万封/s** | 8,629 B | 97 | 真实 TCP `net/smtp` `MAIL`/`RCPT`/`DATA` + MIME 解析与 OTP 提取（内存模式） |

### 2.8 RabbitMQ（`internal/services/rabbitmq`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkAMQPPublishConsume` | **16,551 ns**（16.55 µs） | 约 **6.04 万 msg/s** | 2,112 B | 56 | 真实双 TCP 连接 `Basic.Publish` -> 路由 -> `Basic.Deliver` 端到端往返（`fsync=no`） |

### 2.9 NATS（`internal/services/nats`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkSubjectMatch` | **15.96 ns** | 约 **6,266 万 match/s** | **0 B** | **0** | Core NATS Subject `*` / `>` 通配符匹配（零堆分配） |
| `BenchmarkNATSPubSub` | **645.6 ns** | 约 **155 万 msg/s** | 296 B | 13 | 真实双 TCP 连接 `PUB` -> Subject Trie 路由 -> `MSG` 端到端吞吐（32 条批量刷新） |

### 2.10 OTLP Telemetry（`internal/services/otlp`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkOTLPIngestJSON` | **3,149 ns**（3.15 µs） | 约 **31.8 万 req/s** | 3,471 B | 40 | `POST /v1/traces` OTLP/HTTP JSON 解码 + 紧凑环形摄入（内存模式） |
| `BenchmarkOTLPIngestProtobuf` | **3,017 ns**（3.02 µs） | 约 **33.1 万 req/s** | 4,954 B | 71 | `POST /v1/traces` 零依赖手写 Protobuf v1 解码 + 紧凑环形摄入 |
| `BenchmarkStoreAppendMetricsAtCap50k` | **120.6 ns** | 约 **829 万 pts/s** | **0 B** | **0** | 50,000 满容环形存储持续覆盖写入 Metric（紧凑编码 + 字符串驻留） |
| `BenchmarkStoreAppendSpansAtCap50k` | **212.5 ns** | 约 **471 万 spans/s** | **0 B** | **0** | 50,000 满容环形存储持续覆盖写入 Span（零堆分配） |
| `BenchmarkSelfDashboard50k` | **25.96 ns** | 约 **3,852 万 qps** | **0 B** | **0** | 50,000 满容窗口下自监控 Dashboard 缓存命中聚合查询 |

### 2.11 PostgreSQL（`internal/services/postgres`）

在托管原生 PostgreSQL 18 实例（默认 `durability=safe`，开启 `fsync=on`、`synchronous_commit=on`、`full_page_writes=on`）上通过内置零依赖纯 Go PG Wire v3 客户端实测：

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkWireSelect1` | **18,371 ns**（18.37 µs） | 约 **5.44 万 qps** | 280 B | 16 | 真实 TCP PG Wire v3 `SELECT 1` 端到端往返 |
| `BenchmarkWireInsertAndSelect` | **60,812 ns**（60.81 µs） | 约 **1.64 万 ops/s** | 751 B | 39 | 真实 TCP PG Wire v3 `INSERT ... RETURNING` + 主键 `SELECT` 双往返（`durability=safe`） |

### 2.12 Webhook Catcher（`internal/services/webhook`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkRuleMatch` | **27.50 ns** | 约 **3,636 万 match/s** | **0 B** | **0** | 路径通配符（`*`/`?`）+ HTTP 方法规则匹配（零堆分配） |
| `BenchmarkVerifySignatureStripe` | **501.0 ns** | 约 **200 万 ops/s** | 968 B | 15 | Stripe `t=<ts>,v1=<hex>` HMAC-SHA256 诊断验签 |
| `BenchmarkWebhookIngestMemory` | **3,898 ns**（3.90 µs） | 约 **25.7 万 req/s** | 10,952 B | 64 | HTTP Handler JSON 捕获、格式化与内存写入（`persist=false`） |
| `BenchmarkWebhookHTTPCapture` | **37,739 ns**（37.74 µs） | 约 **2.65 万 req/s** | 13,621 B | 148 | 真实 TCP HTTP `POST` 捕获 -> 响应头 `X-Midbox-Webhook-ID` 端到端往返 |

### 2.13 LLM Replay Proxy（`internal/services/llmproxy`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkRequestKeyCanonicalJSON` | **1,981 ns**（1.98 µs） | 约 **50.5 万 ops/s** | 1,531 B | 41 | HTTP 方法 + 排序 Query + 规范化 JSON 体 SHA-256 哈希键计算 |
| `BenchmarkReplayHitMemoryHandler` | **16,852 ns**（16.85 µs） | 约 **5.93 万 req/s** | 11,514 B | 81 | HTTP Handler 命中磁盘 Cassette 离线回放 |
| `BenchmarkHTTPReplayHitTCP` | **67,316 ns**（67.32 µs） | 约 **1.49 万 req/s** | 13,254 B | 152 | 真实 TCP HTTP `POST /v1/chat/completions` 离线确定性回放端到端往返 |

### 2.14 Nacos（`internal/services/nacos`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkStoreGetConfig` | **73.71 ns** | 约 **1,357 万 ops/s** | 240 B | 1 | 内存索引配置读取（返回只读副本） |
| `BenchmarkStorePublishConfigMemory` | **455.9 ns** | 约 **219 万 ops/s** | 991 B | 5 | 内存模式配置发布 + MD5 计算 + 历史记录 |
| `BenchmarkFuzzyConfigKeyMatch` | **3,175 ns**（3.18 µs） | 约 **31.5 万 match/s** | 9,218 B | 112 | Nacos 3.x Fuzzy Watch `ns>>groupPat>>dataIdPat` 通配符匹配 |
| `BenchmarkHTTPv3ConfigGet` | **2,679 ns**（2.68 µs） | 约 **37.3 万 req/s** | 8,133 B | 48 | `/nacos/v3/client/cs/config` HTTP Handler 查询与 JSON 序列化 |
| `BenchmarkHTTPv3ConfigGetTCP` | **34,027 ns**（34.03 µs） | 约 **2.94 万 req/s** | 7,932 B | 102 | 真实 TCP HTTP v3 配置查询端到端往返 |

### 2.15 LiveKit（`internal/services/livekit`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkMintAccessToken` | **1,149 ns**（1.15 µs） | 约 **87.0 万 tokens/s** | 2,457 B | 19 | 纯 Go HS256 参与者 Access JWT 签发 |
| `BenchmarkRenderLiveKitConfig` | **2,947 ns**（2.95 µs） | 约 **33.9 万 ops/s** | 4,554 B | 85 | `livekit.yaml` 渲染与 `custom_yaml` 深度合并 |
| `BenchmarkTwirpListRooms` | **65,689 ns**（65.69 µs） | 约 **1.52 万 req/s** | 9,008 B | 100 | 真实托管原生 `livekit-server` Twirp `RoomService/ListRooms` 端到端往返 |

### 2.16 MySQL（`internal/services/mysql`）

在托管原生 MySQL 8.4.8 实例（`durability=fast`、`innodb_buffer_pool_size=32M`）上通过内置零依赖纯 Go MySQL Wire v10 客户端实测：

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkWireSelect1` | **23,511 ns**（23.51 µs） | 约 **4.25 万 qps** | 272 B | 18 | 真实 TCP MySQL Wire v10 `SELECT 1` 端到端往返 |
| `BenchmarkWireInsertAndSelect` | **52,609 ns**（52.61 µs） | 约 **1.90 万 ops/s** | 923 B | 36 | 真实 TCP MySQL Wire v10 InnoDB `INSERT` + 主键 `SELECT` 双往返 |

---

## 三、容量规划与调优建议

| 引擎类别 | 包含服务 | 内存/磁盘模型与关键调优项 |
| :--- | :--- | :--- |
| **磁盘流式与文件托管引擎** | `s3`、`kafka`、`llmproxy`、`nacos` | • **`s3` / `kafka`**：S3 大对象流式 `io.Copy` 零全量缓冲且全链路 `fsync` 落盘，Kafka 分段 `.log` 仅驻留 4 KiB 稀疏索引，可承载远超内存的数据量；Kafka 可通过 `retention_mb` / `retention_ms` 与 `fsync`（默认 `everysec`）平衡吞吐与磁盘占用<br>• **`llmproxy`**：每个请求/WS 会话按规范化 SHA-256 独立存为 `cassettes/<sha256>.json`，回放按需读取磁盘，内存占用极低<br>• **`nacos`**：配置明文落盘为 `configs/<ns>/<group>/<dataId>` + 内存索引，可通过 `max_history_per_config`（默认 `50`）与 `persist: false` 控制磁盘历史与压测吞吐 |
| **内存 + WAL / 快照引擎** | `redis`、`es`、`mongo`、`rabbitmq` | 建议将单机工作集控制在数百 MB 至数 GB；默认均采用 `fsync: "everysec"`（CI 压测可改为 `no`/`none`，重要单机数据可切 `always`）；四款引擎均具备自动 Compaction / 重写与残缺尾行自愈，也可在控制台手动触发 Compact；RabbitMQ 默认 `max_queue_messages: 100000` 防止堆积撑爆内存 |
| **有界环形缓冲引擎** | `otlp`、`mqtt`、`nats`、`smtp`、`webhook` | • **`otlp`**：紧凑二进制冷字段编码 + 字符串驻留 + 每秒 WAL `Sync`，默认单信号上限 `max_records: 10000`（可按 `max_spans`/`max_metrics`/`max_logs` 单独覆写至 `500000`）、滚动保留 `retention_hours: 6`、自监控采集间隔 `scrape_interval_sec: 20`（设 `self_monitor: false` 走 `atomic.Bool` 零开销路径）<br>• **`mqtt` / `nats`**：实时流环形缓冲默认 `max_message_ring: 1000`（可调 `50-50000`）；NATS JetStream 文件型流在 `PubAck` 前同步落盘；可设 `persist_history: false` 关闭 `history.jsonl`<br>• **`smtp` / `webhook`**：分别默认 `max_messages: 500`（单封 `10 MB`）与 `max_requests: 500`（单次 Body `4 MB`），超限自动淘汰最旧记录；高频压测可设 `persist: false` |
| **托管原生子进程** | `postgres`、`mysql`、`livekit` | • **`postgres`**：默认 `durability: "safe"`（开启 `fsync`、`synchronous_commit`、`full_page_writes`，CI 可切 `fast`）、`shared_buffers: "32MB"`、`max_connections: 50`，空载汇总 RSS 约 **66 MB**，不启用时不占任何内存；APFS 与 Btrfs/XFS 上多个 CoW 快照共享未改动页块几乎零额外空间；在 ext4/NTFS（回退完整拷贝）上建议定期清理不再需要的历史快照与 `pre-v*` 切换保护快照<br>• **`mysql`**：支持 `8.4` LTS / `8.0` / `5.7` 分系列隔离，默认关闭 `performance_schema`、`mysqlx` 与 binlog、`innodb_buffer_pool_size: "64M"`、`durability: "safe"`（CI 可切 `fast`），不启用时零开销，支持 APFS/reflink CoW 快照与版本切换自动保护快照<br>• **`livekit`**：单进程空载 RSS 约 **43 MB**，不启用时零开销；本地回环语音联调可开启 `rtc_force_tcp: true` 免 `coturn` 穿透 |

---

## 四、本地复现压测

```bash
# 运行全部 16 款中间件的 Go 基准压测
make bench

# 指定单个中间件压测（示例）
go test -run='^$' -bench=. -benchmem ./internal/services/nacos/...
go test -run='^$' -bench=. -benchmem ./internal/services/llmproxy/...
go test -run='^$' -bench=. -benchmem ./internal/services/livekit/...
go test -run='^$' -bench=. -benchmem ./internal/services/otlp/...
go test -run='^$' -bench=. -benchmem ./internal/services/postgres/...
go test -run='^$' -bench=. -benchmem ./internal/services/mysql/...

# 构建单文件查看最终体积
make build && ls -lh dist/midbox
```
