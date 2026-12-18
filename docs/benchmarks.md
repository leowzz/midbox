# MidBox 性能与资源占用基准报告

本文档记录 MidBox 单文件二进制在真实运行态下的**冷热启动耗时、OS 内存占用（RSS）、Go 堆内存、文件描述符与磁盘占用**，以及全部 **12 款中间件**（11 款进程内纯 Go 引擎 + 托管原生 PostgreSQL 16/17/18）的**微基准与真实线协议基准压测数据**。

## 核心亮点速览

| 维度 | 实测表现 | 参考背景 |
| :--- | :--- | :--- |
| **单文件体积** | **15.8 MiB**（`16,527,618 bytes`） | `CGO_ENABLED=0` 纯 Go，仅 4 个依赖，含 12 款引擎与内嵌 React 19 控制台 |
| **11 款内置引擎全开** | 冷启动 **10-15 ms** · 空载 RSS **约 20 MB** | 对比 Docker Compose 全家桶（通常 3.5-6.0 GB 内存、数十秒启动） |
| **托管原生 PostgreSQL 18** | 热启动 **75.7 ms** · CoW 快照/回滚 **约 245 ms** | 按需启停，空载进程树 RSS **55.5 MB**，不启用时零额外开销 |
| **零堆分配热路径** | NATS 路由 **15.6 ns** · Webhook 规则 **27.7 ns** · OTLP 50k 满容写 **120 ns** | 均为 **0 B/op · 0 allocs/op** |
| **真实线协议峰值** | Redis Pipeline **约 181 万 ops/s** · NATS **约 161 万 msg/s** · Kafka **32.8 万 msg/s** | S3 1 MB 流式写 **694 MB/s** / 读 **14.4 GB/s** |

## 测试环境

| 项目 | 规格 |
| :--- | :--- |
| CPU / 系统 | Apple M4（10 核，arm64） · macOS 15.8.1（APFS） |
| Go 工具链 | `go1.27.0`（`CGO_ENABLED=0`，仅 4 个纯 Go 依赖：`gopher-lua`、`klauspost/compress`、`pierrec/lz4/v4`、`ulikunitz/xz`） |
| 产物规格 | `dist/midbox` **15.8 MiB**（`16,527,618 bytes`） |
| 复现命令 | `make build`、`go test -run='^$' -bench=. -benchmem -benchtime=500ms ./internal/services/...` |

---

## 一、单进程资源占用与启动速度

### 1.1 11 款纯 Go 内置引擎全开实测

在独立临时配置与数据目录中依次运行编译后的单文件 `./dist/midbox serve`（含 Redis、Kafka、ES、MongoDB、S3、MQTT、SMTP、Webhook、RabbitMQ、NATS、OTLP 全部 11 款纯 Go 引擎）。启动耗时计时至 `/api/overview` 报告全部目标引擎就绪；Go Heap 取自 `/api/overview`，OS RSS 与 CPU 取自稳态 `ps`（启动 3 s 后采样），FD 数按 `lsof -p <pid>` 数值描述符统计：

| 运行场景 | 就绪耗时 | 优雅停服 | OS RSS | Go Heap | 静默 CPU | 打开 FD | 数据落盘 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **仅控制台**（`--no-autostart`，0 引擎） | **7.30 ms** | 1.05 ms | **13.50 MB** | 0.86 MB | 0.0% | 9 | 1.2 KB |
| **11 引擎全开 · 纯空载**（`otlp.self_monitor=false`） | **9.99 ms** | 61.22 ms | **19.72 MB** | 1.55 MB | 0.1% | 28 | 1.2 KB |
| **11 引擎全开 · 默认空载**（`otlp.self_monitor=true`） | **12.70 ms** | 56.20 ms | **20.28 MB** | 1.62 MB | 0.5% | 28 | 25.0 KB |
| **11 引擎全开 · 全部灌入 Demo 数据**（`seed_demo` 共 **174.41 ms**） | — | 58.73 ms | **22.70 MB** | 4.24 MB | 0.0% | 46 | 93.0 KB |
| **11 引擎全开 · 含持久化数据冷重启恢复** | **14.54 ms** | 55.58 ms | **22.80 MB** | 3.48 MB | 0.0% | 46 | 114.9 KB |

> 说明：数据落盘基础 1.2 KB 为首次自动生成的 Dev Root CA 证书；macOS `ps %cpu` 为近数秒衰减均值，启动后稍作静置即回落至 `0.0%`。

### 1.2 托管原生 PostgreSQL（PG 18）与 CoW 快照实测

与其他 11 款进程内纯 Go 引擎不同，`postgres` 采用**按需托管原生子进程**模型（不启用时主进程零内存与 CPU 开销，运行时二进制缓存于 `~/.midbox/runtimes/`）。以下为 Apple M4 + APFS 下默认开发态参数（`shared_buffers=32MB`、`fsync=off`、`synchronous_commit=off`）实测结果：

| 指标项 | 实测结果 | 说明 |
| :--- | ---: | :--- |
| **首次冷初始化**（`initdb` + 启动 + 建库 + 自动 `clean` 快照） | **802.64 ms** | 初始化 UTF-8 集群、创建默认库与首份基线快照 |
| **已有数据目录热启动** | **75.66 ms** | 直接拉起 `postgres` 至 PG Wire `Ping` 就绪 |
| **优雅停机**（`SIGINT` Fast Shutdown） | **3.89 ms** | 安全落盘并清理退出 |
| **灌入示例表**（`seed`，`users` + `orders` 外键表） | **11.22 ms** | 经控制面 `Inspector` + 纯 Go PG Wire v3 执行 |
| **APFS CoW 快照创建**（`snapshots.create`） | **252.85 ms** | Quiesce 停库 -> APFS `cp -cRp` 零拷贝克隆 46.5 MB PGDATA -> 重启就绪 |
| **APFS CoW 快照回滚**（`snapshots.apply`） | **242.33 ms** | Quiesce 停库 -> 自动备份 `_last` -> CoW 替换 `active/` -> 重启就绪 |
| **空载子进程树内存（OS RSS）** | **55.50 MB** | 汇总全部 9 个 PG 进程（postmaster + checkpointer/walwriter 等） |
| **初始 PGDATA 磁盘占用** | **46.48 MB** | APFS / Linux reflink 下新建多个快照几乎不增加额外物理空间 |

### 1.3 混合实负载基线（6 款核心数据面引擎并发压测）

| 引擎与负载内容 | 总耗时 | 折合吞吐 / 延迟 |
| :--- | ---: | :--- |
| **Redis**：真实 RESP2 TCP Pipeline 10,000 次操作（5,000 `SET` + 5,000 `GET`，批次 100） | 10.23 ms | 约 **97.8 万 ops/s** |
| **Elasticsearch**：真实 HTTP `/_bulk` 写入 1,000 篇中英文文档 | 20.30 ms | 约 **4.9 万 docs/s** |
| **Elasticsearch**：真实 HTTP 100 次复合搜索（中文 BM25 + `range` 过滤 + `terms` 聚合） | 48.85 ms | 平均 **0.49 ms / 次** |
| **S3 Storage**：真实 HTTP 50 次 64 KB `PUT` + `GET`（总计 6.4 MB 磁盘往返） | 19.50 ms | 约 **328 MB/s** |
| **Kafka**：经控制面 API 创建 3 分区 Topic + 写入 500 条分段日志消息 | 34.37 ms | 平均 **0.07 ms / 条** |
| **MongoDB**：经控制面 API 创建集合 + 写入 500 篇 BSON 文档 | 31.27 ms | 平均 **0.06 ms / 篇** |
| **MQTT**：经控制面 API 发布 500 条消息（含 50 条 `retain=true` 触发 `fsync` 原子落盘） | 303.84 ms | Retained 刷盘约 5-6 ms/次；非保留亚毫秒级 |

---

## 二、12 款引擎基准压测（`go test -bench=. -benchmem`）

以下数据均通过 `go test -run='^$' -bench=. -benchmem -benchtime=500ms ./internal/services/...` 在 Apple M4 上实测取得。

### 2.0 12 款引擎核心指标一页速览

| 引擎 | 核心内存 / 路由微基准 | 真实线协议端到端基准 |
| :--- | :--- | :--- |
| **Redis** | `GET` **96.9 ns**（约 1,032 万 ops/s）· `SET` **151.5 ns** | RESP2 Pipeline 100 `SET` **55.3 µs**（约 **181 万 ops/s**） |
| **Kafka** | 分段日志追加 **271.7 万 msgs/s**（1 alloc） | Wire Produce+Fetch **32.8 万 msgs/s**（49.7 µs） |
| **Elasticsearch** | 文档分词倒排写入 **12.3 µs**（约 8.1 万 docs/s） | 5,000 文档聚合 **0.47 ms** · BM25 复合检索 **2.03 ms** |
| **MongoDB** | `_id` 点查 **169.0 ns**（约 592 万 ops/s）· 写入 **563 ns** | BSON `OP_MSG` 插入+查询 **29.2 µs**（约 3.42 万 ops/s） |
| **S3 Storage** | 1 MB 流式写 **693.6 MB/s** · 1 MB 读 **14.44 GB/s** | HTTP 64 KB `PUT`+`GET` **306.0 MB/s**（428 µs） |
| **MQTT Broker** | Topic Trie 匹配 **426.0 ns**（约 235 万 match/s） | 10 订阅者并发扇出 **3.47 µs**（约 288 万投递/s） |
| **SMTP** | — | TCP `net/smtp` + MIME/OTP 解析 **62.3 µs**（约 1.60 万封/s） |
| **RabbitMQ** | — | 双 TCP AMQP 发布+消费 **16.3 µs**（约 6.15 万 msg/s） |
| **NATS** | Subject 匹配 **15.6 ns**（**0 B / 0 allocs**） | 双 TCP `PUB`->`MSG` **621.3 ns**（约 **161 万 msg/s**） |
| **OTLP** | 50k 满容写 **119.9 ns**（**0 B / 0 allocs**）· Dashboard **27.7 µs** | HTTP JSON / Protobuf 摄入 **2.87-2.88 µs**（约 34.8 万 req/s） |
| **PostgreSQL** | — | PG Wire v3 `SELECT 1` **19.9 µs**（5.01 万 qps）· 写+读 **51.3 µs** |
| **Webhook** | 路径规则匹配 **27.7 ns**（**0 B / 0 allocs**）· Stripe 验签 **564 ns** | TCP HTTP POST 捕获 **37.5 µs**（约 2.67 万 req/s） |

### 2.1 Redis（`internal/services/redis`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkStoreSet` | 151.5 ns | 约 660 万 ops/s | 159 B | 3 | 内存 KV 写入 |
| `BenchmarkStoreGet` | 96.90 ns | 约 1,032 万 ops/s | 47 B | 2 | 内存 KV 读取 |
| `BenchmarkZRangeTop10Of10k` | 777.7 ns | 约 129 万 ops/s | 1,768 B | 13 | 10,000 成员 SkipList `ZRANGE 0 9` |
| `BenchmarkTCPPipeline100Set` | 55,256 ns | 约 **181 万 ops/s** | 35,928 B | 1,400 | 真实 RESP2 TCP 100 条 Pipeline `SET` |
| `BenchmarkLuaUnlockScript` | 2,649 ns（2.65 µs） | 约 **37.7 万 ops/s** | 15,925 B | 50 | `EVALSHA` 分布式锁 CAS 校验脚本（池化 Lua VM） |
| `BenchmarkLuaSlidingWindowRateLimit` | 3,360 ns（3.36 µs） | 约 **29.8 万 ops/s** | 16,362 B | 62 | `EVALSHA` 滑动窗口限流（`ZREMRANGEBYSCORE`+`ZCARD`+`ZADD`） |

### 2.2 Kafka（`internal/services/kafka`）

| 基准项 | 延迟（ns/op） | 实测吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkProduceStorage` | 23,990 ns | **2,716,563 msgs/s** | 399 B | 1 | 分段顺序日志批量追加 |
| `BenchmarkFetchStorage` | 10,507 ns | 约 9.52 万 batch/s | 95,927 B | 150 | 4 KiB 稀疏索引定位 + 批量读取 |
| `BenchmarkWireProduceFetch` | 49,689 ns | **327,915 msgs/s** | 96,622 B | 124 | 真实 TCP Kafka Wire 编解码 + 读写往返 |

### 2.3 Elasticsearch（`internal/services/es`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkIndexDoc` | 12,340 ns | 约 **8.10 万 docs/s** | 12,413 B | 162 | 单篇文档分词、动态 Mapping 与倒排写入 |
| `BenchmarkSearchBM25` | 2,025,811 ns（**2.03 ms**） | 约 494 qps | 222,712 B | 117 | 5,000 篇文档 `bool` + BM25 + `range` 过滤 |
| `BenchmarkSearchAggs` | 472,058 ns（**0.47 ms**） | 约 2,118 qps | 523,264 B | 132 | 5,000 篇文档 `terms` + `avg` + `stats` 聚合 |

### 2.4 MongoDB（`internal/services/mongo`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkInsert` | 563.2 ns | 约 **178 万 docs/s** | 768 B | 15 | 文档写入 + 索引维护 |
| `BenchmarkFindByID` | 169.0 ns | 约 **592 万 ops/s** | 255 B | 10 | `_id` O(1) 哈希索引点查 |
| `BenchmarkFindBySecondaryIndex` | 208.4 ns | 约 **480 万 ops/s** | 256 B | 11 | 二级索引 O(1) 等值查询 |
| `BenchmarkWireInsertFind` | 29,248 ns | 约 **3.42 万 ops/s** | 4,252 B | 113 | 真实 TCP BSON `OP_MSG` 插入 + 查询往返 |

### 2.5 S3 Storage（`internal/services/s3`）

| 基准项 | 延迟（ns/op） | 实测吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkPutObject1KB` | 150,588 ns | 6.80 MB/s | 2,655 B | 27 | 1 KB 原子临时文件 + rename 落盘 |
| `BenchmarkPutObject1MB` | 1,511,791 ns | **693.60 MB/s** | 2,713 B | 27 | 1 MB 流式写入（仅 2.7 KB 堆分配，零全量缓冲） |
| `BenchmarkGetObject1KB` | 9,018 ns | 113.55 MB/s | 585 B | 6 | 1 KB 文件读取 |
| `BenchmarkGetObject1MB` | 72,603 ns | **14,442.59 MB/s** | 585 B | 6 | 1 MB 流式读取（Page Cache 命中，仅 585 B 分配） |
| `BenchmarkHTTPPutGet64KB` | 428,339 ns | **306.00 MB/s** | 57,041 B | 232 | 真实 HTTP 64 KB `PUT` + `GET` 往返 |

### 2.6 MQTT Broker（`internal/services/mqtt`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkTopicRouterMatch` | 426.0 ns | 约 **235 万 match/s** | 544 B | 4 | Topic Trie 通配符（`+` / `#`）匹配 |
| `BenchmarkBrokerFanOut/subs=1` | 436.4 ns | 约 **229 万 msg/s** | 664 B | 7 | 单订阅者 Broker 扇出 |
| `BenchmarkBrokerFanOut/subs=10` | 3,469 ns | 约 **28.8 万 msg/s** | 3,352 B | 37 | 10 订阅者并发扇出（折合 288 万投递/s） |
| `BenchmarkBrokerFanOut/subs=50` | 20,207 ns | 约 **4.95 万 msg/s** | 16,232 B | 160 | 50 订阅者并发扇出（折合 247 万投递/s） |

### 2.7 SMTP Mail Catcher（`internal/services/smtp`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkSMTPDeliver` | **62,341 ns**（62.34 µs） | 约 **1.60 万封/s** | 8,620 B | 97 | 真实 TCP `net/smtp` `MAIL`/`RCPT`/`DATA` + MIME 解析与 OTP 提取（内存模式） |

### 2.8 RabbitMQ（`internal/services/rabbitmq`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkAMQPPublishConsume` | **16,273 ns**（16.27 µs） | 约 **6.15 万 msg/s** | 2,112 B | 56 | 真实双 TCP 连接 `Basic.Publish` -> 路由 -> `Basic.Deliver` 端到端往返（`fsync=no`） |

### 2.9 NATS（`internal/services/nats`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkSubjectMatch` | **15.58 ns** | 约 **6,418 万 match/s** | **0 B** | **0** | Core NATS Subject `*` / `>` 通配符匹配（零堆分配） |
| `BenchmarkNATSPubSub` | **621.3 ns** | 约 **161 万 msg/s** | 296 B | 13 | 真实双 TCP 连接 `PUB` -> Subject Trie 路由 -> `MSG` 端到端吞吐（32 条批量刷新） |

### 2.10 OTLP Telemetry（`internal/services/otlp`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkOTLPIngestJSON` | **2,874 ns**（2.87 µs） | 约 **34.8 万 req/s** | 3,527 B | 42 | `POST /v1/traces` OTLP/HTTP JSON 解码 + 紧凑环形摄入（内存模式） |
| `BenchmarkOTLPIngestProtobuf` | **2,884 ns**（2.88 µs） | 约 **34.7 万 req/s** | 4,953 B | 71 | `POST /v1/traces` 零依赖手写 Protobuf v1 解码 + 紧凑环形摄入 |
| `BenchmarkStoreAppendMetricsAtCap50k` | **119.9 ns** | 约 **834 万 pts/s** | **0 B** | **0** | 50,000 满容环形存储持续覆盖写入 Metric（紧凑编码 + 字符串驻留） |
| `BenchmarkStoreAppendSpansAtCap50k` | **206.5 ns** | 约 **484 万 spans/s** | **0 B** | **0** | 50,000 满容环形存储持续覆盖写入 Span（零堆分配） |
| `BenchmarkSelfDashboard50k` | **27,735 ns**（27.74 µs） | 约 **3.61 万 qps** | 141,209 B | 143 | 50,000 满容窗口下自监控 Dashboard 聚合查询 |

### 2.11 PostgreSQL（`internal/services/postgres`）

在托管原生 PostgreSQL 18 实例上通过内置零依赖纯 Go PG Wire v3 客户端实测：

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkWireSelect1` | **19,945 ns**（19.95 µs） | 约 **5.01 万 qps** | 280 B | 16 | 真实 TCP PG Wire v3 `SELECT 1` 端到端往返 |
| `BenchmarkWireInsertAndSelect` | **51,257 ns**（51.26 µs） | 约 **1.95 万 ops/s** | 756 B | 39 | 真实 TCP PG Wire v3 `INSERT ... RETURNING` + 主键 `SELECT` 双往返（`fsync=off`） |

### 2.12 Webhook Catcher（`internal/services/webhook`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配 | 分配次数 | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkRuleMatch` | **27.73 ns** | 约 **3,606 万 match/s** | **0 B** | **0** | 路径通配符（`*`/`?`）+ HTTP 方法规则匹配（零堆分配） |
| `BenchmarkVerifySignatureStripe` | **564.2 ns** | 约 **177 万 ops/s** | 968 B | 15 | Stripe `t=<ts>,v1=<hex>` HMAC-SHA256 诊断验签 |
| `BenchmarkWebhookIngestMemory` | **3,783 ns**（3.78 µs） | 约 **26.4 万 req/s** | 10,951 B | 64 | HTTP Handler JSON 捕获、格式化与内存写入（`persist=false`） |
| `BenchmarkWebhookHTTPCapture` | **37,511 ns**（37.51 µs） | 约 **2.67 万 req/s** | 13,775 B | 148 | 真实 TCP HTTP `POST` 捕获 -> 响应头 `X-Midbox-Webhook-ID` 端到端往返 |

---

## 三、容量规划与调优建议

| 引擎类别 | 包含服务 | 内存/磁盘模型与关键调优项 |
| :--- | :--- | :--- |
| **磁盘流式引擎** | `s3`、`kafka` | S3 大对象流式 `io.Copy` 零全量缓冲，Kafka 分段 `.log` 仅驻留 4 KiB 稀疏索引，可承载远超内存的数据量；Kafka 可通过 `retention_mb` / `retention_ms` 与 `fsync`（默认 `everysec`）平衡吞吐与磁盘占用 |
| **内存 + WAL / 快照引擎** | `redis`、`es`、`mongo`、`rabbitmq` | 建议将单机工作集控制在数百 MB 至数 GB；默认均采用 `fsync: "everysec"`（CI 压测可改为 `no`/`none`，重要单机数据可切 `always`）；写入密集后可在控制台触发 `Compact AOF` / `Compact Snapshot` 回收日志体积；RabbitMQ 默认 `max_queue_messages: 100000` 防止堆积撑爆内存 |
| **有界环形缓冲引擎** | `otlp`、`mqtt`、`nats`、`smtp`、`webhook` | • **`otlp`**：紧凑二进制冷字段编码 + 字符串驻留，默认单信号上限 `max_records: 10000`（可按 `max_spans`/`max_metrics`/`max_logs` 单独覆写至 `500000`）、滚动保留 `retention_hours: 6`、自监控采集间隔 `scrape_interval_sec: 20`（设 `self_monitor: false` 走 `atomic.Bool` 零开销路径）<br>• **`mqtt` / `nats`**：实时流环形缓冲默认 `max_message_ring: 1000`（可调 `50-50000`）；NATS 可设 `persist_history: false` 关闭 `history.jsonl`<br>• **`smtp` / `webhook`**：分别默认 `max_messages: 500`（单封 `10 MB`）与 `max_requests: 500`（单次 Body `4 MB`），超限自动淘汰最旧记录；高频压测可设 `persist: false` |
| **托管原生子进程** | `postgres` | 默认 `shared_buffers: "32MB"`、`max_connections: 50`，空载汇总 RSS 约 **55 MB**，不启用时不占任何内存；APFS 与 Btrfs/XFS 上多个 CoW 快照共享未改动页块几乎零额外空间；在 ext4/NTFS（回退完整拷贝）上建议定期清理不再需要的历史快照与 `pre-v*` 切换保护快照 |

---

## 四、本地复现压测

```bash
# 运行全部 12 款中间件的 Go 基准压测
make bench

# 指定单个中间件压测（示例）
go test -run='^$' -bench=. -benchmem ./internal/services/otlp/...
go test -run='^$' -bench=. -benchmem ./internal/services/webhook/...
go test -run='^$' -bench=. -benchmem ./internal/services/postgres/...
go test -run='^$' -bench=. -benchmem ./internal/services/kafka/...

# 构建单文件查看最终体积
make build && ls -lh dist/midbox
```
