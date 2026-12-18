# MidBox 性能与资源占用基准报告

本文档记录 MidBox 单文件二进制在真实运行态下的**冷热启动耗时、OS 内存占用（RSS）、Go 堆内存、CPU、文件描述符与磁盘占用**，以及全部 12 款内置中间件（11 款进程内 Go 引擎 + 托管原生 PostgreSQL 16/17/18）的**微基准与真实线协议基准压测数据**。

## 测试环境

| 项目 | 规格 |
| :--- | :--- |
| CPU | Apple M4（10 核，arm64） |
| 操作系统 | macOS 15.8.1（darwin/arm64，APFS） |
| Go 版本 | `go1.27.0`（`CGO_ENABLED=0`，仅 4 个纯 Go 依赖：`gopher-lua`、`klauspost/compress`、`pierrec/lz4/v4`、`ulikunitz/xz`） |
| 单文件体积（`dist/midbox`） | **15.6 MiB**（`16,342,722 bytes`，含 12 款中间件引擎 + 托管运行时/CoW 快照引擎 + Lua 5.1 VM + 纯 Go Snappy/LZ4/Zstd/XZ 编解码 + OTLP Protobuf 解码与自监控 + 内嵌 React 19 控制台） |
| 复现命令 | `make build`、`make bench`（`go test -bench=. -benchmem ./internal/services/...`） |

---

## 一、单进程资源占用与启动速度实测

通过编译后的真实单文件 `./dist/midbox serve` 在独立临时配置与数据目录中依次测量 5 种典型状态（进程稳态采样；Go Heap 取自 `/api/overview`，OS RSS 与 CPU 取自 `ps`，打开 FD 数按 `lsof -p <pid>` 数值文件描述符统计）：

| 运行场景 | 启动 / 恢复耗时 | OS RSS 内存 | Go Heap 内存 | 静默 CPU | 打开 FD 数 | 数据目录落盘 | 持久化条目 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **仅控制台**（`--no-autostart`，0 引擎） | **8.84 ms** | **11.14 MB** | 0.59 MB | 0.00% | 7 | 0 KB | 0 |
| **10 引擎全开 · 纯空载待机**（`otlp.self_monitor=false`） | **14.83 ms** | **14.02 MB** | 1.64 MB | 0.00% | 24 | 0 KB | 0 |
| **10 引擎全开 · 默认空载待机**（含 `otlp.self_monitor=true`） | **13.00 ms** | **14.45 MB** | 1.84 MB | 0.00% | 24 | 25.9 KB | 68（自监控） |
| **10 引擎全开 · 全部灌入 Demo 数据**（10 服务 `seed_demo`/`demo`） | 停服 **78.19 ms** | **19.44 MB** | 2.54 MB | 0.00% | 42 | 102.6 KB | 238 |
| **10 引擎全开 · 含持久化数据冷重启恢复** | **18.10 ms** | **16.98 MB** | 3.20 MB | 0.00% | 42 | 130.6 KB | 306（全量恢复） |

> 对比传统本地 Docker Compose 全家桶（Redis + Kafka + Elasticsearch + MongoDB + MinIO + Mosquitto + Mailpit + RabbitMQ + NATS + OTel Collector 通常需要 3.5 - 6.0 GB 内存与数十秒冷启动），MidBox 单进程全开 10 款引擎默认静默仅占 **14.45 MB RSS**（关闭 OTLP 自监控为 **14.02 MB RSS**）、**约 13 - 15 ms 冷启动**，且静默 CPU 保持 **0.00%**。

### 10 引擎 Demo 灌入与冷重启恢复明细

- **10 服务 `seed_demo` / `demo` 总耗时**：160.06 ms（全部经控制台 `/api/services/{type}/inspect` 写入并落盘），写入后 10 款引擎共 **238 条**（Redis 7、Kafka 8、ES 14、MongoDB 11、S3 7、MQTT 5、SMTP 4、RabbitMQ 7、NATS 7、OTLP 168 含自监控），总数据目录占用 **102.6 KB**（`105,081 bytes`）。
- **优雅停服与冷重启**：`SIGTERM` 全引擎刷盘停服耗时 **78.19 ms**；冷重启拉起控制面并恢复全部 10 款引擎仅需 **18.10 ms**，9 款业务引擎 **70 / 70** 条目 100% 完整恢复，OTLP 原持久化 168 条完整恢复并追加冷重启阶段自监控采集的 68 条指标与日志（合计 **236 条**，总计 306 条，数据目录 130.6 KB）。

### 混合实负载明细（6 款核心数据面引擎并发压测基线）

| 引擎与负载内容 | 总耗时 | 折合吞吐 / 延迟 |
| :--- | ---: | :--- |
| **Redis**：真实 RESP2 TCP Pipeline 10,000 次操作（5,000 `SET` + 5,000 `GET`，批次 100） | 10.23 ms | 约 **97.8 万 ops/s** |
| **Elasticsearch**：真实 HTTP `/_bulk` 写入 1,000 篇中英文文档 | 20.30 ms | 约 **4.9 万 docs/s** |
| **Elasticsearch**：真实 HTTP 100 次复合搜索（中文 BM25 + `range` 过滤 + `terms` 聚合） | 48.85 ms | 平均 **0.49 ms / 次** |
| **S3 Storage**：真实 HTTP 50 次 64 KB `PUT` + `GET`（总计 6.4 MB 磁盘往返） | 19.50 ms | 约 **328 MB/s** |
| **Kafka**：经控制面 API 创建 3 分区 Topic + 写入 500 条分段日志消息 | 34.37 ms | 平均 **0.07 ms / 条** |
| **MongoDB**：经控制面 API 创建集合 + 写入 500 篇 BSON 文档 | 31.27 ms | 平均 **0.06 ms / 篇** |
| **MQTT**：经控制面 API 发布 500 条消息（含 50 条 `retain=true` 触发 `fsync` 原子落盘） | 303.84 ms | Retained 原子刷盘约 5 - 6 ms/次；非保留亚毫秒级 |

### 托管原生 PostgreSQL（PG 18）资源占用与 CoW 快照实测

与其他 10 款进程内 Go 引擎不同，`postgres` 采用**按需托管原生子进程**模型（不启用时主进程零额外内存与 CPU 开销，运行时二进制独立缓存于 `~/.midbox/runtimes/`，不膨胀单文件主二进制）。以下为 Apple M4 + macOS APFS 下托管原生 PostgreSQL 18（默认开发态参数：`shared_buffers=32MB`、`fsync=off`、`synchronous_commit=off`）的实测数据：

| 指标项 | 实测结果 | 说明 |
| :--- | ---: | :--- |
| **首次冷初始化**（`initdb` + 启动 + 建默认库 + 自动 `clean` 快照） | **802.64 ms** | 包含初始化 UTF-8 集群、创建 `midbox` 库与首份基线快照 |
| **已有数据目录热启动** | **75.66 ms** | 已有 `PGDATA` 直接拉起 `postgres` 至 PG Wire `Ping` 就绪 |
| **优雅停机**（`SIGINT` Fast Shutdown） | **3.89 ms** | 安全落盘并清理退出 |
| **灌入示例表**（`seed`，创建 `users` + `orders` 外键表及示例数据） | **11.22 ms** | 经控制面 `Inspector` + 纯 Go PG Wire v3 执行 |
| **APFS CoW 快照创建**（`snapshots.create`） | **252.85 ms** | 全流程：优雅停库 -> APFS `cp -cRp` 零拷贝克隆 46.5 MB PGDATA -> 重启就绪 |
| **APFS CoW 快照回滚**（`snapshots.apply`） | **242.33 ms** | 全流程：优雅停库 -> 自动备份 `_last` -> CoW 替换 `active/` -> 重启就绪 |
| **空载子进程树内存（OS RSS）** | **55.50 MB** | 汇总全部 9 个 PG 进程（postmaster + io/checkpointer/walwriter 等） |
| **初始 PGDATA 磁盘占用** | **46.48 MB** | APFS / Linux reflink 下新建多个快照几乎不增加额外物理磁盘空间 |

> 相比 Docker 运行官方 `postgres` 镜像（通常占用数百 MB 镜像/容器层、数秒冷启动且难以亚秒级整库回滚），MidBox 托管原生 PG 在本地开发态热启动仅 **约 75 ms**、静默总 RSS 仅 **约 55.5 MB**，并可在 **约 250 ms** 内完成整库 CoW 快照与回滚。

---

## 二、各引擎基准压测数据（`go test -bench=. -benchmem`）

以下为执行 `go test -bench=. -benchmem -benchtime=500ms ./internal/services/...` 的实测原始指标：

### 1. Redis（`internal/services/redis`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配（B/op） | 分配次数（allocs/op） | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkStoreSet` | 95.92 ns | 约 1,042 万 ops/s | 111 B | 2 | 内存 KV 写入 |
| `BenchmarkStoreGet` | 64.12 ns | 约 1,560 万 ops/s | 15 B | 1 | 内存 KV 读取 |
| `BenchmarkZRangeTop10Of10k` | 627.4 ns | 约 159 万 ops/s | 1,688 B | 12 | 10,000 成员 SkipList `ZRANGE 0 9` |
| `BenchmarkTCPPipeline100Set` | 51,310 ns | 约 195 万 ops/s | 35,927 B | 1,400 | 真实 RESP2 TCP 100 条 Pipeline `SET` |
| `BenchmarkLuaUnlockScript` | **2,264 ns**（2.26 µs） | 约 **44.2 万 ops/s** | 15,888 B | 49 | `EVALSHA` 分布式锁 CAS 校验脚本（池化 Lua VM） |
| `BenchmarkLuaSlidingWindowRateLimit` | **3,411 ns**（3.41 µs） | 约 **29.3 万 ops/s** | 16,216 B | 60 | `EVALSHA` 滑动窗口限流（`ZREMRANGEBYSCORE`+`ZCARD`+`ZADD`） |

### 2. Kafka（`internal/services/kafka`）

| 基准项 | 延迟（ns/op） | 实测吞吐 | 内存分配（B/op） | 分配次数（allocs/op） | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkProduceStorage` | 30,711 ns | **2,150,696 msgs/s** | 399 B | 1 | 分段顺序日志批量追加 |
| `BenchmarkFetchStorage` | 13,502 ns | 约 7.4 万 batch/s | 95,928 B | 150 | 4 KB 稀疏索引定位 + 批量读取 |
| `BenchmarkWireProduceFetch` | 53,802 ns | **302,623 msgs/s** | 96,621 B | 124 | 真实 TCP Kafka Wire 编解码 + 读写往返 |

### 3. Elasticsearch（`internal/services/es`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配（B/op） | 分配次数（allocs/op） | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkIndexDoc` | 11,949 ns | 约 **8.37 万 docs/s** | 12,505 B | 162 | 单篇文档分词、动态 Mapping 与倒排写入 |
| `BenchmarkSearchBM25` | 2,221,007 ns（**2.22 ms**） | 约 450 qps | 222,616 B | 116 | 5,000 篇文档 `bool` + BM25 + `range` 过滤 |
| `BenchmarkSearchAggs` | 522,535 ns（**0.52 ms**） | 约 1,914 qps | 523,168 B | 131 | 5,000 篇文档 `terms` + `avg` + `stats` 聚合 |

### 4. MongoDB（`internal/services/mongo`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配（B/op） | 分配次数（allocs/op） | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkInsert` | 963.2 ns | 约 **104 万 docs/s** | 775 B | 15 | 文档写入 + 索引维护 |
| `BenchmarkFindByID` | 150.0 ns | 约 **667 万 ops/s** | 223 B | 9 | `_id` O(1) 哈希索引点查 |
| `BenchmarkFindBySecondaryIndex` | 186.2 ns | 约 **537 万 ops/s** | 224 B | 10 | 二级索引 O(1) 等值查询 |
| `BenchmarkWireInsertFind` | 29,096 ns | 约 **3.44 万 ops/s** | 4,229 B | 112 | 真实 TCP BSON `OP_MSG` 插入 + 查询往返 |

### 5. S3 Storage（`internal/services/s3`）

| 基准项 | 延迟（ns/op） | 实测吞吐 | 内存分配（B/op） | 分配次数（allocs/op） | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkPutObject1KB` | 130,246 ns | 7.86 MB/s | 2,258 B | 23 | 1 KB 原子临时文件 + rename 落盘 |
| `BenchmarkPutObject1MB` | 1,870,592 ns | **560.56 MB/s** | 2,247 B | 23 | 1 MB 流式写入（仅 2.2 KB 堆分配，零全量缓冲） |
| `BenchmarkGetObject1KB` | 8,822 ns | 116.08 MB/s | 586 B | 6 | 1 KB 文件读取 |
| `BenchmarkGetObject1MB` | 70,358 ns | **14,903.40 MB/s** | 586 B | 6 | 1 MB 流式读取（Page Cache 命中，仅 586 B 分配） |
| `BenchmarkHTTPPutGet64KB` | 436,156 ns | **300.52 MB/s** | 57,820 B | 235 | 真实 HTTP 64 KB `PUT` + `GET` 往返 |

### 6. MQTT Broker（`internal/services/mqtt`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配（B/op） | 分配次数（allocs/op） | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkTopicRouterMatch` | 420.9 ns | 约 **238 万 match/s** | 544 B | 4 | Topic Trie 通配符（`+` / `#`）匹配 |
| `BenchmarkBrokerFanOut/subs=1` | 483.2 ns | 约 **207 万 msg/s** | 664 B | 7 | 单订阅者 Broker 扇出 |
| `BenchmarkBrokerFanOut/subs=10` | 3,734 ns | 约 **26.8 万 msg/s** | 3,352 B | 37 | 10 订阅者并发扇出（折合 268 万投递/s） |
| `BenchmarkBrokerFanOut/subs=50` | 18,747 ns | 约 **5.33 万 msg/s** | 16,232 B | 160 | 50 订阅者并发扇出（折合 266 万投递/s） |

### 7. SMTP Mail Catcher（`internal/services/smtp`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配（B/op） | 分配次数（allocs/op） | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkSMTPDeliver` | **68,560 ns**（68.56 µs） | 约 **1.46 万封/s** | 8,583 B | 95 | 真实 TCP `net/smtp` `MAIL`/`RCPT`/`DATA` + MIME 解析与 OTP 提取（内存模式） |

### 8. RabbitMQ / AMQP 0-9-1（`internal/services/rabbitmq`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配（B/op） | 分配次数（allocs/op） | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkAMQPPublishConsume` | **17,037 ns**（17.04 µs） | 约 **5.87 万 msg/s** | 2,112 B | 56 | 真实双 TCP 连接 `Basic.Publish` -> 队列路由 -> `Basic.Deliver` 端到端往返（`fsync=no`） |

### 9. NATS Core（`internal/services/nats`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配（B/op） | 分配次数（allocs/op） | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkSubjectMatch` | **14.89 ns** | 约 **6,716 万 match/s** | **0 B** | **0** | Core NATS Subject `*` / `>` 通配符匹配（零堆分配） |
| `BenchmarkNATSPubSub` | **632.0 ns** | 约 **158 万 msg/s** | 296 B | 13 | 真实双 TCP 连接 `PUB` -> Subject Trie 路由 -> `MSG` 端到端吞吐（32 条批量刷新） |

### 10. OTLP Telemetry（`internal/services/otlp`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配（B/op） | 分配次数（allocs/op） | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkOTLPIngestJSON` | **4,368 ns**（4.37 µs） | 约 **22.9 万 req/s** | 3,677 B | 41 | `POST /v1/traces` OTLP/HTTP JSON 解码 + 环形存储摄入（内存模式） |
| `BenchmarkOTLPIngestProtobuf` | **3,070 ns**（3.07 µs） | 约 **32.6 万 req/s** | 4,530 B | 52 | `POST /v1/traces` 零依赖手写 OTLP Protobuf v1 解码 + 环形存储摄入（内存模式） |

### 11. PostgreSQL（`internal/services/postgres`）

以下在托管原生 PostgreSQL 18.6 实例上通过内置零依赖纯 Go PG Wire v3 客户端实测：

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配（B/op） | 分配次数（allocs/op） | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkWireSelect1` | **19,575 ns**（19.58 µs） | 约 **5.11 万 qps** | 280 B | 16 | 真实 TCP PG Wire v3 `SELECT 1` 端到端往返 |
| `BenchmarkWireInsertAndSelect` | **53,048 ns**（53.05 µs） | 约 **1.89 万 ops/s** | 753 B | 39 | 真实 TCP PG Wire v3 `INSERT ... RETURNING` + 主键 `SELECT` 双往返（`fsync=off`） |

### 12. Webhook Catcher（`internal/services/webhook`）

| 基准项 | 延迟（ns/op） | 折合吞吐 | 内存分配（B/op） | 分配次数（allocs/op） | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkRuleMatch` | **27.76 ns** | 约 **3,602 万 match/s** | **0 B** | **0** | 路径通配符（`*`/`?`）+ HTTP 方法规则匹配（零堆分配） |
| `BenchmarkVerifySignatureStripe` | **500.2 ns** | 约 **200 万 ops/s** | 968 B | 15 | Stripe `t=<ts>,v1=<hex>` HMAC-SHA256 诊断验签 |
| `BenchmarkWebhookIngestMemory` | **4,848 ns**（4.85 µs） | 约 **20.6 万 req/s** | 10,922 B | 64 | HTTP Handler JSON 捕获、格式化与内存写入（`persist=false`） |
| `BenchmarkWebhookHTTPCapture` | **36,215 ns**（36.22 µs） | 约 **2.76 万 req/s** | 13,723 B | 148 | 真实 TCP HTTP `POST` 捕获 -> 响应头 `X-Midbox-Webhook-ID` 端到端往返（内存模式） |

---

## 三、容量规划与调优建议

- **持久化策略权衡**：`redis`、`kafka`、`es`、`mongo`、`rabbitmq` 均默认采用 `fsync: "everysec"`（兼顾吞吐与最多 1 秒丢失窗口）；CI 临时测试环境可设为 `no`/`none` 获得更高写吞吐，单机重要数据可切换为 `always`。
- **内存与磁盘占用模型**：
  - `s3` 与 `kafka` 属于**磁盘流式引擎**（S3 大对象流式 `io.Copy` 零全量缓冲、Kafka 数据落分段 `.log` 仅保留稀疏索引），可承载远超可用内存的数据规模。
  - `redis`、`es`、`mongo` 为**内存引擎 + WAL/快照持久化**，建议按单机工作集内存控制在数百 MB 至数 GB 级别；写入频繁后可在控制台 `Quick Start / Runtime` 一键触发 `Compact AOF` / `Compact Snapshot` 回收日志体积。
  - `mqtt` 与 `nats` 的控制台实时流环形缓冲区默认各保留最近 `1000` 条消息（均可通过 `max_message_ring` 在 `50 - 50000` 间调整，NATS 还可设 `persist_history: false` 关闭 `history.jsonl` 落盘），防止长时间高吞吐发布导致内存无限增长。
  - `smtp` 按 `max_messages`（默认 `500`，范围 `10 - 50000`）与 `max_size_mb`（默认 `10 MB`，范围 `1 - 100`）控制 `.eml` 磁盘与索引保留规模，超限时自动淘汰最早邮件并压缩 `index.jsonl`；高频压测场景可将 `persist` 设为 `false`。
  - `webhook` 按 `max_requests`（默认 `500`，范围 `10 - 50000`）与 `max_body_mb`（默认 `4 MB`，范围 `1 - 64`）控制 `bodies/*.bin` 与 `index.jsonl` 的保留规模，超限时自动淘汰最旧记录并同步清理对应 Body 文件；高频压测场景可将 `persist` 设为 `false`。
  - `rabbitmq` 通过 `max_queue_messages`（默认 `100000`，范围 `100 - 5000000`）限制单队列就绪消息上限，持久化消息写 `messages.wal` 并自动压缩为 `messages.snap`，避免堆积撑爆内存或磁盘。
  - `otlp` 通过 `max_spans`、`max_metrics`、`max_logs`（默认各 `5000`，范围 `100 - 100000`）做有界环形淘汰与 JSONL WAL 压缩；自监控默认每 `5s` 采集一次（`scrape_interval_sec`，范围 `1 - 300`），长跑环境可调大采集间隔，或设置 `self_monitor: false` 走 `atomic.Bool` 零开销关闭路径。
  - `postgres` 以独立原生子进程运行，默认 `shared_buffers: "32MB"`、`max_connections: 50`，空载汇总 RSS 约 **55 MB**（不启动时不占任何内存）；在 macOS APFS 与 Linux Btrfs/XFS 上，多个 CoW 快照共享未改动的数据页块，几乎零额外空间开销；在 ext4/NTFS（降级为完整拷贝）上建议定期清理不再需要的历史快照与自动生成的 `pre-v*` 切换保护快照。

## 四、本地复现压测

```bash
# 运行全部 12 款中间件的 Go 基准压测
make bench

# 指定单个中间件压测（示例：Webhook / PostgreSQL / Kafka / NATS / OTLP / RabbitMQ）
go test -bench=. -benchmem ./internal/services/webhook/...
go test -bench=. -benchmem ./internal/services/postgres/...
go test -bench=. -benchmem ./internal/services/kafka/...
go test -bench=. -benchmem ./internal/services/nats/...
go test -bench=. -benchmem ./internal/services/otlp/...
go test -bench=. -benchmem ./internal/services/rabbitmq/...

# 构建单文件查看最终体积
make build && ls -lh dist/midbox
```
