# MidBox 性能与资源占用基准报告

本文档记录 MidBox 单文件二进制在真实运行态下的**冷热启动耗时、OS 内存占用（RSS）、Go 堆内存、CPU、文件描述符与磁盘占用**，以及全部 6 款内置中间件的**微基准与真实线协议基准压测数据**。

## 测试环境

| 项目 | 规格 |
| :--- | :--- |
| CPU | Apple M4（10 核，arm64） |
| 操作系统 | macOS 15.8.1（darwin/arm64） |
| Go 版本 | `go1.27.0`（`CGO_ENABLED=0`，仅 3 个纯 Go 依赖：`gopher-lua`、`klauspost/compress`、`pierrec/lz4/v4`） |
| 单文件体积（`dist/midbox`） | **11.3 MB**（`11,833,874 bytes`，含 6 款中间件引擎 + Lua 5.1 VM + 纯 Go Snappy/LZ4/Zstd 编解码 + 内嵌 React 19 控制台） |
| 复现命令 | `make build`、`make bench`（`go test -bench=. -benchmem ./internal/services/...`） |

---

## 一、单进程资源占用与启动速度实测

通过编译后的真实单文件 `./dist/midbox serve` 在独立临时配置与数据目录中依次测量 5 种典型状态（进程稳态采样）：

| 运行场景 | 启动 / 恢复耗时 | OS RSS 内存 | Go Heap 内存 | 静默 CPU | 打开 FD 数 | 数据目录落盘 | 持久化条目 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **仅控制台**（`--no-autostart`，0 引擎） | **10.15 ms** | **10.84 MB** | 0.45 MB | 0.00% | 12 | 0 KB | 0 |
| **6 引擎全开 · 空载待机**（Redis/Kafka/ES/Mongo/S3/MQTT） | **8.20 ms** | **12.17 MB** | 1.10 MB | 0.00% | 21 | 0 KB | 0 |
| **6 引擎全开 · 灌入全部 Demo 数据** | — | **15.91 MB** | 2.88 MB | 0.10% | 39 | 17 KB | 52 |
| **6 引擎全开 · 混合实负载后稳态**（见下方明细） | 停服 **1.19 ms** | **37.66 MB** | 14.89 MB | 0.00% | 48 | 3.80 MB | 7,122 |
| **6 引擎全开 · 含 7,122 条数据冷重启恢复** | **29.47 ms** | **30.89 MB** | 12.96 MB | 0.00% | — | 3.80 MB | 7,122 / 7,122 |

> 对比传统本地 Docker Compose 全家桶（Redis + Kafka + Elasticsearch + MongoDB + MinIO + Mosquitto 通常需要 2.5 - 4.5 GB 内存与数十秒冷启动），MidBox 全开 6 个引擎静默仅占 **12.17 MB RSS**、**约 8 ms 冷启动**，且静默 CPU 为 **0.00%**。

### 混合实负载明细（场景 4，单进程同时承载 6 款引擎）

| 引擎与负载内容 | 总耗时 | 折合吞吐 / 延迟 |
| :--- | ---: | :--- |
| **Redis**：真实 RESP2 TCP Pipeline 10,000 次操作（5,000 `SET` + 5,000 `GET`，批次 100） | 10.23 ms | 约 **97.8 万 ops/s** |
| **Elasticsearch**：真实 HTTP `/_bulk` 写入 1,000 篇中英文文档 | 20.30 ms | 约 **4.9 万 docs/s** |
| **Elasticsearch**：真实 HTTP 100 次复合搜索（中文 BM25 + `range` 过滤 + `terms` 聚合） | 48.85 ms | 平均 **0.49 ms / 次** |
| **S3 Storage**：真实 HTTP 50 次 64 KB `PUT` + `GET`（总计 6.4 MB 磁盘往返） | 19.50 ms | 约 **328 MB/s** |
| **Kafka**：经控制面 API 创建 3 分区 Topic + 写入 500 条分段日志消息 | 34.37 ms | 平均 **0.07 ms / 条** |
| **MongoDB**：经控制面 API 创建集合 + 写入 500 篇 BSON 文档 | 31.27 ms | 平均 **0.06 ms / 篇** |
| **MQTT**：经控制面 API 发布 500 条消息（含 50 条 `retain=true` 触发 `fsync` 原子落盘） | 303.84 ms | Retained 原子刷盘约 5 - 6 ms/次；非保留亚毫秒级 |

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

---

## 三、容量规划与调优建议

- **持久化策略权衡**：`redis`、`kafka`、`es`、`mongo` 均默认采用 `fsync: "everysec"`（兼顾吞吐与最多 1 秒丢失窗口）；CI 临时测试环境可设为 `no`/`none` 获得更高写吞吐，单机重要数据可切换为 `always`。
- **内存占用模型**：
  - `s3` 与 `kafka` 属于**磁盘流式引擎**（S3 大对象流式 `io.Copy` 零全量缓冲、Kafka 数据落分段 `.log` 仅保留稀疏索引），可承载远超可用内存的数据规模。
  - `redis`、`es`、`mongo` 为**内存引擎 + WAL/快照持久化**，建议按单机工作集内存控制在数百 MB 至数 GB 级别；写入频繁后可在控制台 `Quick Start / Runtime` 一键触发 `Compact AOF` / `Compact Snapshot` 回收日志体积。
  - `mqtt` 的控制台实时流环形缓冲区默认保留最近 `1000` 条消息（可通过 `max_message_ring` 调整），防止长时间高吞吐发布导致内存无限增长。

## 四、本地复现压测

```bash
# 运行全部 6 款中间件的 Go 基准压测
make bench

# 指定单个中间件压测（示例：Kafka / ES）
go test -bench=. -benchmem ./internal/services/kafka/...
go test -bench=. -benchmem ./internal/services/es/...

# 构建单文件查看最终体积
make build && ls -lh dist/midbox
```
