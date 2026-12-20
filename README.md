# <img src="./docs/assets/logo.svg" alt="MidBox" width="32" height="32" valign="middle" /> MidBox

**简体中文** | [English](./README.en.md)

**一个单文件 Go 二进制，内置 12 款真协议中间件与统一控制台——告别本地与 CI 的 Docker 中间件全家桶。**

> A single-binary, polyglot embedded middleware stack with a unified web console — real wire protocols, zero Docker, copy-a-folder backups.

**15.8 MiB 单文件（零 CGO）** · **11 款纯 Go 内置引擎 + 托管原生 PostgreSQL** · **零鉴权 + 同端口自动 TLS** · **多命名空间隔离** · **Agent 友好 CLI**

<p align="center">
  <img src="./docs/assets/screenshot-dashboard.webp" alt="MidBox 统一控制台与自监控面板" width="100%" />
</p>

| PostgreSQL 托管运行时与数据浏览 | Redis 工作台与快速上手 |
| :---: | :---: |
| <img src="./docs/assets/screenshot-postgres.webp" alt="PostgreSQL 工作台" width="100%" /> | <img src="./docs/assets/screenshot-redis.webp" alt="Redis 工作台" width="100%" /> |

---

## 定位与边界

MidBox 的目标是将「写代码之前先运维一排基础设施」的成本压缩到零，同时在单进程内提供贴近真实组件的协议兼容性与吞吐表现。

- **适用场景**
  - **本机与内网开发/联调**：一条命令替代整套 `docker-compose.yml`；多命名空间（Namespace）独立端口与数据目录隔离；拷贝目录即可完整备份或迁移状态。
  - **零侵入直替开发依赖**：全中间件**零鉴权 + 同端口自动识别 SSL/TLS**，切换目标时只需修改 `host:port`，业务侧原有密码、Token、SigV4 签名与 TLS 配置无需改动。
  - **CI / 集成测试**：免 service container，10-15 ms 级冷启动，官方 SDK / CLI 零改造直连。
- **刻意不做（边界）**
  - **不做鉴权与安全隔离**（严禁暴露公网或用于生产）：所有中间件与控制面均忽略客户端传入的密码、Token、签名、ACL 与客户端证书并按协议放行。
  - **不做分布式集群与高可用**：单机单节点开发态定位，线上请切回对应官方组件（协议兼容、无痛切换）。
  - **不堆砌冷门边缘特性**：聚焦日常 80% 高频能力，未支持命令明确返回标准协议错误码；控制台仅管理本进程内中间件。

---

## 内置中间件（12 款）

MidBox 采用双引擎范式：**11 款进程内纯 Go 引擎**（零外部依赖、毫秒级启停）+ **1 款托管原生内核引擎**（`postgres`，独立缓存官方二进制并集成 CoW 秒级快照）。全部 12 款均支持**同端口明文与 SSL/TLS 自动识别**。

| 中间件 | 默认端口 | 协议与核心能力 | 存储与持久化 | 控制台工作台 |
| :--- | :--- | :--- | :--- | :--- |
| **Redis**（`redis`） | `:6379` | RESP2 / Inline / Pipeline / Lua 5.1 / Streams / PubSub | 内存 + SkipList ZSet + `appendonly.aof`（非阻塞重写） | Keys / Runtime / CLI |
| **Kafka**（`kafka`） | `:9092` | Kafka Wire（26 API Key / 5 种压缩 / 宽松 SASL） | 分段顺序日志 + 4 KiB 稀疏索引 + `offsets.json` | Topics & Stream / Consumer Groups |
| **Elasticsearch**（`es`） | `:9200` | ES 8.14 HTTP JSON（19 Query / 16 Aggs / 中英文分词） | 内存倒排 + BM25 + `wal.jsonl` / `snapshot.json` | Dev Console / Indices |
| **MongoDB**（`mongo`） | `:27017` | `OP_MSG` / `OP_QUERY` / `OP_COMPRESSED` + BSON（37 命令） | 内存 BSON + 二级哈希/TTL 索引 + 二进制 WAL/Snapshot | Collections / Query & Pipeline |
| **S3 Storage**（`s3`） | `:9000` | S3 HTTP XML（SigV4 宽松直通 / Multipart / Versioning） | 本地流式文件实体 + 每桶元数据日志 | Objects / Buckets |
| **MQTT Broker**（`mqtt`） | `:1883` | MQTT v3.1.1 & v5.0（TCP / `mqtts` / WS `/mqtt` / `wss`） | Topic Trie + `retained.json` & `sessions.json` | Live Stream / Retained / Clients |
| **SMTP Mail Catcher**（`smtp`） | `:1025` | SMTP / ESMTP（宽松 `AUTH` / 隐式 SMTPS / `STARTTLS`） | 原子 `.eml` 文件 + `index.jsonl` | Inbox（HTML/文本/附件/OTP）/ Send Test |
| **Webhook Catcher**（`webhook`） | `:9789` | HTTP / HTTPS（路径规则 / 故障注入 / Targets 自动转发） | `bodies/*.bin` + `index.jsonl` + `rules.json` + `targets.json` | Requests / Targets / Rules / Replay |
| **RabbitMQ**（`rabbitmq`） | `:5672` | AMQP 0-9-1（Exchange/Queue/QoS/DLX/Confirms/`amqps`） | `topology.json` + 分段 WAL (`messages.wal`/`messages.snap`) | Queues / Exchanges / Publish |
| **NATS**（`nats`） | `:4222` | Core NATS + JetStream（Streams / Consumers / KV / 原地 TLS） | Subject Trie + `history.jsonl` + `jetstream/` 持久化流 | Live Stream / Subscriptions / Clients |
| **OTLP Telemetry**（`otlp`） | `:4318`<br>`:4317` | OTLP HTTP & gRPC + Prom Remote Write + Loki Push | 紧凑有界环形存储 + `traces`/`metrics`/`logs.jsonl` + 自监控 | Traces Waterfall / Metrics / Logs |
| **PostgreSQL**（`postgres`） | `:5432` | PG Wire v3（托管原生 PG 16/17/18 + `SSLRequest` TLS） | 原生 PGDATA + APFS/reflink CoW 秒级快照与回滚 | Browser / Query / Snapshots / Quick Start |

- **能力与边界**：各引擎完整命令、操作符、配置参数与不支持项，见 [**功能与兼容边界清单（`docs/compatibility.md`）**](./docs/compatibility.md)；托管原生 PG 详细用法见 [**PostgreSQL 指南（`docs/postgres.md`）**](./docs/postgres.md)。
- **规划扩展**：MySQL（托管原生二进制 + CoW 快照）、Vector DB / Qdrant（Embedded HNSW + Snapshot）。

---

## 核心设计原则

1. **真协议直替，零鉴权 + 自动 TLS**：监听官方默认端口、对齐标准错误码；自动在 `<data_dir>/_tls/ca.crt` 持久化本地 Dev Root CA 并按 SNI 动态签发证书（亦可指定 `tls_cert`/`tls_key`），客户端原有凭据与 TLS 配置零改动直连。
2. **单文件，零 CGO**：`CGO_ENABLED=0` 纯 Go 编译，仅 4 个纯 Go 依赖（`gopher-lua`、`klauspost/compress`、`lz4`、`xz`），前端控制台经 `embed.FS` 内嵌，无 Docker / JVM / Python 依赖。
3. **对路引擎，不硬凑（Polyglot Embedded）**：按数据访问特征匹配轻量存储模型——KV/文档/搜索用内存数据结构 + WAL/AOF 压缩，消息流用分段顺序日志 + 稀疏索引，对象存储用本地流式文件实体，遥测用紧凑有界环形存储，关系型数据库用托管原生内核 + CoW 快照。
4. **统一控制面**：通过插件化 `core.Registry` + `core.Supervisor` 统一管理全部中间件的生命周期、配置热更新、端口校验、多命名空间隔离与自监控。

---

## 快速开始

```bash
# 编译单文件（零 CGO，含内嵌 React 19 控制台）
make build

# 启动统一控制面（控制台默认 http://127.0.0.1:20480，自动拉起已启用中间件）
./dist/midbox serve

# 指定启用多个中间件
./dist/midbox serve --enable redis,postgres,s3,kafka,es,mongo,mqtt,smtp,webhook,rabbitmq,nats,otlp

# 仅启动控制面，按需在控制台手动开启中间件
./dist/midbox serve --no-autostart

# 查看已编译注册的中间件清单
./dist/midbox list
```

官方 SDK 与 CLI（`redis-cli`、`psql`/`pgx`/`psycopg`、`aws s3`/`minio-go`、`kcat`/`franz-go`、`mosquitto`/`paho`、`curl`/ES SDK、`mongosh`/Mongo Driver、`swaks`/`net/smtp`、`amqp091-go`/`pika`、`nats` CLI/`nats.go`、OpenTelemetry OTLP HTTP/gRPC SDK、Prometheus、Promtail/Alloy）直接连接对应端口即可使用。

---

## CLI 与 Agent 自动化

`midbox` 为脚本、CI 与 AI Agent 提供完整控制面 CLI：

- **机器可读**：全部控制面命令支持 `--json`（stdout 输出干净 JSON，stderr 输出 `{"error":"..."}`），约定退出码 `0` 成功、`1` 运行时/健康检查失败、`2` 参数错误。
- **跨实例与多环境**：支持 `--addr`（`MIDBOX_ADDR`）、`--instance`/`-i`/`--pid`（`MIDBOX_INSTANCE`）、`--ns`/`--project`（`MIDBOX_NS`），且支持前置 PID 直接远程执行（如 `midbox 28390 mail otp`）。

```bash
# 1. 后台拉起（幂等）并等待健康就绪
./dist/midbox up --enable redis,smtp,webhook,otlp --json
./dist/midbox health --wait 10s --services redis,smtp,webhook,otlp

# 2. 全局实例发现与跨实例管理（免 -i 直传 PID / 目录名 / 地址）
./dist/midbox ps -a                                 # 列出本机全部运行中的实例
./dist/midbox env 28390 --format export             # 导出指定实例的连接串环境变量
./dist/midbox 28390 start redis                     # 前置 PID 直接操作指定实例
./dist/midbox down 28390                            # 优雅停止指定实例（--all 停止全部）

# 3. 环境变量注入、命名空间与配置管理
eval "$(./dist/midbox env --format export)"
./dist/midbox config set redis --port 6380 --set databases=8
./dist/midbox ns create ci-e2e --enable redis,smtp --activate
./dist/midbox seed all --json

# 4. 高频快捷命令与通用 Inspector
./dist/midbox redis SET session:agent "ready"
./dist/midbox pg "SELECT id, email FROM users LIMIT 5"
./dist/midbox snapshot create postgres before-mig --desc "Seeded baseline"
./dist/midbox snapshot apply postgres before-mig    # 亚秒级 CoW 回滚（自动留存 _last）
./dist/midbox runtime status postgres --version 18
./dist/midbox mail otp                              # 提取最近邮件里的验证码
./dist/midbox webhook target add local http://127.0.0.1:8080 --prefix /hooks --auto-forward
./dist/midbox webhook wait --path /hooks/orders     # 阻塞等待匹配的 HTTP/HTTPS 回调
./dist/midbox webhook replay last                   # 一键重放到映射/默认目标
./dist/midbox otlp traces --status error --json     # 排查错误链路与日志
./dist/midbox inspect kafka topics --ns default

# 5. Agent 单次离线自发现与优雅停机
./dist/midbox describe --json
./dist/midbox describe webhook --json
./dist/midbox down --json
```

---

## 从总览找到服务

选择命名空间后，在总览按名称、分组、地址或端口搜索服务。可以直接启动、复制连接地址，或点服务名进入工作台。筛选期间批量操作不可用。全部停止会先列出当前空间的目标，确认后也会关闭这些服务的自动启动。常驻部署检查列出按用途划分的要求。实际运行状态请用 [`midbox home status`](docs/home.md) 核对。

## 在 Webhook 中验证通知重试

打开 Webhook 工作台的「重试示例」，服务停止时也能使用。从请求详情进入时，先确认“处理已成功，但响应丢失”的假设。内置测试使用合成事件，独立启动临时 Redis 和 SMTP 捕获器，不复制请求内容，不切换活动命名空间。

```bash
midbox plan --out retry.json
midbox run retry.json --strategy always --out before.json   # 故意复现重复发信，退出码 3
midbox replay before.json --strategy dedupe --compare before.json --out after.json
```

比较时既要看到同一事件的邮件从两封降到一封，也要确认两条不同事件各发一封。[重试测试指南](docs/scenarios.md) 包含受信应用接入、原生 Redis 验证、MCP 权限和常驻前的检查边界。

## 单独保留短期遥测

需要长期观察一个本机服务时，可以用同一程序单独运行受限的数值指标接收器。它使用独立的身份、端口、读写凭据和检查点目录。原有开发环境无需配置，也不会因运行回归测试而启用常驻接收器。

```sh
midbox home plan --config docs/home.example.json --json
midbox describe home --json
```

[常驻遥测指南](docs/home.md) 包含安装、首个采样、只读 Agent、资源上限、重启和故障恢复说明。只适合允许丢失的短期汇总数据。

## 目录结构

```text
cmd/midbox/                 CLI 入口、多实例发现、高频快捷命令与离线自发现
internal/config/            多命名空间配置模型与原子持久化 (.midbox/midbox.json + .midbox/namespaces/*.json)
internal/core/              控制面抽象 (Service / Inspector / Registry / Supervisor / AutoTLS / TelemetryHub)
internal/console/           控制面 REST API + embed.FS 内嵌统一控制台
internal/runtime/           托管原生运行时管理 (PG 16/17/18 四级解析、离线导入与自动缓存)
internal/snapshot/          跨平台 CoW 目录快照与原子回滚引擎 (APFS / Linux reflink / 兜底拷贝)
internal/services/
  ├── redis/                RESP2 / SkipList ZSet / Bitmaps / Streams / Lua 5.1 / AOF
  ├── kafka/                Kafka Wire (26 APIs) / 5 压缩算法 / 分段日志 / 消费组
  ├── es/                   ES 8.14 HTTP JSON / 倒排索引 / BM25 / CJK 分词 / WAL
  ├── mongo/                OP_MSG & OP_COMPRESSED / BSON / 21 聚合阶段 / TTL 索引
  ├── s3/                   S3 HTTP XML / SigV4 宽松直通 / Multipart / Versioning / Tagging
  ├── mqtt/                 MQTT v3.1.1 & v5.0 / TCP & WS / Topic Trie / 持久会话
  ├── smtp/                 SMTP & ESMTP / 隐式 SMTPS & STARTTLS / MIME / OTP 提取
  ├── webhook/              HTTP & HTTPS 捕获 / 路径规则与故障注入 / Targets 自动转发 / Replay
  ├── rabbitmq/             AMQP 0-9-1 / Exchange & Queue / QoS / DLX / Confirms / WAL
  ├── nats/                 Core NATS + JetStream (Streams / Consumers / KV) / 原地 TLS
  ├── otlp/                 OTLP HTTP & gRPC / Prom Remote Write / Loki Push / 紧凑环形存储 / 自监控
  └── postgres/             托管原生 PG 16/17/18 / 纯 Go Wire v3 客户端 / CoW 快照
web/src/workbenches/        按引擎懒加载的统一控制台工作台 (React 19 + TypeScript + Vite)
test/smoke/                 零外部依赖端到端冒烟测试套件 (控制面 + 自动 TLS + 12 款中间件)
docs/                       能力矩阵、基准报告、PostgreSQL 指南与冒烟测试规范
```

---

## 文档导航

| 文档 | 内容摘要 |
| :--- | :--- |
| [**能力与兼容边界清单（`docs/compatibility.md`）**](./docs/compatibility.md) | 12 款中间件与官方组件的逐项横向对比、协议版本、配置项、工作台与不支持项报错行为 |
| [**性能与资源占用基准（`docs/benchmarks.md`）**](./docs/benchmarks.md) | 15.8 MiB 单文件冷/热启动与 OS RSS 实测、12 款引擎微基准与线协议压测、容量规划建议 |
| [**PostgreSQL 运行时与快照指南（`docs/postgres.md`）**](./docs/postgres.md) | PG 16/17/18 四级运行时解析与离线导入、CoW 秒级快照回滚、多命名空间自动递增端口 |
| [**冒烟测试规范（`docs/smoke-testing.md`）**](./docs/smoke-testing.md) | 四层验证与门禁命令、各中间件端到端覆盖矩阵与新增引擎准入清单 |

---

## 验证与压测

```bash
make harness          # 完整工程门禁：文件行数 / 架构边界 / go vet / 跨平台编译 / 前端类型检查
make test-unit        # 纯离线 Go 单元测试（-race）
make smoke-embedded   # 11 款纯 Go 内置引擎端到端冒烟测试（离线、< 10s）
make smoke-native     # 托管原生 PostgreSQL 端到端冒烟测试（强制 MIDBOX_REQUIRE_NATIVE_PG=1）
make smoke-svc SVC=Kafka  # 运行单个中间件冒烟测试
make bench            # 运行全部 12 款中间件 Go 基准压测
```
