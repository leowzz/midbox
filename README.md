# <img src="./docs/assets/logo.svg" alt="MidBox" width="32" height="32" valign="middle" /> MidBox

**一个单文件 Go 二进制，内置全套真协议中间件与统一控制台——告别本地和 CI 的 Docker 中间件全家桶。**

> A single-binary, polyglot embedded middleware stack with a unified web console — real wire protocols, zero Docker, copy-a-folder backups.

## 使命与定位

**使命**：把“写代码之前先运维一排基础设施”的成本压缩到零，同时在单进程里提供真正可用的并发与查询性能。

- **适用场景**：
  - **本机与内网开发/联调（唯一目标定位）**：一条命令替代整套 `docker-compose.yml`，多项目（Workspace）独立端口与数据目录隔离；**零鉴权 + 同端口自动识别 SSL/TLS**，替代现有开发环境组件时只需把 IP/端口指向 MidBox，客户端原有密码、密钥、Token、签名与 SSL/TLS 配置均可直接复用；
  - **CI / 集成测试**：免 service container，百毫秒冷启动，官方 SDK 零改造直连。
- **刻意不做（边界）**：
  - **仅面向本机与内网 dev/测试环境，完全不做鉴权与安全隔离**（严禁直接暴露公网或用于生产）：所有中间件及控制面不校验任何用户名、密码、Token、签名、客户端证书或 ACL，客户端传入任意认证握手与凭据均直接忽略并放行；
  - 不做分布式集群、主从复制与高可用（生产环境请换回真实组件，协议兼容无痛切换）；
  - 不堆砌冷门边缘特性，聚焦日常 80% 高频能力，未支持命令明确返回标准错误码；
  - 不做外部集群运维平台，控制台只专注管理本进程内嵌的中间件。

## 核心原则

1. **真协议，零侵入，零鉴权 + 自动 TLS 直替**：监听真实端口、对齐官方协议与错误码；全中间件故意不做鉴权并宽松放行任意认证/密钥，同时支持同端口自动识别明文与 SSL/TLS（自动生成本地 Dev Root CA 并按 SNI 动态签发叶子证书，亦可配置自定义 `tls_cert`/`tls_key`），替代开发环境组件只需改 `host:port`。
2. **单文件，零依赖**：纯 Go 零 CGO 编译，前端控制台通过 `embed.FS` 内嵌，无 Docker / JVM / Python 依赖。
3. **对路引擎，不硬凑（Polyglot Embedded）**：不把所有模型强塞进 SQLite，按访问特征匹配最轻最快的嵌入式引擎（内存 + AOF、Pebble LSM、SQLite WAL、Bleve 倒排、分段顺序日志、本地文件实体）。
4. **统一控制面**：一套插件化 `core.Registry` + `core.Supervisor` 管理全部中间件的启停、热改配置、端口校验与数据浏览。

## 当前内置与规划

| 中间件 | 默认端口 | 协议 | 存储与持久化 | 控制台工作台 |
| :--- | :--- | :--- | :--- | :--- |
| **Redis**（`redis`） | `:6379` | RESP2 / Inline / Pipeline | 内存 + SkipList ZSet + `appendonly.aof`（原子重写） | Keys / Runtime / CLI |
| **Kafka**（`kafka`） | `:9092` | Kafka Wire（26 个 API Key，含宽松 SASL） | 分段顺序日志 + 4 KB 稀疏索引 + `offsets.json` | Topics & Stream / Consumer Groups |
| **Elasticsearch**（`es`） | `:9200` | ES 8.14 兼容 HTTP JSON | 内存倒排索引 + BM25 + 中英文分词 + WAL/Snapshot | Dev Console / Indices |
| **MongoDB**（`mongo`） | `:27017` | `OP_MSG` / `OP_QUERY` + BSON | 内存文档 + 二级哈希索引 + 二进制 BSON WAL/Snapshot | Collections / Query & Pipeline |
| **S3 Storage**（`s3`） | `:9000` | S3 HTTP XML + SigV4 / 预签名 | 本地流式文件实体 + 每桶元数据日志 | Objects / Buckets |
| **MQTT Broker**（`mqtt`） | `:1883` | MQTT v3.1.1 & v5.0（TCP + WS `/mqtt`） | Topic Trie 路由 + `retained.json` & `sessions.json` 持久化 | Live Stream / Retained / Clients |
| **SMTP Mail Catcher**（`smtp`） | `:1025` | SMTP / ESMTP（宽松 `AUTH`） | 原子 `.eml` 文件 + `index.jsonl` 索引与淘汰 | Inbox（HTML/文本/附件/OTP）/ Send Test |
| **Webhook Catcher**（`webhook`） | `:9789` | HTTP / HTTPS（同端口自动 TLS） | `bodies/*.bin` + `index.jsonl` + `rules.json` | Requests / Rules（故障注入与转发）/ Replay |
| **RabbitMQ (AMQP)**（`rabbitmq`） | `:5672` | AMQP 0-9-1（Exchange/Queue/QoS/DLX/Confirms） | `topology.json` + 分段 WAL (`messages.wal`/`messages.snap`) | Queues / Exchanges / Publish & Activity |
| **NATS Core**（`nats`） | `:4222` | Core NATS Wire（`*`/`>`、Queue Group、`HPUB`/`HMSG`） | Subject Trie 路由 + 历史环形日志 `history.jsonl` | Live Stream / Subscriptions / Clients |
| **OTLP Telemetry**（`otlp`） | `:4318` | OTLP/HTTP（JSON & Protobuf + gzip） | 环形存储 + `traces`/`metrics`/`logs.jsonl` WAL + 自监控 | Traces Waterfall / Metrics / Logs |
| **PostgreSQL**（`postgres`） | `:5432` | PG Wire v3（明文 + SSL/TLS 同端口） | 托管原生 PG 16/17/18 + CoW 快照与秒级回滚 | Browser / Query / Snapshots / Quick Start |

- **详细能力与边界**：各引擎支持的命令/API/查询聚合操作符、配置参数以及明确不支持的特性，详见 [**中间件功能与兼容边界清单（`docs/compatibility.md`）**](./docs/compatibility.md)；托管原生 PostgreSQL 运行时管理与 CoW 快照工作流详见 [**PostgreSQL 指南（`docs/postgres.md`）**](./docs/postgres.md)。
- **规划扩展**：MySQL（托管原生二进制 + CoW 快照）、Vector DB / Qdrant（Embedded HNSW + Snapshot）。

## 快速开始

```bash
# 编译单文件（零 CGO）
make build

# 启动统一控制面（默认控制台 http://127.0.0.1:20480，默认自动拉起已启用中间件）
./dist/midbox serve

# 指定启动多个中间件
./dist/midbox serve --enable redis,postgres,s3,kafka,es,mongo,mqtt,smtp,webhook,rabbitmq,nats,otlp

# 仅启动控制面，按需在控制台手动开启中间件
./dist/midbox serve --no-autostart

# 查看已编译注册的中间件清单
./dist/midbox list
```

任何官方 SDK / CLI（`redis-cli`、`psql` / `pgx` / `psycopg`、`aws s3` / `minio-go`、`kcat` / `franz-go`、`mosquitto` / `paho`、`curl` / ES SDK、`mongosh` / Mongo Driver、`swaks` / `net/smtp`、`amqp091-go` / `pika`、`nats` CLI / `nats.go`、OpenTelemetry OTLP/HTTP SDK）直接连对应端口即可使用。

## CLI 命令与 Agent 自动化集成

`midbox` 提供面向脚本、CI 与 AI Agent 的完整控制面 CLI：所有控制面命令支持 `--json`（成功输出干净 JSON 到 stdout，失败输出 `{"error":"..."}` 到 stderr 并返回明确退出码：`0` 成功、`1` 运行时/健康检查失败、`2` 参数错误）、`--addr`（环境变量 `MIDBOX_ADDR`）、`--instance` / `-i` / `--pid`（跨实例管理，环境变量 `MIDBOX_INSTANCE`）和 `--ns` / `--project`（环境变量 `MIDBOX_NS`）。

```bash
# 1. 后台拉起（幂等：若已健康运行则直接复用并确保 --ns / --enable 就绪）并等待中间件就绪
./dist/midbox up --enable redis,smtp,otlp --json
./dist/midbox health --wait 10s --services redis,smtp,otlp

# 2. 全局进程发现与跨实例管理（在任意目录查看并操作本机所有 MidBox 实例，常用操作免 -i）
./dist/midbox ps -a                                # 列出本机全部运行中的实例（含 PID、端口、服务数与工作目录）
./dist/midbox ps -a --json                         # 机器可读全局实例列表
./dist/midbox ps 28390                             # 直接传 PID/目录名/路径/地址查看指定实例（免 -i）
./dist/midbox env 28390 --format export            # 直接导出指定实例的连接串环境变量
./dist/midbox health 28390 --services redis        # 直接检查指定实例与中间件健康状态
./dist/midbox 28390 start redis                    # 任意控制面命令前直接加 PID 远程执行（如 28390 mail otp）
./dist/midbox redis -i my-api SET session:k "ok"   # 多参数命令也支持 -i 按目录名/名称跨实例操作
./dist/midbox down 28390                           # 直接停止单个或多个指定实例（如 midbox down 28390 29104）
./dist/midbox down --all                           # 一键优雅停止本机全部 MidBox 实例

# 3. 一键注入全部运行中中间件的连接串环境变量
eval "$(./dist/midbox env --format export)"

# 4. 生命周期、配置、命名空间与内置示例数据
./dist/midbox status --json                       # 或 ./dist/midbox ps
./dist/midbox start s3 kafka && ./dist/midbox restart all
./dist/midbox config get redis --json
./dist/midbox config set redis --port 6380 --set databases=8
./dist/midbox ns create ci-e2e --enable redis,smtp --activate
./dist/midbox seed all --json

# 5. 通用 Inspector、PostgreSQL 快照/运行时与高频 Agent 快捷命令
./dist/midbox inspect kafka topics --ns default
./dist/midbox redis SET session:agent "ready"
./dist/midbox pg "SELECT id, email FROM users LIMIT 5"
./dist/midbox snapshot create postgres before-mig --desc "Seeded baseline"
./dist/midbox snapshot apply postgres before-mig  # 亚秒级 CoW 回滚（自动备份 _last）
./dist/midbox runtime status postgres --version 18
./dist/midbox mail otp                            # 直接提取最近邮件里的登录验证码
./dist/midbox webhook wait --path /hooks/orders   # 阻塞等待匹配的 HTTP/HTTPS Webhook 回调
./dist/midbox otlp traces --status error --json   # 排查报错链路与日志

# 6. Agent 单次自发现（离线返回全部命令、服务默认端口、配置项与 Inspector 动作）
./dist/midbox describe --json
./dist/midbox describe smtp --json

# 7. 优雅停机（幂等）
./dist/midbox down --json
```

## 架构目录

```text
cmd/midbox/                 CLI 入口与插件注册
internal/config/            多项目配置模型与原子持久化 (midbox.json)
internal/core/              控制面接口 (Service / Inspector / Registry / Supervisor / TelemetryHub)
internal/console/           控制面 REST API + embed.FS 统一 Web 控制台
internal/runtime/           托管原生运行时管理 (PG 16/17/18 本地探测、离线导入与自动缓存)
internal/snapshot/          跨平台 CoW 目录快照与原子回滚引擎 (APFS / Linux reflink / 兜底拷贝)
internal/services/redis/    嵌入式 Redis (RESP2 / SkipList ZSet / Store / AOF / Lua 5.1)
internal/services/postgres/ 托管原生 PostgreSQL (PG 16/17/18 / 纯 Go Wire v3 客户端 / CoW 快照)
internal/services/s3/       嵌入式 S3 对象存储 (HTTP XML / SigV4 / Local FS Blobs / Versioning)
internal/services/kafka/    嵌入式 Kafka (Kafka Wire / Segmented Log / Consumer Groups)
internal/services/mqtt/     嵌入式 MQTT Broker (MQTT v3.1.1 & v5 / Topic Trie / Sessions / WS)
internal/services/es/       嵌入式 Elasticsearch (ES HTTP JSON / Inverted Index / BM25)
internal/services/mongo/    嵌入式 MongoDB (OP_MSG / OP_COMPRESSED / BSON / Secondary & TTL Index)
internal/services/smtp/     嵌入式 SMTP 邮件捕获 (SMTP/ESMTP / MIME / OTP 提取 / .eml 存储)
internal/services/webhook/  嵌入式 HTTP/HTTPS Webhook 捕获器 (路径规则 / 延迟与顺序故障注入 / Challenge 回显 / 签名诊断 / Replay / Wait)
internal/services/rabbitmq/ 嵌入式 RabbitMQ (AMQP 0-9-1 / Exchange & Queue / QoS / DLX / WAL)
internal/services/nats/     嵌入式 Core NATS (Subject Trie / Queue Group / Headers / Request-Reply)
internal/services/otlp/     嵌入式 OTLP/HTTP 遥测接收器 (JSON & Protobuf / MidBox 自监控)
web/src/workbenches/        按引擎懒加载的统一 Web 控制台工作台 (React 19 + Vite)
test/smoke/                 纯标准库端到端冒烟测试套件 (控制面 + 12 款中间件)
docs/                       功能与兼容边界清单、冒烟测试规范、性能与资源占用基准
```

## 文档

- [**PostgreSQL 托管运行时与快照指南（`docs/postgres.md`）**](./docs/postgres.md)：PG 16/17/18 四级运行时解析与离线导入、CoW 秒级快照与回滚、多命名空间自动递增端口、SQL 工作台与 CLI 速查。
- [**功能与兼容边界清单（`docs/compatibility.md`）**](./docs/compatibility.md)：12 款内置中间件的完整协议版本、已实现命令/API/操作符、配置项与明确不支持的边界。
- [**性能与资源占用基准（`docs/benchmarks.md`）**](./docs/benchmarks.md)：15.6 MiB 单文件二进制冷/热启动速度、OS RSS / 堆内存 / FD 实测、12 款引擎微基准与真实协议压测数据（含托管原生 PG 热启动约 75 ms、APFS CoW 快照/回滚约 250 ms、Webhook 规则匹配约 28 ns/op 零分配）。
- [**冒烟测试规范（`docs/smoke-testing.md`）**](./docs/smoke-testing.md)：全量与单中间件端到端冒烟测试运行方式、覆盖矩阵及新增中间件准入清单。

## 测试与压测

```bash
# 运行全部单元测试与冒烟测试
make test

# 仅运行端到端冒烟测试（真实协议端口 + Inspector + 重启持久化）
make smoke

# 运行指定中间件冒烟测试（如 Kafka）
make smoke-svc SVC=Kafka
# 或直接指定测试函数
go test -race -v ./test/smoke -run TestSmokeKafka

# 运行基准压测
make bench
```
