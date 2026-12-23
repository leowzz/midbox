# PostgreSQL 托管原生运行时与 CoW 快照指南

MidBox 内置的 `postgres` 服务直接托管 **官方原生 PostgreSQL 16 / 17 / 18** 进程，同时保持 `midbox` 主二进制为约 19.4 MiB 纯 Go 零 CGO 单文件，并提供基于文件系统 Copy-on-Write（CoW）的**整库秒级快照与回滚**能力。

> **定位说明**：与 MidBox 其他中间件一致，`postgres` 仅面向**本机开发、内网联调与 CI 集成测试**，默认开启 `trust` 零鉴权与崩溃安全落盘（`durability=safe`，CI 可按需切换 `fast`），严禁暴露至公网或用于生产环境。

---

## 1. 核心特性总览

| 能力 | 实现方式 |
| :--- | :--- |
| **真内核兼容** | 直接托管原生 `postgres` 进程（支持 PG 16 / 17 / 18），100% 兼容标准 SQL、JSONB、数组、UUID、CTE、窗口函数、外键、ACID 事务、行级锁及 Prisma / GORM / SQLAlchemy / Drizzle / Hibernate 等全部 ORM |
| **零 CGO 主二进制解耦** | 运行时二进制独立缓存于本机 `~/.midbox/runtimes/`（支持 `MIDBOX_RUNTIME_DIR` 覆盖），首次启用按需拉取或直接复用本机已安装的 `postgres` |
| **零鉴权 + 同端口 SSL/TLS** | `pg_hba.conf` 默认 `trust` 放行任意凭据；自动从 MidBox Dev Root CA 导出证书与 `0600` 私钥启用 `ssl = on`，同端口同时支持明文与 TLS 连接 |
| **CoW 整库快照与秒级回滚** | 首次初始化自动保留 `clean` 基线；macOS APFS 与 Linux Btrfs/XFS 走零拷贝克隆，亚秒至 1 秒级切换任意数据库状态，回滚前自动留存 `_last` 保护快照 |
| **多命名空间与自动递增端口** | 新建命名空间或启动时遇到端口冲突（含宿主机外部进程占用的端口），自动递增分配下一个可用端口并持久化 |
| **统一控制台与 CLI** | 内置 `SqlWorkbench`（数据浏览、SQL 查询、快照回滚、快速上手），配套 `midbox pg`、`midbox snapshot`、`midbox runtime` 与 `midbox env` |

---

## 2. 快速上手

### 2.1 启动与环境变量注入

```bash
# 1. 启动控制面与 PostgreSQL（首次启动会自动解析或下载 PG 18 运行时）
midbox up --enable postgres

# 2. 查看运行时解析来源与版本
midbox runtime status postgres --json

# 3. 一键导出连接串环境变量（含 POSTGRES_* 与 DATABASE_URL）
eval "$(midbox env --format export)"

# 4. 填充示例表（users 与 orders）并直接查询
midbox seed postgres
midbox pg "SELECT id, email, full_name, plan FROM users ORDER BY id;"
```

`midbox env` 针对运行中的 `postgres` 自动导出以下 8 个变量：

| 环境变量 | 示例值 |
| :--- | :--- |
| `POSTGRES_HOST` | `127.0.0.1` |
| `POSTGRES_PORT` | `5432` |
| `POSTGRES_USER` | `postgres` |
| `POSTGRES_PASSWORD` | `""`（空，任意密码均可连接） |
| `POSTGRES_DB` | `midbox` |
| `POSTGRES_URL` | `postgresql://postgres@127.0.0.1:5432/midbox` |
| `POSTGRES_ASYNC_URL` | `postgresql+asyncpg://postgres@127.0.0.1:5432/midbox` |
| `DATABASE_URL` | `postgresql://postgres@127.0.0.1:5432/midbox` |

### 2.2 官方客户端与驱动直连

```bash
# psql（明文或 SSL 均可）
psql "postgres://postgres@127.0.0.1:5432/midbox?sslmode=disable"
psql "postgres://postgres@127.0.0.1:5432/midbox?sslmode=require"
```

```go
// Go (pgx)
conn, err := pgx.Connect(ctx, os.Getenv("DATABASE_URL"))
```

```ts
// Node.js (pg)
import { Client } from "pg";
const client = new Client({ connectionString: process.env.DATABASE_URL });
await client.connect();
```

```python
# Python (psycopg)
import os, psycopg
with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
    print(conn.execute("SELECT version()").fetchone())
```

---

## 3. 托管原生运行时管理（`midbox runtime`）

### 3.1 四级解析优先级

启动 `postgres` 时，`internal/runtime.Manager` 按以下顺序解析 `postgres` 与 `initdb` 可执行文件目录：

1. **`explicit`**：配置项 `binary_dir` 显式指定的目录（校验目录内存在可执行的 `postgres` 和 `initdb`）。
2. **`cache`**：本地全局缓存 `<cache_dir>/postgres/<major>/<os>-<arch>/bin`（`cache_dir` 默认为 `$MIDBOX_RUNTIME_DIR` 或 `~/.midbox/runtimes`）。
3. **`system`**：自动探测系统 `PATH` 中同目录下的 `postgres` 与 `initdb`，并通过 `postgres --version` 核对主版本号与目标 `version` 一致。
4. **`downloaded`**：当 `auto_download=true`（默认）时，自动从 GitHub Releases（`theseus-rs/postgresql-binaries`，亦支持 `download_url` 镜像覆盖）拉取对应平台的官方精简二进制包并原子解压到缓存目录（带同目标并发下载互斥锁与路径穿越防护）。

### 3.2 内置版本与平台支持

| 目标主版本 | 默认下载版本（`theseus-rs/postgresql-binaries`） | 支持平台 |
| :--- | :--- | :--- |
| `18`（默认） | `18.7.0` | `darwin/arm64`、`darwin/amd64`、`linux/amd64`、`linux/arm64`、`windows/amd64`、`windows/arm64` |
| `17` | `17.12.0` | 同上 |
| `16` | `16.16.0` | 同上 |

### 3.3 常用运行时命令与离线导入

`midbox runtime` 为纯本地命令，**无需先启动 MidBox 守护进程**：

```bash
# 查看已缓存与系统可用运行时
midbox runtime list postgres --json
midbox runtime status postgres --version 18 --json

# 预先下载指定版本到本地缓存（适合 CI 镜像预热或离线环境准备）
midbox runtime install postgres --version 18
midbox runtime install postgres --version 16

# 离线环境：从本地归档（.jar / .zip / .txz / .tar.xz / .tgz / .tar.gz）或本地目录导入
midbox runtime import postgres --version 18 --from /path/to/embedded-postgres-binaries.jar

# 清理本地缓存的某个版本
midbox runtime remove postgres --version 16

# 自定义缓存目录（也可通过环境变量 MIDBOX_RUNTIME_DIR 指定）
midbox runtime status postgres --cache-dir /opt/midbox-runtimes
```

如果内网完全离线且已安装系统 PostgreSQL，也可以直接指定目录并关闭自动下载：

```bash
midbox config set postgres --set binary_dir=/opt/homebrew/opt/postgresql@18/bin --set auto_download=false
```

---

## 4. CoW 目录快照与秒级回滚（`midbox snapshot`）

### 4.1 目录布局与工作原理

每个命名空间的 PostgreSQL 数据目录结构如下：

```text
<data_dir>/<namespace>/postgres/
└── v18/                        # 按主版本统一隔离（v18 / v17 / v16）
    ├── active/                 # 当前正在运行的 PGDATA（0700 权限）
    ├── tls/                    # 从 MidBox Dev Root CA 导出的 server.crt / server.key (0600)
    └── snapshots/
        ├── meta.json           # 原子持久化的快照索引（名称、时间、体积、clone_mode、当前激活标记）
        ├── clean/              # 首次 initdb + 默认库就绪后自动拍摄的系统基线快照
        ├── _last/              # 每次执行回滚前自动保存的保护快照
        └── <your-snapshot>/    # 用户/脚本创建的命名快照（含切换版本前的 pre-v* 自动快照）
```

**跨平台克隆策略**：
- **macOS（APFS）**：使用 `cp -cRp` 触发 APFS Copy-on-Write（`clone_mode: "cow"`），几乎零额外磁盘空间占用，毫秒级完成克隆。
- **Linux（Btrfs / XFS）**：优先使用 `cp -a --reflink=always`（`clone_mode: "cow"`），不支持 reflink 的文件系统（如 ext4）自动无缝回退为纯 Go 递归拷贝（`clone_mode: "copy"`）。
- **Windows / 跨文件系统**：使用纯 Go 递归拷贝并保留文件权限与符号链接。

**一致性与防丢保障**：
- **创建快照（`create`）**：通过 `QuiesceHooks` 优雅发送 `SIGINT` 快速停库并清理 `postmaster.pid` -> 克隆 `active/` 到临时目录并原子重命名至 `snapshots/<name>` -> 立即重启 PG 恢复服务；期间并发的 `Inspect` 查询会自动等待恢复而非误报连接拒绝。
- **应用回滚（`apply`）**：优雅停库 -> 将当前 `active/` 备份为 `_last` -> 将目标快照克隆替换至 `active/` -> 重写当前配置并重启 PG。**若目录切换或重启失败，自动用备份目录恢复原 `active/`，确保数据不丢失。**

### 4.2 快照命名与常用工作流

快照名规则：`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`（另支持读取/回滚系统保护快照 `_last`）。

```bash
# 查看当前所有快照及激活状态
midbox snapshot list postgres --json

# 跑完 migration + seed 后拍下命名快照
midbox snapshot create postgres seeded-v1 --desc "after v1 schema + demo data"

# 同名覆盖更新快照
midbox snapshot create postgres seeded-v1 --overwrite --desc "updated seed"

# 执行高危操作或破坏性测试……
midbox pg "DROP TABLE orders;"

# 亚秒至 1 秒级完整回滚到 seeded-v1（自动备份现场至 _last）
midbox snapshot apply postgres seeded-v1

# 一键还原到最初干净空库
midbox snapshot apply postgres clean

# 删除不再需要的快照
midbox snapshot delete postgres seeded-v1
```

---

## 5. 多命名空间隔离与自动递增端口

- **数据完全隔离**：每个命名空间拥有独立的 `<data_dir>/<ns>/postgres/` 目录与独立快照集合。
- **新建命名空间自动递增端口**：执行 `midbox ns create staging` 时，系统会自动跳过其他命名空间已配置/运行中的端口以及宿主机外部进程占用的 TCP 端口，为 `staging/postgres` 分配递增端口（如 `5433`、`5434`）。
- **启动时端口不可用自动递增**：当 `postgres` 启动遇到目标端口已被另一命名空间或宿主机外部进程（如本机 Homebrew Postgres）占用时，控制面会自动向上扫描下一个可用端口、拉起实例并将新端口持久化到该命名空间配置中。
- **老命名空间自动修正**：若历史命名空间在升级前遗留了未启用且与 `default` 冲突的默认端口，控制面启动时会自动重新递增分配无冲突端口。

---

## 6. 配置项与 Inspector 动作参考

### 6.1 服务配置项（`Options`）

可通过控制台「配置」弹窗或 `midbox config set postgres --set <key>=<value>` 调整：

| 参数 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `version` | select (`18` / `17` / `16`) | `18` | 目标 PostgreSQL 主版本 |
| `database` | string | `midbox` | 启动后自动确保存在的默认数据库名 |
| `username` | string | `postgres` | 超级用户角色名（`trust` 零鉴权） |
| `binary_dir` | string | `""` | 显式指定本地 `postgres`/`initdb` 所在 `bin` 目录 |
| `download_url` | string | `""` | 自定义归档下载地址或镜像前缀 URL |
| `auto_download` | bool | `true` | 本地与缓存缺失时是否自动下载运行时包 |
| `shared_buffers` | string | `32MB` | 开发态共享缓冲区大小 |
| `max_connections` | int (`5-1000`) | `50` | 最大并发连接数 |
| `durability` | select (`safe` / `fast`) | `safe` | `safe` 开启 `fsync`/`synchronous_commit`/`full_page_writes` 防崩溃损库；`fast` 关闭刷盘以加速临时 CI |

> **跨大版本切换说明**：每个主版本的数据与快照统一独立存放在 `<data_dir>/<ns>/postgres/v<major>/`（如 `v18/`、`v17/`、`v16/`），切版本前还会自动为原版本拍摄 `pre-v<target>-<timestamp>` 保护快照，切换或切回原版本时数据和快照互不覆盖。

### 6.2 Inspector 动作清单（`midbox inspect postgres <action>`）

| 动作 | 参数 | 说明 |
| :--- | :--- | :--- |
| `overview` | 无 | 返回版本、运行时来源、`bin_dir`、连接串、`psql` 命令、TLS 状态、库/表/快照计数与存储体积 |
| `databases` | 无 | 列出全部非模板数据库及其大小与表数量 |
| `database.create` / `database.drop` | `name` | 创建或删除数据库（禁止删除当前默认库与系统库） |
| `tables` | `database?`, `schema?` | 列出指定库/Schema 下的表、估算行数与大小 |
| `table.schema` | `database?`, `schema?`, `table` | 查询列定义、主键、索引定义与外键约束 |
| `table.rows` | `database?`, `schema?`, `table`, `limit?`, `offset?`, `order_by?`, `order_dir?`, `filter?` | 分页浏览表数据，支持关键词模糊过滤或安全 `WHERE` 谓词 |
| `query` | `database?`, `sql`, `limit?` | 通过内置纯 Go PG Wire v3 客户端执行任意 SQL，返回列类型、行数据、命令标签与耗时 |
| `snapshots.list` | 无 | 列出全部快照与当前激活快照名 |
| `snapshots.create` | `name`, `description?`, `overwrite?` | 拍摄当前数据库目录快照 |
| `snapshots.apply` | `name` | 回滚/切换到指定快照（自动备份 `_last`） |
| `snapshots.delete` | `name` | 删除指定快照 |
| `runtime.status` | 无 | 查看当前解析到的运行时、已缓存版本列表与缓存目录 |
| `seed` | `database?` | 在目标库创建 `users` 与 `orders` 示例表并写入示例数据 |

---

## 7. Web 控制台工作台（`SqlWorkbench`）

控制台中点击 `PostgreSQL` 进入统一 SQL 工作台，包含 4 个 Tab：

- **数据浏览（Browser）**：切换/新建/删除数据库、过滤 Schema 与表、分页排序与 `WHERE` 筛选数据网格、点击任意行展开 JSON/长文本详情抽屉、切换查看列/索引/外键结构。
- **SQL 查询（Query）**：支持 `⌘↵` / `Ctrl+Enter` 快捷执行、内置示例查询预设、执行历史侧栏、Table/JSON 结果切换与 CSV/JSON 一键复制。
- **快照与回滚（Snapshots）**：展示当前激活快照、CoW/拷贝模式徽章、一键创建命名快照、一键回滚应用（显示耗时与 `_last` 备份提示）以及一键重置到 `clean` 基线。
- **快速上手（Quick Start）**：服务未启动时亦可打开；展示实时指标、一键填充示例、多语言连接代码片段（`psql` / Go / Node.js / Python / MidBox CLI，带语法高亮）与完整运行时属性表。

---

## 8. 常见问题与排查

1. **提示 `PostgreSQL is already running for this data directory (pid ..., parent pid ...)`**
   - 说明本机存在另一个活跃的 MidBox 实例正在共用同一份 `midbox.json` 与 `data/` 目录。可运行 `midbox ps -a` 查看本机所有运行中的 MidBox 实例，并用 `midbox down <pid>` 停掉多余实例。
   - 若旧 MidBox 是异常崩溃或被强杀留下的孤儿 `postgres`（`PPID == 1`），或是系统重启后 `postmaster.pid` 中的 PID 被无关进程复用，MidBox 启动时会自动检测、优雅停止孤儿进程并清理锁文件自愈，无需手工处理。
2. **首次启动下载运行时较慢或处于离线环境**
   - 可先通过 `midbox runtime install postgres --version 18` 在有网环境预热缓存，或用 `midbox runtime import` 导入离线归档，也可将 `binary_dir` 指向本机已安装的 PostgreSQL `bin` 目录。
3. **本机本地二进制未编译 OpenSSL 时 TLS 行为**
   - MidBox 启动时若检测到该 `postgres` 二进制不支持 `ssl = on`，会自动降级为 `ssl = off` 重启明文监听并在控制台 `overview` 中准确标记 `tls_enabled: false`。
