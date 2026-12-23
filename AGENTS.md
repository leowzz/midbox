# MidBox 仓库工程规范（AGENTS.md）

本文件面向人类开发者与 AI Agent，定义 MidBox 的目录边界、双引擎架构红线、代码规模硬约束、工作台交互规范与工程验证门禁。

## 1. 目录结构

| 目录 | 职责 |
| :--- | :--- |
| `cmd/midbox/` | CLI 入口、守护进程、子命令与实例管理 |
| `internal/config/` | Workspace 与中间件配置定义与读写 |
| `internal/core/` | `Registry`、`Supervisor`、自监控遥测、自动 TLS / Dev Root CA 与公共运行时 |
| `internal/runtime/` | 托管原生二进制运行时解析、下载缓存、离线导入、压缩与系统 PATH 探测 |
| `internal/snapshot/` | 跨平台 CoW 目录快照与原子回滚引擎（APFS / Linux reflink / 兜底拷贝） |
| `internal/console/` | 控制面 REST API 与 `embed.FS` 控制台静态托管（`internal/console/dist/` 为前端构建产物） |
| `internal/services/<svc>/` | 各内置真协议中间件引擎（`redis`、`postgres`、`mysql`、`kafka`、`es`、`mongo`、`s3`、`mqtt`、`smtp`、`webhook`、`llmproxy`、`rabbitmq`、`nats`、`nacos`、`otlp`、`livekit`） |
| `web/src/` | React 19 + TypeScript + Vite + Tailwind 控制台前端（`app/`、`api/`、`components/`、`i18n/`、`workbenches/`） |
| `test/smoke/` | 真实 wire protocol 端到端冒烟测试（区分内置引擎与托管原生引擎两层） |
| `scripts/` | 零外部依赖的 Go 工程脚本（`dev-reload.go`、`check-filesize.go`、`check-arch.go`、`check-services.go`、`release.go`） |
| `docs/` | 兼容矩阵（`docs/compatibility.md`）、冒烟规范（`docs/smoke-testing.md`）与专题设计文档 |

## 2. 硬性约束：单业务源码文件 <= 800 行

- **覆盖范围**：`cmd/`、`internal/`、`web/src/` 下所有 `.go`、`.ts`、`.tsx` 业务源码文件。
- **硬上限**：**800 行**（由 `scripts/check-filesize.go`、`.githooks/pre-commit` 与 GitHub Actions CI 强制门禁，超标直接失败）。
- **预警线**：**650 行**（`check-size` 输出 `WARN` 提醒，应提前拆分）。
- **豁免范围**：`*_test.go`、`*.test.ts`、`*.test.tsx`、`*.spec.ts`、`*.spec.tsx`、`*.d.ts`、`internal/console/dist/**`、`**/node_modules/**`，以及文件头含 `Code generated ... DO NOT EDIT` 的自动生成文件。
- **严禁绕过**：不得通过修改 `--max` 阈值、加虚假生成头或跳过 hook 来绕过门禁。

## 3. 按业务域拆分原则

1. **改前先看行数**：向已有文件新增或扩展功能前，先确认目标文件当前行数；接近 650 行时，先按业务子域拆分再开发。
2. **严禁机械按行截断**：禁止以行数切片方式制造 `store_part1.go`、`commands_2.go`、`helpers_misc.ts` 等无语义文件。
3. **Go 后端拆分指南**（同 package 内拆分，保持导出接口与行为稳定）：
   - 按协议/命令族拆：如 `commands_string.go`、`commands_hash.go`、`commands_zset.go`、`protocol_fetch.go`。
   - 按职责分层拆：如 `service.go`（生命周期/配置）、`store.go`（内存结构）、`wal.go` / `snapshot.go`（持久化）、`codec.go` / `packet.go`（编解码）、`http.go` / `inspect.go`（控制面查询）。
4. **前端 TS/TSX 拆分指南**：
   - 按功能面板、Tab、弹窗、Hook 与纯工具拆：`components/`（子面板/弹窗）、`hooks/`（状态与轮询）、`types.ts`、`utils.ts`。
   - 顶层 `*Workbench.tsx` / `*Page.tsx` 仅负责页面布局与子模块编排，不堆积大段表单、列表与数据转换逻辑。

## 4. 核心工程约定

- **单文件零 CGO**：后端编译目标为 `CGO_ENABLED=0`，新增第三方依赖保持极度克制。
- **开发态直替定位**：面向本机与内网开发/测试环境，故意零鉴权并宽松放行客户端认证握手，支持同端口自动识别明文与 SSL/TLS。
- **改动克制**：修改一个中间件或工作台时，不顺手重构无关模块；保持 Go 代码经 `gofmt` 格式化。

## 5. 双引擎范式与架构边界

MidBox 同时支持两类中间件实现范式：

| 范式 | 适用引擎 | 核心特征 |
| :--- | :--- | :--- |
| **内置纯 Go 引擎（Embedded）** | `redis`、`kafka`、`es`、`mongo`、`s3`、`mqtt`、`smtp`、`webhook`、`llmproxy`、`rabbitmq`、`nats`、`nacos`、`otlp` | 进程内纯 Go 实现，零外部二进制，毫秒级启停，100% 离线可测 |
| **托管原生运行时引擎（Managed Native）** | `postgres`、`mysql`、`livekit`（当前）及后续复杂原生内核 | 主二进制保持零 CGO；由 `internal/runtime` 按需解析/缓存官方二进制，通过子进程生命周期托管（及按需 `internal/snapshot` CoW 快照）实现开发态直替 |

**架构解耦硬约束（由 `make check-arch` 强制门禁）**：

- **禁止核心层与公共 UI 硬编码服务名**：`internal/core`、`internal/console`、`web/src/app/modals`、`web/src/components/workbench` 严禁出现按服务名分支的硬编码判断（如 `== "postgres"`、`=== "postgres"`）。
- **能力声明与可选接口驱动差异**：
  - 静态能力与配置副作用通过 `core.ServiceMeta` / `core.OptionSpec` 字段声明（如 `AutoIncrementPortOnConflict`、`AffectsDataDir` / `affects_data_dir`、`AutoSnapshotOnChange` / `auto_snapshot_on_change`）；
  - 扩展生命周期与控制台交互通过可选接口注入（如 `core.Inspector`、`core.OfflineInspector`、`core.ConfigChangePreparer`）。
- **基础设施包保持引擎无关**：`internal/runtime` 与 `internal/snapshot` 严禁 `import` 任何 `internal/services/*` 包，避免循环耦合或私有引擎语义泄漏。

## 6. 托管原生运行时（Managed Native）工程红线

新增或维护任何托管原生运行时引擎时，必须满足以下三组红线：

### 6.1 进程生命周期与安全隔离

- **进程组与快速停服**：子进程必须在独立进程组中拉起（Unix `Setpgid: true`）；停服先发送引擎原生快速停机信号（如 PostgreSQL `SIGINT` Fast Shutdown），优雅等待超时严格小于 `Supervisor` / `dev-reload` 的 `7s` 强杀预算，超时后 `SIGKILL` 兜底。
- **三态 PID 锁文件自检**：启动前必须检查数据目录锁文件（如 `postmaster.pid`）：
  1. PID 已退出或已被无关进程复用 -> 直接清理残留锁文件；
  2. 同一数据目录的孤儿进程（`PPID == 1`）-> 优雅停机并清理锁文件自愈；
  3. 同一数据目录的活跃兄弟进程（`PPID > 1`）-> 拒绝启动并返回清晰冲突提示（引导检查多实例）。
- **环境与权限隔离**：启动子进程前清理宿主机可能污染行为的环境变量（如 `PG*`、`LC_*`）并隔离运行时自带动态库路径；配置文件与导出的 TLS 私钥采用原子写入，数据目录严格 `0700`、私钥严格 `0600`。
- **跨平台对等实现**：Unix 与 Windows 均需提供完整的 build-tag 进程管理实现（存活检测、孤儿清理、快速停服），并通过 `make check-cross` 验证 `darwin/arm64`、`linux/amd64`、`windows/amd64` 零 CGO 编译。

### 6.2 分版本数据布局与 CoW 快照

- **按主版本隔离目录**：不兼容的主版本数据必须隔离在 `<data_dir>/<ns>/<svc>/v<major>/{active,snapshots,tls}`，切换版本互不覆盖。
- **变更前自动保护快照**：通过 `core.ConfigChangePreparer` 在不兼容配置切换（如切换主版本）前为原数据目录自动拍摄保护快照。
- **Quiesce 一致性闭环**：快照创建与回滚通过 `QuiesceHooks` 执行：优雅停服 -> 清理瞬态 PID/socket 文件 -> 临时目录原子克隆并重命名 -> 回滚前自动保存 `_last` 保护快照 -> 切换或重启失败时自动恢复原 `active/` -> unquiesce 恢复服务；静默窗口内并发 `Inspect` 请求须等待恢复而非直接报连接拒绝。
- **透明回退**：APFS / Linux reflink 不可用或跨分区时，快照引擎必须透明回退为纯 Go 递归拷贝（保留权限与符号链接）。

### 6.3 运行时供应链安全

- **四级解析优先级**：严格按 `explicit`（`binary_dir`）-> `cache`（`$MIDBOX_RUNTIME_DIR` 或 `~/.midbox/runtimes`）-> `system`（`PATH` 且核对主版本）-> `downloaded`（受 `auto_download` 开关控制）解析，完整支持离线导入与零联网运行。
- **解压与并发安全**：归档解压必须带路径穿越（path-traversal）校验、staging 临时目录原子 `rename` 与同目标并发下载互斥锁。
- **原子压缩保护**：`Compact` 去重/瘦身必须使用原子替换，且**严禁**修改 `bin/` 下的可执行文件。

## 7. 工作台 UI/UX 三层布局与交互规范

前端控制台与工作台详细规范见 [`DESIGN.md`](./DESIGN.md)，日常开发遵循以下核心约定：

- **三层拓扑**：统一使用 `WorkbenchShell`，分为 **L1 Service Header**（身份、只读 `headerMeta`、Tab 切换、配置按钮与带文字标签的 `[↻ Restart]` / `[■ Stop]` / `[▶ Start]`）、**L2 Data Context & Action Strip**（左侧数据作用域选择器，右侧统一「Seed Demo」与 1-2 个高频操作；停服或 QuickStart/文档 Tab 自动隐藏）、**L3 Main Canvas + Collapsible BottomDock（`⌘J`）**。
- **离线可管理 Tab**：托管原生引擎可在停服态开放 `quickstart`（含缓存运行时状态）与 `snapshots` 只读/删除管理，运行态操作按钮禁用并给出提示。
- **确认与容器分级**：新建/编辑表单与行详情统一使用 `SlideDrawer`；不可逆删除操作（如删除数据库、删除快照）统一使用 `Modal`（`variant="danger"`）。
- **实例代际状态重置**：项目切换、主版本切换或快照回滚必须触发 generation key 变更，跨 Tab 清空旧表数据、查询结果、错误与抽屉状态，并通过单调递增 `reqId` 过滤乱序异步返回。

## 8. 常用验证与门禁命令

```bash
# 首次克隆后启用仓库 pre-commit hook（仅检查 staged 文件，含行数与架构门禁）
make install-hooks

# 业务源码文件行数门禁（<= 800 行，>= 650 行提醒）
make check-size

# 架构边界门禁（禁止基础设施反向依赖与核心层/公共 UI 服务名硬编码；自动发现 internal/services/*）
make check-arch

# 中间件完备性与文档/基准/CI 同步门禁（自动扫描 internal/services/*，核对注册、CLI、UI、冒烟、基准、CI、文档计数与二进制体积一致性）
make check-services

# 跨平台零 CGO 编译校验（darwin/arm64, linux/amd64, windows/amd64）
make check-cross

# 前端 TypeScript 类型检查
make typecheck-ui

# 完整工程门禁：version-check + check-size + check-arch + check-services + go vet ./... + check-cross + typecheck-ui
make harness

# 版本一致性检查与语义化发布（自动同步 VERSION / web/package.json / cmd/midbox/main.go，提交并打 annotated tag）
make version-check
make release                  # 自动递增 patch（或将 prerelease 转正）
make release V=0.2.0          # 指定版本号 v0.2.0
make release V=0.2.0 RC=1     # 预发布 v0.2.0-rc.1
make release-binaries         # 本地编译 5 平台单文件二进制与 SHA256SUMS.txt 至 dist/

# 纯离线 Go 单元测试（不含 test/smoke，含 -race）
make test-unit

# 内置纯 Go 引擎端到端冒烟测试（纯离线、零外部二进制、< 10s）
make smoke-embedded

# 托管原生引擎端到端冒烟测试（覆盖 PostgreSQL、MySQL & LiveKit，不静默跳过）
make smoke-native

# 全量 Go 测试 / 全量冒烟 / 按单个服务筛选冒烟
make test
make smoke
make smoke-svc SVC=Redis
```
