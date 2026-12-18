# MidBox 仓库工程规范（AGENTS.md）

本文件面向人类开发者与 AI Agent，定义 MidBox 的目录边界、代码规模硬约束与工程验证门禁。

## 1. 目录结构

| 目录 | 职责 |
| :--- | :--- |
| `cmd/midbox/` | CLI 入口、守护进程、子命令与实例管理 |
| `internal/config/` | Workspace 与中间件配置定义与读写 |
| `internal/core/` | `Registry`、`Supervisor`、自监控遥测、自动 TLS / Dev Root CA 与公共运行时 |
| `internal/runtime/` | 托管原生二进制运行时解析、下载缓存、离线导入与系统 PATH 探测 |
| `internal/snapshot/` | 跨平台 CoW 目录快照与原子回滚引擎（APFS / Linux reflink / 兜底拷贝） |
| `internal/console/` | 控制面 REST API 与 `embed.FS` 控制台静态托管（`internal/console/dist/` 为前端构建产物） |
| `internal/services/<svc>/` | 各内置真协议中间件引擎（`redis`、`postgres`、`kafka`、`es`、`mongo`、`s3`、`mqtt`、`smtp`、`rabbitmq`、`nats`、`otlp`） |
| `web/src/` | React 19 + TypeScript + Vite + Tailwind 控制台前端（`app/`、`api/`、`components/`、`i18n/`、`workbenches/`） |
| `test/smoke/` | 真实 wire protocol 端到端冒烟测试 |
| `scripts/` | 零外部依赖的 Go 工程脚本（`dev-reload.go`、`check-filesize.go`） |
| `docs/` | 兼容矩阵（`docs/compatibility.md`）与架构设计文档 |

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

## 5. 常用验证与门禁命令

```bash
# 首次克隆后启用仓库 pre-commit hook（仅检查 staged 文件，极速）
make install-hooks

# 业务源码文件行数门禁（<= 800 行，>= 650 行提醒）
make check-size

# 完整工程门禁：check-size + go vet ./... + 前端 tsc --noEmit
make harness

# 前端 TypeScript 类型检查
make typecheck-ui

# 全量 Go 单元测试（含 -race）
make test

# 真协议冒烟测试（可按服务筛选）
make smoke
make smoke-svc SVC=Redis
```
