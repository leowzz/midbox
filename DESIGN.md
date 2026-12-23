# MidBox 控制台设计系统（Porcelain Studio）

MidBox 在单个零 CGO 二进制内统一承载 15 款内置中间件引擎（13 款进程内纯 Go 引擎：Redis、Kafka、Elasticsearch、MongoDB、S3、MQTT、SMTP、Webhook、LLM Replay Proxy、RabbitMQ、NATS、Nacos、OTLP；以及 2 款托管原生运行时引擎：PostgreSQL、LiveKit，后续扩展 MySQL、Vector 等）。为保证引擎规模持续扩展时体验一致，所有工作台共享一套三层外壳拓扑、四类可组合原语与同一套视觉 Token 语言。

## 1. 视觉语言（Visual Language）

- **Quiet Slate Light & Carbon Slate Dark**：浅色模式采用纯净冷瓷灰底色（`#f8f9fb` 画布 / `#f2f4f7` 侧栏 / `#ffffff` 表面），深色模式采用冷碳灰底色（`#0b0d11` 画布 / `#101318` 侧栏 / `#151921` 表面），统一定义于 `web/src/index.css`。
- **静默常态与高对比度框架**：主操作与激活态统一使用 `--accent`（浅色深炭 `#111827`、深色冷白 `#f8fafc`）。运行中（`running`）作为高频常态采用白底细框 + 中性文字 + 6px 低饱和翡翠状态点（`#10b981`），侧栏运行中端口使用中性等宽灰，避免大面积绿色刷屏，让 `starting`（琥珀）与 `error`（红）状态自然凸显。每个中间件仅拥有一个语义主题 Token（`--engine-*`，注册于 `web/src/workbenches/theme.ts`），**仅用于** 6-8px 身份圆点与紧凑徽章，严禁整条彩色顶栏或大面积彩色横幅。
- **排版与数据密度**：界面框架使用系统无衬线字体（`13.5px`），端口、偏移量、耗时、Key、SQL、JSON 与指标表格使用等宽字体并开启 `tabular-nums`（`.tnum`）。
- **高可读不透明浮层**：抽屉（`SlideDrawer`）与弹窗（`Modal`）始终使用实心 `bg-surface`、`border-line-strong` 与层级阴影，严禁底层文字穿透。

## 2. 外壳与三层工作台拓扑（Shell Topology）

### 2.1 自适应全局导航（`Sidebar.tsx`）

- **总览 / 引擎目录页**：展开为 `220px` 侧栏，展示工作空间切换器、完整服务列表、数据目录一键复制与 `⌘K` 快捷跳转。
- **服务工作台页**：自动折叠为 `56px` 图标轨（双字母引擎徽章 + 引擎主题圆点 + 运行状态点 + 工作空间弹出切换），避免双侧栏挤压画布。
- 用户随时可通过 `⌘B` 或顶部切换按钮手动展开/折叠；移动端底部导航横向滚动全部已注册服务，确保新增引擎不遮挡入口。

### 2.2 三层工作台拓扑（`WorkbenchShell.tsx`）

所有中间件工作台统一由 `WorkbenchShell` 承载，严格划分三个垂直层级与底部可折叠终端区：

1. **L1 Service Header（服务顶栏，仅承载身份、导航与生命周期）**
   - **左侧**：`EngineLogo` + `DisplayName` + `StatusPill` + `AddrChip` + 可选只读 `headerMeta`（如 PostgreSQL 主版本徽章）+ `SegmentedTabs`。
   - **右侧**：`Configure` 图标按钮 + 运行中展示带文字标签的次按钮 `[↻ Restart]` 与危险按钮 `[■ Stop]`（未运行时展示主按钮 `[▶ Start]`）。
   - **边界禁令**：严禁在 L1 放置数据库/Bucket/Index 选择器或 Seed/新建等业务操作按钮，保持所有服务的 L1 视觉高度与心智模型完全一致。
2. **L2 Data Context & Action Strip（数据上下文与操作条）**
   - **左侧（`contextSlot`）**：当前数据容器与作用域选择器（如 PostgreSQL `Database + Schema`、S3 `Bucket`、Redis `DB 0-15`、ES `Index` 作用域等）。
   - **右侧（`actions`）**：统一的次按钮「Seed Demo / 填充示例」+ 1 至 2 个核心高频业务操作（如新建、发布、刷新）。
   - **Seed 按钮去重规范**：工具栏层的填充示例入口统一收口在 L2 右侧；空态卡片（Empty State）与 `QuickStart` 页面可保留新手引导快捷入口，但**严禁**在子 Tab 工具栏内重复放置 Seed 按钮。
   - **自动显隐**：服务未运行，或当前 Tab 为 `quickstart` / 纯文档类页面（未传 `contextSlot` 与 `actions`）时，L2 自动隐藏；非离线可管理 Tab 在停服或启动失败时自动渲染统一的恢复卡片（含 `Configure`、`Start` 与端口冲突快捷跳转）。
3. **L3 Main Canvas + Collapsible BottomDock（`⌘J`）**
   - **主画布**：由第 3 节的 4 类标准原语、分页数据网格或快照管理面板构成。
   - **可折叠 BottomDock（`⌘J`）**：面向查询/命令型中间件的工作台应接入轻量交互终端（Redis CLI、Quick SQL、Quick REST / Produce 等）；折叠时收起为 `36px` 内联输入/提示条，展开后支持鼠标拖拽调整高度，打开时自动聚焦 `[data-dock-focus]` 输入框。

### 2.3 侧滑抽屉（`SlideDrawer`）

所有新建/编辑表单与记录详情查看（服务配置、新建/编辑 Key、新建数据库、发送 Kafka/MQTT 消息、查看表/流单击行详情）统一从右侧滑出（`380px` / `460px` / `560px`），保留主画布上下文不跳转页面。

## 3. 四类标准工作台原语

所有中间件优先基于 `web/src/components/workbench/` 中的标准组件组合，必要时配合分页数据网格或快照管理面板：

| 原语 | 职责 | 典型引擎与子视图 |
| :--- | :--- | :--- |
| **`SplitBrowser`** | 可拖拽虚拟化目录树（`/` 聚焦过滤）+ 右侧详情检查器 | Redis Keys、Mongo Collections、S3 Buckets/Objects、Mail Inbox（`smtp`）、OTLP Metrics（`otlp`）、PG/MySQL Tables & Schema |
| **`QueryStudio`** | 可调整高度的查询编辑器（`⌘↵` 执行）+ 结构化结果区（`Table / JSON / Raw`） | Elasticsearch Dev Console、Mongo Aggregation Pipeline、PG/MySQL SQL Editor、通用兜底 Raw Inspector |
| **`LiveStreamDeck`** | 频道/主题列表 + 实时/暂停追加流 + 行点击展开 `SlideDrawer` | Kafka Topics & Live Tail、MQTT Live Stream & Topic Tree、RabbitMQ Activity（`rabbitmq`）、NATS Live Stream（`nats`）、Redis Pub/Sub |
| **`ResourceTable`** | 全宽可搜索结构化表格（`StructuredTable`）+ 行点击展开 `SlideDrawer` | Kafka Consumer Groups、MQTT Clients/Retained、ES Indices/Mappings、RabbitMQ Queues & Exchanges（`rabbitmq`）、NATS Subs & Clients（`nats`）、OTLP Traces & Logs（`otlp`）、PG/MySQL Active Queries |

公共数据查看器（`JsonCodeBlock`、`KeyValueTable`、`StructuredTable`）位于 `web/src/components/workbench/DataViewers.tsx`。

## 4. 托管原生引擎与高危操作交互规范

面向托管原生运行时引擎（当前为 PostgreSQL 与 LiveKit，未来扩展至 MySQL 等）及涉及数据目录/破坏性变更的交互，统一遵循以下四项规范：

1. **离线可管理 Tab（`allowWhenStopped`）**
   - 当服务处于 `stopped` 或 `error` 状态时，工作台可通过 `allowWhenStopped` 放行无需活跃数据库的本地管理 Tab：
     - `quickstart`：展示本地已缓存运行时状态、下载/离线导入指引与连接代码模板；
     - `snapshots`：允许浏览现有快照列表与删除过期快照；需要运行态的动作（创建快照、应用回滚、重置到 `clean`）保持禁用并展示清晰原因提示。
2. **操作确认分级**
   - **新建/配置表单与行详情** -> 统一使用 `SlideDrawer`（如新建数据库 `SqlCreateDbModal` 应以 `SlideDrawer` 呈现），不滥用居中弹窗打断上下文。
   - **可逆的高影响操作**（如快照回滚，引擎会在切换前自动保存 `_last` 保护快照）-> 采用内联确认或清晰的回滚说明（注明耗时与 `_last` 自动备份机制），兼顾效率与安全感。
   - **不可逆的破坏性操作**（如 `DROP DATABASE`、永久删除快照）-> 必须使用居中 `Modal` 且设置 `variant="danger"`，明确标出将被删除的目标名称。
3. **配置抽屉元信息驱动提示（`ServiceConfigDrawer`）**
   - 配置抽屉必须完全依据后端 `OptionSpec` 元信息字段渲染风险/隔离提示：
     - `affects_data_dir: true`：变更该项时自动提示将切换至独立的数据目录；
     - `auto_snapshot_on_change: true`：同步说明保存前会自动为原目录拍摄保护快照。
   - **严禁**在 `ServiceConfigDrawer` 等公共组件中硬编码服务名（如 `service.meta.type === "postgres"`）。
   - 提交按钮文案必须忠实反映实际生命周期动作：服务运行中显示「保存并重启（Save & Restart）」，服务已停止时显示「保存并应用（Save & Apply）」，绝不向已停止服务展示「Save & Restart」。
4. **实例代际状态重置（Instance Generation Reset）**
   - 当发生工作空间切换、服务重启/主版本切换或快照回滚时，工作台必须递增实例代际标识（generation key），跨所有 Tab 立即清空残留的表列表、查询结果、错误提示与已打开的行详情抽屉，防止旧版本或回滚前数据串显。
   - 所有异步 `inspect` 请求必须绑定单调递增 `reqId`（或 Abort 守卫），丢弃晚到的过期响应。

## 5. 标准快捷键

- `⌘K` / `Ctrl+K` — 全局命令面板（切换视图、工作空间、启停与配置服务）
- `⌘B` / `Ctrl+B` — 展开/折叠全局侧栏（Sidebar / Icon Rail）
- `⌘J` / `Ctrl+J` — 展开/折叠工作台 `BottomDock`
- `/` — 聚焦目录树过滤输入框（`SplitBrowser`）
- `⌘↵` / `Ctrl+↵` — 执行查询（`QueryStudio` / `QuickSqlDock`）
- `Esc` — 关闭最顶层 `SlideDrawer` 或 `Modal`

## 6. 新增中间件 UI 接入清单

1. 在后端 `core.ServiceMeta` 中设置 `Workbench`（例如 PostgreSQL 与未来 MySQL 共享 `"sql"`），并按需声明 `AutoIncrementPortOnConflict` 及 `OptionSpec` 的 `AffectsDataDir` / `AutoSnapshotOnChange` 能力字段。
2. 在 `web/src/workbenches/theme.ts` 注册引擎视觉信息（`shortCode`、`colorVar`、`icon`、`primitiveLabel`），并在 `web/src/index.css` 定义对应 `--engine-*` CSS 变量。
3. 在 `web/src/components/EngineLogo.tsx` 添加内联 SVG 品牌图标。
4. 在 `web/src/workbenches/registry.ts` 注册懒加载工作台入口。
5. 严格按 L1 / L2 / L3 + `BottomDock` 拓扑基于 `WorkbenchShell`、`SlideDrawer`、`DataViewers` 与 4 类标准原语构建页面，并同步核对确认分级与代际重置逻辑。
