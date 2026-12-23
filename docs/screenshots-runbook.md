# README 截图更新 Runbook

本手册用于统一更新 [`README.md`](../README.md) 与 [`README.en.md`](../README.en.md) 中引用的控制台截图。需要刷新截图时，可直接让 Agent 按本文档顺序执行。

## 1. 目标产物清单

| 输出路径 | 页面与路由 | 前置交互状态 | 浏览器视口 | 输出尺寸（WebP） |
| :--- | :--- | :--- | :--- | :--- |
| `docs/assets/screenshot-dashboard.webp` | 自监控面板 `/dashboard`（默认「总览」Tab） | 全部引擎运行中、至少采集 3 个以上趋势点、表格无截断 | `1400×1050` | `2000×1500` (`-q 90`) |
| `docs/assets/screenshot-postgres.webp` | PostgreSQL 工作台 `/services/postgres` | 「数据浏览」Tab，选中 `midbox` 库的 `public.users` 表，5 行示例数据加载完成 | `1400×1050` | `1600×1200` (`-q 90`) |
| `docs/assets/screenshot-redis.webp` | Redis 工作台 `/services/redis?tab=runtime` | 「快速上手 / 运行时」Tab，代码语言切换至 `Go`，运行时属性加载完成 | `1400×1050` | `1600×1200` (`-q 90`) |

> 两份 README 共享同一组文件，覆盖上述 3 个 `.webp` 文件即可同步生效。

## 2. 前置条件

- 已安装 `cwebp`（macOS：`brew install webp`）与项目构建工具链（Go + pnpm）。
- 若需展示托管原生引擎（PostgreSQL / LiveKit），确认 `~/.midbox/runtimes/` 已缓存对应二进制或本地 PATH 可解析。
- **隔离原则**：严禁使用仓库根目录 `.midbox/` 截屏，避免污染本地开发数据或泄露宿主机用户名路径；统一使用临时目录 `/tmp/midbox-demo`。

## 3. 构建并启动干净演示实例

```bash
# 1) 重新构建单文件（确保最新前端样式已内嵌）
make build

# 2) 清理旧演示目录并拉起全部已注册中间件（使用独立控制面端口避免冲突）
rm -rf /tmp/midbox-demo && mkdir -p /tmp/midbox-demo
ALL_SVCS="$(./dist/midbox list | awk '{print $1}' | paste -sd, -)"
./dist/midbox up \
  --addr 127.0.0.1:20488 \
  --config /tmp/midbox-demo/midbox.json \
  --data /tmp/midbox-demo/data \
  --enable "$ALL_SVCS" \
  --wait 30s >/dev/null

# 3) 确认全部服务均为 running
./dist/midbox --addr 127.0.0.1:20488 status
```

## 4. 填充示例数据与遥测预热

```bash
# 1) 一键填充全部中间件的演示数据
./dist/midbox --addr 127.0.0.1:20488 seed all >/dev/null

# 2) 将自监控采集间隔调短为 5s，便于短时间生成平滑趋势折线
./dist/midbox --addr 127.0.0.1:20488 config set otlp --set scrape_interval_sec=5

# 3) 发送少量真实请求，使总操作数与吞吐量卡片有活跃数据
./dist/midbox --addr 127.0.0.1:20488 pg "SELECT count(*) FROM users" >/dev/null
for i in $(seq 1 30); do
  ./dist/midbox --addr 127.0.0.1:20488 redis INCR demo:hits >/dev/null
done
```

> 建议先截 PostgreSQL 和 Redis 两张图，利用这段 15-20 秒的间隔让 OTLP 自动完成 3-5 轮采集，最后再截自监控面板（`/dashboard`），即可获得自然的 sparkline 曲线。

## 5. 浏览器状态锁定与逐张截图

Agent 优先使用宿主内置浏览器工具（如 T3 `preview_*`；若无则使用 Playwright / Chromium Headless）：

1. **打开与初始化窗口**
   - 打开 `http://127.0.0.1:20488`（或使用 `target: { kind: "environment-port", port: 20488 }`）。
   - 调整视口为 `freeform`：`1400×1050`（Retina 2x 下原始 PNG 为 `2800×2100`）。
   - 设置外观为浅色模式（`colorScheme: "light"`）。
   - 执行 JS 锁定确定性控制台状态（浅色、中文、侧栏展开）：
     ```js
     localStorage.setItem("midbox-theme", "light");
     localStorage.setItem("midbox-locale", "zh");
     localStorage.setItem("midbox-sidebar-collapsed", "false");
     ```

2. **采集 `screenshot-postgres`**
   - 导航至 `/services/postgres`，等待表列表加载完成。
   - 点击左侧表列表中的 `users`，等待 `alice@midbox.dev` 渲染完成。
   - 确认侧栏保持展开、无 toast 遮挡、底部 `db: midbox>` Dock 可见。
   - 保存全视口 PNG 截图（记为 `PG_PNG`）。

3. **采集 `screenshot-redis`**
   - 导航至 `/services/redis?tab=runtime`，等待「客户端快速上手」加载完成。
   - 点击语言切换按钮 `Go`，等待 `go-redis` 代码片段高亮渲染完成。
   - 确认 4 张 KPI 卡片、代码区与运行时属性表完整可见，保存 PNG（记为 `REDIS_PNG`）。

4. **采集 `screenshot-dashboard`**
   - 导航至 `/dashboard`（默认「总览」Tab），等待「中间件遥测」表格与顶部 KPI sparkline 渲染完成。
   - 确认全部引擎均为运行中状态且无异常报错，保存 PNG（记为 `DASH_PNG`）。

## 6. 转码为 WebP 并验收

```bash
cwebp -q 90 -resize 2000 0 "$DASH_PNG"  -o docs/assets/screenshot-dashboard.webp
cwebp -q 90 -resize 1600 0 "$PG_PNG"    -o docs/assets/screenshot-postgres.webp
cwebp -q 90 -resize 1600 0 "$REDIS_PNG" -o docs/assets/screenshot-redis.webp

ls -lh docs/assets/screenshot-*.webp
sips -g pixelWidth -g pixelHeight docs/assets/screenshot-*.webp
```

**验收检查清单（必须逐张目视核对）**：

- [ ] 3 张图均为浅色模式、简体中文、侧栏展开状态。
- [ ] 左下角数据目录与运行时路径显示 `/tmp/midbox-demo/data`，未包含个人用户名或 `/var/folders/...` 临时路径。
- [ ] 无骨架屏、无加载中旋转图标、无 Toast 弹窗遮挡、无明显文字裁切或布局错位。
- [ ] 文件体积合理（单张通常在 `70-130 KB` 区间）。

## 7. 清理临时环境

截图验收完成后，务必关闭临时演示实例、删除临时目录并关闭浏览器预览标签页：

```bash
./dist/midbox down --addr 127.0.0.1:20488
rm -rf /tmp/midbox-demo
```
