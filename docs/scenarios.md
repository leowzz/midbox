# 把一次通知重试变成可重跑的测试

[English guide](#replay-a-notification-failure)

## 第一次重跑

在 Webhook 详情中选择一条请求，点「查看合成重试示例」，确认是否要模拟“已完成写入和发信，调用方没收到成功响应”。这是一项人工选择的假设。原请求、收件人、请求头、正文和目标地址均不复制。也可以打开「Webhook → 重试示例」，无需启动服务或接收请求。

| 用例 | 投递顺序 | 每次都发信 | 按事件去重 |
| --- | --- | --- | --- |
| 成功响应丢失后重试 | E17 → E17 | 1 条完成记录、2 封邮件，失败 | 1 条完成记录、1 封邮件，通过 |
| 独立事件对照 | E17 → E18 | 两个事件各完成一次、各发一封 | 两个事件各完成一次、各发一封 |

每次投递后都检查 Redis 键和 SMTP 信封归属。禁用全部邮件、错发两封给同一事件、写入无关键都会导致失败。重投时丢弃的是处理器实际返回的首个成功响应。连接错误、重定向或处理器报错会中止测试。

在空目录逐条运行下列命令。第二条故意返回 3，使用自动化脚本时请显式核对这个退出码。

```sh
midbox plan export-notify-retry --out retry.json
midbox run retry.json --strategy always --out before.json
midbox replay before.json --strategy dedupe --compare before.json --out after.json
midbox plan retry.json --target home --json
midbox describe scenario --json
```

`--out` 只创建新文件。plan 导出场景，其余命令导出单份报告。带 `--compare` 的 JSON 标准输出另含 comparison。默认策略为 dedupe，重放默认保留已记录策略。退出码 0 表示命令成功，1 表示执行或读写出错，2 表示参数或输入无效，3 表示断言失败，4 表示缺少能力或无法复核。校验输入摘要、处理器来源、引擎及其兼容版本后才允许比较。摘要不证明文件来自谁。

## 接入自己的处理器

把 [可执行的 Go 示例](../scenario/example_test.go) 中的处理逻辑换成项目代码。在每个测试用例中按传入依赖创建处理器，接收 `POST /export/complete`，从 `X-Event-ID` 或 JSON 的 `id` 字段取合成事件 ID。返回 2xx 前完成写入和发信。可调用 `Complete` 和 `Notify`，或使用注入的 RedisNetwork、RedisAddr、SMTPAddr，写入 `completed:<id>` 并投递给 `<id>@scenario.invalid`。将这个用例纳入项目自己的 Go 测试。

只有内置示例使用固定的回环地址和策略。Go 处理器运行在调用方进程中，只能接入受信代码并显式注入测试依赖。不要加载线上凭据。应用报告需要用原应用测试重跑，CLI 不会替它运行内置示例。

## 复核和保留

- 在 Unix 上用 `midbox verify retry.json --redis-binary /usr/bin/redis-server --out native.json` 复核 Redis 语义。仅传入可信的绝对路径。每次使用独立临时目录和私有 Unix socket，关闭 TCP、AOF 和快照。重放时再次传入相同版本的 Redis。引擎不可用时报告未验证。
- Web 仅运行内置处理器。每个现存命名空间最多可见最近 8 份报告，进程最多保留 64 份。重启、删除或重建后需使用已下载文件。示例链接 `/services/webhook/examples/notification-retry?project=default` 固定查看指定空间，保留旧 `/scenarios` 书签。省略 `project` 则跟随活动空间。空值、重复值和不存在的空间都会阻止运行。
- `midbox mcp` 通过标准输入输出提供只读计划。显式加 `--allow-run` 后才可运行示例、用本次会话最近 8 个运行 ID 重放。没有任意路径、命令、URL、原生执行或部署工具。
- `plan --target home` 的 supported 和退出码只描述本地用例能否运行。telemetry、cache、callback、data 的常驻检查分别列出访问控制、配额、恢复和审计等缺口。任何一项未验证都不能据此放行。示例无法证明写入与发信之间崩溃时不会漏发，也未覆盖外部投递、并发事务与异机恢复。

## Replay a notification failure

Open **Webhook → Retry example**, even with Webhook stopped, or choose **View synthetic retry example** from a request and confirm the lost acknowledgement hypothesis. The test always uses a synthetic fixture. It discards the first successful HTTP response after the handler has acted, then delivers E17 again. A second, independent environment delivers E17 and E18. Each event must have exactly one completion key and one captured email. SMTP envelope ownership and Redis keys are checked after every delivery, even when the totals look right.

Run the commands above in a fresh directory. Expect exit 3 for `always` and 0 for `dedupe`. Exit 1 indicates an execution or I/O error, 2 invalid input and 4 unavailable capabilities or verification. Use `--out` to create new files only. Replay accepts compatible reference reports. The input fingerprint covers the versioned spec, excluding the strategy under comparison. It does not authenticate a report. Version 1 allows one synthetic test, bounded JSON (32 KiB), a positive TTL up to 20 minutes, and no external destinations.

Use the [Go example](../scenario/example_test.go) to inject a trusted handler for each independent check. It receives `POST /export/complete` with `X-Event-ID` and a JSON `id`. Complete the effects before returning 2xx. Use the provided helpers or the injected Redis and SMTP clients with keys `completed:<id>` and recipients `<id>@scenario.invalid`. Custom Go code runs in your process without sandboxing. Rerun application tests in the original project. The reference CLI cannot reproduce arbitrary application code.

On Unix, `midbox verify retry.json --redis-binary /usr/bin/redis-server --out native.json` starts a trusted executable with a private temporary socket and persistence disabled. Replay requires an explicit executable of the same Redis version. SMTP remains local. This covers a sequential retry, leaving crash recovery, durable writes, public mail delivery and concurrent transactions unverified. A successful home plan describes local capability only. It cannot authorize deployment.

### Tools and console

- `midbox mcp` exposes only `midbox_plan` over stdio. With `--allow-run`, use `midbox_run` with strategy `always`, then `midbox_replay` with its `runId` and strategy `dedupe`. Only the eight most recent runs in this session are addressable. Tools take no files, native executables or network destinations.
- Use `GET /api/scenarios?project=default` to obtain the exact spec, generation, plan and recent reports. A HEAD request returns the current `Midbox-Generation` header. POST the received generation and spec with a strategy as same-origin JSON to the same URL. An HTTP 200 may include a failed assertion. Refresh on a 409 and back off on a 429. At most two HTTP runs execute at once, each limited to 15 seconds.
- Reports live only in memory, up to eight visible per namespace and 64 total. Export reports before restarting or replacing a namespace. Pin a namespace with `/services/webhook/examples/notification-retry?project=default` or omit `project` to follow the active one. Old `/scenarios` links still work. Empty, duplicate or unknown project names block execution.
- Keep the control plane on a trusted interface. To mount below a path, have a trusted reverse proxy authenticate access, strip the path and set `X-Forwarded-Prefix` (for example `/tools/midbox`). Forward browser history paths and API calls consistently. Direct root paths still work without the header.
