# 独立常驻短期遥测

控制台的「总览 → 常驻部署检查」按短期遥测、可重建缓存、回调和持久数据列出准入要求。展开时才会请求 `GET /api/home/readiness`，只返回静态清单。切换开发命名空间不会切换常驻进程。要查实际存储和指标的最后上报时间，请使用下方的只读观察命令。

[English](#home-telemetry)

适用于只需最近一段时间数值趋势、可以从来源重新采样的单机服务。常驻进程和开发控制台分别启动，不能在工作台里把现有命名空间直接升级为常驻服务。开发实例停止、重建或执行 `midbox down --all` 时，独立接收器应继续工作。

## 从空目录开始

使用专用的普通系统账户。在仓库根目录按下面的 Unix 示例创建一个新的私有目录。命令需要可执行的 midbox、Python 3 和 openssl。已经部署的目标不要再次生成或覆盖令牌。

```sh
midbox home plan --config docs/home.example.json --json
umask 077
mkdir home-demo && cd home-demo || exit 1
mkdir private state
cp ../docs/home.example.json home.json
cp ../docs/home-observer.example.json home-observer.json
openssl rand -hex 32 > private/write.token
openssl rand -hex 32 > private/read.token
midbox home serve --config home.json
```

在第二个终端进入上面的 home-demo 目录，发送一组数值。授权头只在进程内构造，不把令牌放入命令参数、URL 或环境变量。

```python
from http.client import HTTPConnection
from pathlib import Path
import json
import time

points = [("host.load1", "1", 0.75), ("host.memory.available", "By", 1073741824)]
metrics = [
    {"name": name, "unit": unit, "gauge": {"dataPoints": [
        {"timeUnixNano": str(time.time_ns()), "asDouble": value}
    ]}}
    for name, unit, value in points
]
body = json.dumps({"resourceMetrics": [{"scopeMetrics": [{"metrics": metrics}]}]})
client = HTTPConnection("127.0.0.1", 17431, timeout=4)
token = Path("private/write.token").read_text().strip()
client.request("POST", "/v1/metrics", body=body,
               headers={"Content-Type": "application/json", "Authorization": "Bearer " + token})
reply = client.getresponse()
print(reply.status, reply.read().decode())
client.close()
```

成功应返回 `200 {}`。执行以下命令读取状态，确认两条指标分别有一个样本。等到 checkpointAt 不早于最近接收时间，正常停止并重启接收进程。状态中的 restored、两项 lastAcceptedAt 和时间桶可用于核对恢复，进程计数会重新开始。

```sh
midbox home status --observer home-observer.json --json
midbox describe home --json
```

## 准入和权限

- `home plan` 离线校验配置与预算，输出预计最大桶数、磁盘文件预算和仍需人工验收的条件。不会读取令牌、绑定端口或探测运行中的服务。配置文件中的相对路径按文件所在目录解析。
- `home serve` 使用两个不同的 IPv4 回环端口。写端仅接受 `POST /v1/metrics`，读端仅接受 `GET /v1/status`，都要求各自的 Bearer 凭据。凭据为两份不同的 32 字节随机数，各以 64 个小写十六进制字符保存。Unix 下文件权限 0400 或 0600，专属状态目录 0700。配置、父目录和运行账户都必须可信，Windows 用系统 ACL 限制访问。
- 观察程序只需观察配置和读凭据。默认 `midbox mcp` 无常驻工具。管理员可将单独的 `midbox mcp --home-observer home-observer.json` 进程交给 Agent，启用无参数只读工具 `midbox_home_status`。它只返回每项最新时间桶及运行状态。需要完整时间序列时用 CLI。限制该进程可访问的文件，避免共享写凭据。
- 只在可信的本机网络边界内使用明文回环端口。若需要远程观察，可在读端之前部署独立的双向 TLS 通道。不要把写令牌交给代理或浏览器。轮换时停止相关进程，分别替换各自凭据，重启并验证旧凭据失效。
- source 由配置和写凭据绑定，使用一个受信写方。所有发送者提供的属性都会丢弃。同名指标无论维度均合并，不能靠不同标签区分租户。需要独立来源时使用独立端口、凭据和状态目录。

## 数据边界和预算

只接受未压缩的 OTLP/HTTP JSON Gauge 子集，按配置精确匹配数值指标名与单位。每点只能使用一个数值型 asDouble 或十进制字符串 asInt，绝对值不超过 10^15，拒绝缺失值和非零 flags。不能接收日志、追踪、直方图、累加器、gRPC 或二进制 Protobuf。批内不合规会拒绝整批。不要向本接口发送原文、凭据或个人数据。接收器不留存描述、属性、资源字段、样本原始时间戳或请求原文。指标名、单位和身份进入报告，必须使用不敏感的固定标识。

| 配置项 | 范围 | 示例 |
| --- | --- | --- |
| metrics | 1–12 个不同的名称 | 2 |
| retentionMinutes | 1–240 个 UTC 分钟桶，含当前分钟 | 60 |
| maxBodyBytes | 1024–262144 字节 | 65536 |
| maxBatchPoints | 1–1024 点 | 128 |
| requestsPerSecond | 1–100 个已认证请求，每秒固定窗口 | 5 |
| maxInflight | 1–16 个写入任务 | 4 |
| checkpointSeconds | 1–60 秒 | 10 |

聚合按接收端时钟进行。每个桶保留点数、最小值、最大值、均值、最后值。重投会重复计数。超过连接预算的请求可能直接断开。无权限返回 401，无效批次返回 400，超量请求体返回 413，不支持的媒体类型或压缩返回 415，速率或并发超限分别返回 429 或 503。仅对暂时性错误做有界退避。被拒请求计数与成功点数、正常过期点数分开统计。

## 恢复和监控

成功响应只承诺进入内存。允许丢失全部数据。工作进程定时写临时文件、同步后原子替换 checkpoint.json，单份不超过 1 MiB，两份文件合计上限 2 MiB，不含文件系统元数据。正常退出尝试最后落盘。异常退出可能丢失尚未写入的聚合，写盘故障时损失窗口会延长。写失败后保留内存接收和失败计数，下一周期重试。空闲时照常过期，健康盘最多再等一个周期及 I/O 时间写回。停机和磁盘故障期间无法保证旧文件的物理清理。

使用支持文件锁与原子替换的本地文件系统，不共享数据目录。无法验证检查点时拒绝启动。先停止接收器并保留现场，再核对身份、配置、时钟、权限和容量。使用匹配的有效检查点，或在接受数据损失后启用全新空目录。不要删除原目录尝试修复。身份与指标定义变更应建立新目标。

用系统服务管理生命周期、启动重试、CPU、内存、任务和文件描述符。可先采用 96 MiB 内存和四分之一核预算做压力测试。建议用独立进程监控观察通道本身、sampledAt、每条 series 的 lastAcceptedAt、storageHealthy、checkpointAt、checkpointFailures、重启与拒绝增量。以 30 秒采样为例，任意一项 90 秒未到达即应告警。状态命令执行成功仅表示获得有效状态。生产前还需独立验证告警送达、主机恢复与业务可接受的中断时长。

## Home telemetry

**Overview → Deployment checks** fetches the static workload requirements from `GET /api/home/readiness` when opened. Choosing another development namespace leaves the receiver unchanged. Use the read-only observer below to check storage health and the latest samples.

Use this opt-in foreground process for disposable numeric aggregates on a trusted host. The Unix setup and Python sender above are runnable from the repository root with midbox on PATH. Each token is a different 32-byte random secret stored as lowercase hex. Protect the two files separately (0400 or 0600) and use an exclusive state directory (0700). Resolve relative paths from each JSON file. Do not expose plaintext loopback traffic to an untrusted network. Only the observer needs the read token. Start `midbox mcp --home-observer home-observer.json` to grant a client the parameterless, read-only `midbox_home_status` tool. CLI status returns full history.

Only uncompressed OTLP/HTTP JSON Gauge batches are accepted. Names and units must match the allowlist. Supply one finite numeric asDouble or canonical decimal-string asInt per point (absolute value at most 10^15). A bad point rejects the entire batch. The trusted source is bound to the writer credential. All attributes are discarded and equal metric names merge. UTC minute buckets use receipt time. Retries count again. Only aggregates survive, never raw events. The example retains 60 buckets per gauge with a 64 KiB request limit, 128 points per batch, five requests per second, four concurrent writers and ten seconds between checkpoints.

A successful POST accepts data into memory. Samples can be lost. Checkpoints use atomic replacement, with up to two 1 MiB files during a write. Storage errors degrade health and trigger retries, including idle expiration. Preserve incompatible or corrupt files for diagnosis before choosing a known good checkpoint or a new empty directory. Supervise the receiver independently, limit host resources, and alert on unavailable reads, stale individual series, checkpoint age and failures, rejected requests and restarts. Validate recovery and alert delivery outside the development console.
