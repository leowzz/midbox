# MidBox

**单文件分发的统一中间件控制面与嵌入式多引擎集合。**

一条命令启动统一 Web 控制台，按需启停常见中间件，所有数据落在单个目录里（拷走即备份）。无需 Docker、无需安装运行环境、纯 Go 零 CGO 单文件分发。

## 为什么做 MidBox

借鉴 `SQLiteAnything` 的单进程真协议思路，但用 **Go 单二进制 + 按数据模型选嵌入式引擎（Polyglot Embedded）** 替代“万物硬塞 SQLite”：

- **统一控制面**：插件化 `core.Registry` + `core.Supervisor`，支持多项目（Workspace）环境隔离、端口冲突校验、运行时启停与热改配置、内嵌 Web 控制台（`embed.FS`）。
- **高性能内置 Redis（首个内置中间件）**：
  - 内存数据结构 + 索引跳表（SkipList）实现 ZSet，1 万成员 `ZRANGE` 保持 O(log N) 亚毫秒级；
  - 顺序写原生 RESP2 AOF 持久化（`everysec` / `always` / `no`）+ 原子 `BGREWRITEAOF` 压缩；
  - 支持 RESP2 Pipeline、65+ 常用命令（String / Hash / List / Set / ZSet / TTL / PubSub / MULTI-EXEC / Multi-DB / AUTH）。
- **面向全中间件扩展**：控制面与协议层解耦，后续可按需渐进接入 S3（Pebble + FS）、MySQL/PG（SQLite WAL + Group Commit）、Mongo（SQLite JSONB 索引下推）、ES（Bleve）、Kafka（分段顺序日志）、MQTT、Vector（HNSW）。

## 快速开始

```bash
# 编译单文件（零 CGO）
make build

# 启动统一控制面（默认控制台 http://127.0.0.1:8080，默认自动拉起 Redis :6379）
./dist/midbox serve

# 仅启动控制面，按需在控制台手动开启中间件
./dist/midbox serve --no-autostart

# 查看已编译注册的中间件清单
./dist/midbox list
```

任何官方 Redis 客户端（`redis-cli`、`go-redis`、`redis-py`、`ioredis`）直接连 `127.0.0.1:6379` 即可使用。

## 架构目录

```text
cmd/midbox/                 CLI 入口与插件注册
internal/config/            多项目配置模型与原子持久化 (midbox.json)
internal/core/              控制面接口 (Service / Inspector / Registry / Supervisor)
internal/console/           控制面 REST API + embed.FS 统一 Web 控制台
internal/services/redis/    高性能嵌入式 Redis (RESP2 / SkipList ZSet / Store / AOF)
```

## 测试与压测

```bash
make test
make bench
```
