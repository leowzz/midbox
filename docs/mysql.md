# MidBox 托管原生 MySQL 指南

MidBox 通过「托管原生运行时 + 零拷贝 CoW 快照」模式提供零 Docker 的本地 MySQL（支持 **MySQL 8.4 LTS**、**MySQL 8.0** 与 **MySQL 5.7**），主二进制保持单文件零 CGO，不启用时不占用任何内存或 CPU。

## 核心能力

- **多版本同机隔离**：支持 `8.4`（默认 LTS）、`8.0` 与 `5.7` 三个发行系列；各版本数据目录独立隔离在 `<data_dir>/<ns>/mysql/v<series>/{active,snapshots}`，切换版本互不覆盖，且切换前自动为旧版本目录拍摄保护快照。
- **零鉴权开发态 + 同端口自动 TLS**：首次初始化自动运行 `mysqld --initialize-insecure`，并在启动时通过幂等 `--init-file` 确保 `root@%`、`root@localhost` 与配置用户免密超级权限及默认 `utf8mb4` 数据库；自动导出 MidBox Dev Root CA 叶子证书，支持同端口明文与 `SSLRequest` TLS 共存。
- **CoW 秒级快照与回滚**：首次初始化后自动保留 `clean` 基线快照；支持 APFS / Linux reflink 秒级快照创建与回滚（回滚前自动留存 `_last` 保护快照），停服态也可查看与清理历史快照。
- **开发态轻量调优**：默认关闭 `performance_schema`、`mysqlx` 与 binlog，默认 `innodb_buffer_pool_size = 64M`、`max_connections = 50`，支持 `durability: safe | fast`、`sql_mode` 与 `custom_conf` 自定义 `[mysqld]` 参数。

## 四级运行时解析与离线导入

与 PostgreSQL 一致，MySQL 运行时按以下优先级解析：

1. **`explicit`**：配置项 `binary_dir` 指定的本地目录（需包含 `mysqld` / `mysqld.exe`）。
2. **`cache`**：本地运行时缓存目录 `$MIDBOX_RUNTIME_DIR/mysql/<series>/<os>-<arch>/`（默认 `~/.midbox/runtimes`）。
3. **`system`**：系统 `PATH` 及常见安装路径（macOS Homebrew `mysql@8.4` / `mysql@8.0` / `mysql@5.7` / `/usr/local/mysql/bin`，Linux `/usr/local/mysql/bin` / `/usr/sbin`），严格校验发行系列并排除 MariaDB。
4. **`downloaded`**：当 `auto_download: true` 时，从 Oracle 官方永久归档（`https://cdn.mysql.com/archives/mysql-<series>/...`，支持 HTTP Range 断点续传与 `MIDBOX_MYSQL_BASE_URL` / `download_url` 镜像覆写）自动下载并原子安装。

> 平台说明：
> - **MySQL 8.4 LTS & 8.0**：完整支持 `darwin/arm64`、`darwin/amd64`、`linux/amd64`（约 61-66 MiB minimal 归档）、`linux/arm64` 与 `windows/amd64`。
> - **MySQL 5.7**：`linux/amd64`（`5.7.44`）、`windows/amd64`（`5.7.44`）与 macOS（`5.7.31`，Apple Silicon 通过 Rosetta 2 运行）；Oracle 未发布官方 Linux ARM64 5.7 二进制，Linux ARM64 环境下请使用 `8.4`/`8.0` 或通过 `binary_dir`/`download_url` 指定自编译归档。
> - **Ubuntu 24.04 / Debian 13**：若系统仅安装了 `libaio1t64`（`libaio.so.1t64`）而缺少 `libaio.so.1`，MidBox 启动 `mysqld` 时会自动在临时目录建立无特权符号链接桥接，无需 `sudo`。

## 常用 CLI 命令

```bash
# 查看或预先安装/导入 MySQL 运行时（无需启动守护进程）
midbox runtime status mysql --version 8.4
midbox runtime install mysql --version 8.4
midbox runtime install mysql --version 5.7
midbox runtime import mysql --version 8.0 --from ~/Downloads/mysql-8.0.44-macos15-arm64.tar.gz

# 启动 MySQL 并导出环境变量（MYSQL_HOST / MYSQL_PORT / MYSQL_USER / MYSQL_DATABASE / MYSQL_URL / MYSQL_DSN）
midbox up --enable mysql
eval "$(midbox env --format export)"

# 灌入示例数据与直接执行 SQL
midbox seed mysql
midbox mysql "SELECT id, email, role FROM users ORDER BY id LIMIT 10"

# 切换版本（自动为原版本拍摄保护快照）
midbox config set mysql --set version=5.7

# 创建与回滚 CoW 快照
midbox snapshot create mysql before-migration --desc "After seed"
midbox snapshot apply mysql before-migration
midbox snapshot list mysql
```
