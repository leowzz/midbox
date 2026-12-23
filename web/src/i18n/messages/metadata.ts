import type { Locale } from "../index";

export const serviceDescMessages: Record<Locale, Record<string, string>> = {
  zh: {
    redis: "内置内存 KV、Hash、List、Set、SkipList ZSet、Pub/Sub 与 Lua 脚本引擎，支持顺序 AOF 持久化。",
    kafka: "内置兼容 Apache Kafka 协议的 Broker，支持分段追加日志、稀疏偏移索引与消费者组。",
    es: "内置全文检索引擎，支持 BM25 相关性打分、CJK/Unicode 分词、聚合分析与 ES REST API。",
    mongo: "零 CGO 内置 MongoDB 协议服务端，支持 BSON 编解码、二级索引、聚合管道与 WAL 持久化。",
    s3: "内置兼容 S3 协议的对象存储，支持流式落盘、分片上传与预签名 URL（支持任意凭据或匿名访问）。",
    mqtt: "内置 MQTT v3.1.1 / v5.0 Broker，支持主题字典树路由、QoS 0/1/2、保留消息持久化、共享订阅与 WebSocket 传输。",
    smtp: "内置 SMTP/ESMTP 邮件捕获器，支持 MIME 解析、附件下载、验证码提取、HTML 预览与 .eml 持久化存储。",
    webhook: "内置 HTTP/HTTPS Webhook 捕获器与轻量响应桩，支持路径规则、延迟与顺序故障注入、Challenge 回显、签名诊断、一键重放与 CLI 阻塞等待。",
    llmproxy: "内置确定性 HTTP/SSE/WebSocket 录制与离线回放代理，支持流式零缓冲透传、WebSocket 双向帧录放、自动脱敏凭据与一键切换录放模式。",
    livekit: "零 Docker 原生托管 LiveKit WebRTC SFU 服务端，支持 HTTP/WS 信令、ICE/TCP 回环、单端口 UDP Mux、RoomService 实时巡检与 JWT 签发。",
    rabbitmq: "内置 AMQP 0-9-1 Broker，支持 direct/fanout/topic/headers 交换机、持久化队列、QoS 预取、发布确认、死信交换机与 WAL 持久化。",
    nats: "内置 NATS Core 服务端，支持主题通配符路由（* 与 >）、队列组、消息头（HPUB/HMSG）、请求-响应（含 503 无响应者）与历史消息持久化。",
    nacos: "内置 Nacos 3.x / 2.x / 1.x 配置中心与服务发现服务端，支持真实配置文件落盘托管、HTTP v1/v2/v3（client/admin/console）、gRPC 实时推送与 3.x 模糊订阅、长轮询、历史回滚与全局快照同步。",
    otlp: "内置 OpenTelemetry OTLP/HTTP 接收器（JSON 与 Protobuf），支持链路追踪、指标与日志采集，并提供 MidBox 自监控。",
    mysql: "零 Docker 原生托管 MySQL（MySQL 8.4 LTS / 8.0 / 5.7），支持真实 MySQL Wire v10 协议、自动 TLS 与 CoW 毫秒级快照回滚。",
    postgres: "零 Docker 原生托管 PostgreSQL（PG 18 / 17 / 16），支持真实 PG Wire v3 协议与 CoW 毫秒级快照回滚。",
    vector: "规划中的内置向量相似度检索引擎，支持 HNSW 索引与 Qdrant HTTP API。",
  },
  en: {
    redis: "In-memory KV, Hash, List, Set, SkipList ZSet, Pub/Sub & Lua scripting with sequential AOF persistence.",
    kafka: "Embedded Apache Kafka-compatible broker with segmented append-only log, sparse offset index, and consumer groups.",
    es: "Embedded full-text search engine with BM25 ranking, CJK/Unicode analysis, aggregations, and ES REST API.",
    mongo: "Zero-CGO embedded MongoDB wire server with BSON codec, secondary indexes, aggregation pipeline & WAL persistence.",
    s3: "Embedded S3-compatible object storage with streaming disk blobs, multipart uploads, and presigned URLs (accepts any credentials or anonymous requests).",
    mqtt: "Embedded MQTT v3.1.1 & v5.0 broker with Topic Trie routing, QoS 0/1/2, retained persistence, shared subscriptions, and WebSocket transport.",
    smtp: "Embedded SMTP/ESMTP mail catcher with MIME parsing, attachment download, OTP code extraction, HTML preview, and persistent .eml storage.",
    webhook: "Embedded HTTP/HTTPS webhook catcher and lightweight response stub with path rules, delay/failure injection, challenge echo, signature diagnostics, replay, and blocking wait.",
    llmproxy: "Embedded deterministic HTTP/SSE/WebSocket record-and-replay proxy with real-time streaming passthrough, bidirectional WS frame replay, and automatic credential redaction.",
    livekit: "Zero-Docker managed native LiveKit WebRTC SFU server with HTTP/WS signaling, localhost ICE/TCP, single-port UDP mux, RoomService inspector, and JWT minting.",
    rabbitmq: "Embedded AMQP 0-9-1 broker supporting direct/fanout/topic/headers exchanges, durable queues, QoS prefetch, publisher confirms, dead-letter exchanges, and WAL persistence.",
    nats: "Embedded Core NATS server with Subject Trie wildcard routing (* and >), Queue Groups, Headers (HPUB/HMSG), Request-Reply with 503 No Responders, and persistent message history.",
    nacos: "Embedded Nacos 3.x / 2.x / 1.x config center and service registry with real hosted config files, HTTP v1/v2/v3 (client/admin/console), gRPC push & 3.x Fuzzy Watch, long-polling, revision history, and global world-snapshot support.",
    otlp: "Embedded OpenTelemetry OTLP/HTTP receiver (JSON & Protobuf) for traces, metrics, and logs with MidBox self-monitoring.",
    mysql: "Zero-Docker managed native MySQL (MySQL 8.4 LTS / 8.0 / 5.7) with real MySQL Wire v10 protocol, auto TLS, and CoW instant snapshot rollback.",
    postgres: "Zero-Docker managed native PostgreSQL (PG 18 / 17 / 16) with real PG Wire v3 protocol and CoW instant snapshot rollback.",
    vector: "Planned embedded vector similarity search engine with HNSW indexing and Qdrant HTTP API.",
  },
};

export interface OptionMetaEntry {
  label: string;
  description?: string;
}

export const optionMetaMessages: Record<Locale, Record<string, OptionMetaEntry>> = {
  zh: {
    // Redis
    "redis.aof": {
      label: "AOF 持久化",
      description: "将写命令按顺序追加持久化到 appendonly.aof。",
    },
    "redis.fsync": {
      label: "AOF 刷盘策略",
      description: "在数据持久性与写入吞吐量之间进行权衡。",
    },
    "redis.aof_rewrite_min_mb": {
      label: "AOF 自动重写最小体积（MiB）",
      description: "触发后台自动重写的最小 AOF 文件体积（0 - 1024 MiB，0 表示禁用自动重写）。",
    },
    "redis.aof_rewrite_percentage": {
      label: "AOF 自动重写增长比例（%）",
      description: "AOF 体积相对基准大小增长达到该百分比时触发后台自动重写（0 - 1000，0 表示禁用自动重写）。",
    },
    "redis.databases": {
      label: "逻辑数据库数量",
      description: "逻辑 Redis 数据库数量（SELECT 0..N-1）。",
    },
    "redis.lua_time_limit_ms": {
      label: "Lua 超时时间（毫秒）",
      description: "单次 Lua 脚本（EVAL/EVALSHA）的最大执行时长（毫秒）。",
    },

    // Kafka
    "kafka.num_partitions": {
      label: "默认分区数",
      description: "新建 Topic 的默认分区数量。",
    },
    "kafka.auto_create_topics": {
      label: "自动创建 Topic",
      description: "在首次收到 Metadata 或 Produce 请求时自动创建 Topic。",
    },
    "kafka.retention_mb": {
      label: "日志保留上限（MB）",
      description: "各分区日志总大小上限，超出后截断较早的已封存分段。",
    },
    "kafka.retention_ms": {
      label: "日志保留时长（毫秒）",
      description: "已封存日志分段的最大保留时长（毫秒，0 表示禁用按时间淘汰，仅按大小淘汰）。",
    },
    "kafka.fsync": {
      label: "刷盘策略",
      description: "在分区日志分段持久性与写入吞吐量之间进行权衡。",
    },

    // Elasticsearch
    "es.cluster_name": {
      label: "集群名称",
      description: "在 / 与 /_cluster/health 接口中返回的逻辑集群名称。",
    },
    "es.auto_create_index": {
      label: "自动创建索引",
      description: "向尚不存在的索引写入文档时自动创建该索引。",
    },
    "es.default_size": {
      label: "默认搜索条数",
      description: "调用 _search 且未指定 size 时默认返回的命中文档数。",
    },
    "es.fsync": {
      label: "WAL 刷盘策略",
      description: "在写入持久性与索引吞吐量之间进行权衡。",
    },

    // MongoDB
    "mongo.default_db": {
      label: "默认数据库",
      description: "控制台及回退命令默认选中的数据库名称。",
    },
    "mongo.fsync": {
      label: "WAL 刷盘策略",
      description: "在 mongo.wal 持久性与写入吞吐量之间进行权衡。",
    },
    "mongo.max_bson_mb": {
      label: "最大 BSON 文档大小（MB）",
      description: "向客户端驱动通告的最大单条 BSON 文档大小（MB）。",
    },

    // S3
    "s3.region": {
      label: "区域（Region）",
      description: "GetBucketLocation 返回及生成预签名 URL 时使用的默认 AWS 区域。",
    },

    // MQTT
    "mqtt.max_message_ring": {
      label: "实时流缓冲条数",
      description: "在内存中缓存供控制台实时流展示的最近发布消息条数。",
    },
    "mqtt.persist_retained": {
      label: "持久化保留消息",
      description: "将保留消息原子持久化到 retained.json，重启后自动恢复。",
    },
    "mqtt.persist_sessions": {
      label: "持久化会话",
      description: "将持久客户端会话、订阅关系与离线队列原子持久化到 sessions.json，重启后自动恢复。",
    },
    "mqtt.sys_interval_sec": {
      label: "$SYS 发布间隔（秒）",
      description: "$SYS/broker/* 遥测主题的发布间隔（设为 0 表示关闭）。",
    },

    // SMTP
    "smtp.max_messages": {
      label: "最大保留邮件数",
      description: "淘汰最旧邮件前最多保留的捕获邮件数量（10 - 50000）。",
    },
    "smtp.max_size_mb": {
      label: "单封邮件大小上限（MB）",
      description: "通过 ESMTP SIZE 通告的最大 SMTP 邮件大小（1 - 100 MB）。",
    },
    "smtp.persist": {
      label: "持久化邮件",
      description: "在 DataDir 下持久化原始 .eml 文件与 index.jsonl，重启后保留。",
    },
    "smtp.starttls": {
      label: "声明 STARTTLS 能力",
      description: "在 EHLO 响应中宣告 250-STARTTLS（同端口始终接受 STARTTLS 命令与隐式 SMTPS）。",
    },

    // Webhook
    "webhook.max_requests": {
      label: "最大保留请求数",
      description: "淘汰最旧记录前最多保留的捕获 HTTP 请求数（10 - 50000）。",
    },
    "webhook.max_body_mb": {
      label: "单条请求体上限（MB）",
      description: "单条请求最多读取并保存的 Body 大小（1 - 64 MB）。",
    },
    "webhook.default_status": {
      label: "默认状态码",
      description: "未命中任何规则时返回的默认 HTTP 状态码（100 - 599）。",
    },
    "webhook.default_content_type": {
      label: "默认 Content-Type",
      description: "未命中规则时返回的默认响应 Content-Type 头。",
    },
    "webhook.default_body": {
      label: "默认响应体",
      description: "未命中规则时返回的默认响应体内容。",
    },
    "webhook.persist": {
      label: "持久化请求与规则",
      description: "将捕获的请求体、index.jsonl 与 rules.json 持久化到 DataDir，重启后保留。",
    },

    // LLM Replay Proxy
    "llmproxy.mode": {
      label: "代理模式",
      description: "auto 优先命中本地 Cassette、未命中再回源录制；record 强制回源刷新；replay 纯离线回放。",
    },
    "llmproxy.upstream_url": {
      label: "上游网关地址",
      description: "上游 LLM/HTTP 网关根地址（如 https://api.openai.com），离线 replay 模式下可留空。",
    },
    "llmproxy.upstream_timeout_sec": {
      label: "上游超时（秒）",
      description: "转发请求至上游网关的 HTTP 超时时长（5 - 600 秒）。",
    },
    "llmproxy.redact_headers": {
      label: "脱敏请求头",
      description: "逗号分隔的敏感请求头名，写入 Cassette 前自动替换为 [REDACTED]。",
    },
    "llmproxy.allow_insecure_tls": {
      label: "跳过上游 TLS 校验",
      description: "允许转发至使用自签名证书的上游 HTTPS 网关。",
    },

    // LiveKit
    "livekit.version": {
      label: "LiveKit 版本",
      description: "托管原生 livekit-server 主版本。",
    },
    "livekit.api_key": {
      label: "API Key",
      description: "用于签发 JWT 与调用 RoomService API 的开发态 API Key。",
    },
    "livekit.api_secret": {
      label: "API Secret",
      description: "与 API Key 配对的开发态密钥（development 模式下允许短密钥）。",
    },
    "livekit.rtc_tcp_port": {
      label: "WebRTC TCP 端口",
      description: "WebRTC ICE over TCP 监听端口（设为 0 禁用；本机语音调试免配 coturn）。",
    },
    "livekit.rtc_udp_port": {
      label: "WebRTC UDP Mux 端口",
      description: "单端口 UDP 多路复用媒体端口（设为 0 禁用）。",
    },
    "livekit.rtc_force_tcp": {
      label: "强制 WebRTC TCP",
      description: "强制媒体流量走 ICE/TCP（本机回环语音调试免配 coturn 时推荐开启）。",
    },
    "livekit.node_ip": {
      label: "宣告节点 IP",
      description: "写入 ICE 候选的节点 IP（回环地址自动启用 enable_loopback_candidate）。",
    },
    "livekit.log_level": {
      label: "日志级别",
      description: "LiveKit 服务端日志输出详细程度。",
    },
    "livekit.binary_dir": {
      label: "自定义二进制目录",
      description: "可选，显式指定本地包含 livekit-server 的目录路径。",
    },
    "livekit.download_url": {
      label: "自定义下载 URL",
      description: "可选，填写归档直链（.tar.gz/.zip）或镜像前缀。",
    },
    "livekit.auto_download": {
      label: "自动下载运行时",
      description: "当本机未命中缓存或系统 PATH 时，自动下载对应平台的 livekit-server 二进制。",
    },
    "livekit.custom_yaml": {
      label: "自定义 livekit.yaml",
      description: "可选，深度合并进生成的 livekit.yaml（支持覆写 rtc / room / turn 等嵌套配置）。",
    },

    // RabbitMQ
    "rabbitmq.vhost": {
      label: "虚拟主机（Virtual Host）",
      description: "连接示例代码中展示的默认 AMQP 虚拟主机（开发模式下服务端接受任意 vhost）。",
    },
    "rabbitmq.max_queue_messages": {
      label: "单队列最大消息数",
      description: "每个队列最多保留的就绪消息数量（100 - 5000000）。",
    },
    "rabbitmq.fsync": {
      label: "刷盘策略",
      description: "在持久化消息 WAL 安全性与吞吐量之间进行权衡。",
    },

    // NATS
    "nats.jetstream": {
      label: "启用 JetStream",
      description: "启用内置 JetStream 持久化 Stream、Consumer 与 Key-Value 存储。",
    },
    "nats.max_payload_kb": {
      label: "最大载荷大小（KB）",
      description: "单条 PUB/HPUB 消息载荷的最大体积，单位 KiB（64 - 65536）。",
    },
    "nats.max_message_ring": {
      label: "历史消息缓冲条数",
      description: "在内存中保留并持久化到 history.jsonl 的最近消息条数（50 - 50000）。",
    },
    "nats.persist_history": {
      label: "持久化历史消息",
      description: "将最近消息原子持久化到 history.jsonl，重启后自动恢复。",
    },

    // Nacos
    "nacos.grpc_port": {
      label: "Nacos 2.x / 3.x gRPC 端口",
      description: "Nacos 2.x / 3.x gRPC 监听端口（0 = 自动按 HTTP 端口 + 1000，例如 9848；-1 禁用 gRPC）。",
    },
    "nacos.persist": {
      label: "持久化托管配置文件",
      description: "将托管配置文件（DataDir/configs）、命名空间、历史版本与持久化服务落盘，参与重启恢复与全局快照。",
    },
    "nacos.max_history_per_config": {
      label: "单配置最大历史版本数",
      description: "每个配置项保留的修改历史条数上限（5 - 1000）。",
    },
    "nacos.heartbeat_timeout_ms": {
      label: "心跳超时（毫秒）",
      description: "HTTP 临时实例超过该时长未续约心跳后标记为不健康。",
    },
    "nacos.ip_delete_timeout_ms": {
      label: "实例摘除超时（毫秒）",
      description: "HTTP 临时实例超过该时长未续约心跳后自动摘除。",
    },

    // OTLP
    "otlp.self_monitor": {
      label: "MidBox 自监控",
      description: "自动采集 MidBox 宿主指标、各服务指标、控制台 HTTP 链路追踪与生命周期日志。",
    },
    "otlp.scrape_interval_sec": {
      label: "采集间隔（秒）",
      description: "采集 MidBox 宿主与各中间件指标的时间间隔（1 - 300 秒，默认 20 秒）。",
    },
    "otlp.max_records": {
      label: "单类最大条数",
      description: "Span、指标点与日志默认共用的保留上限（100 - 500000，默认 10000）。",
    },
    "otlp.max_spans": {
      label: "Span 上限",
      description: "留空或填 0 表示跟随单类最大条数（100 - 500000）。",
    },
    "otlp.max_metrics": {
      label: "指标点上限",
      description: "留空或填 0 表示跟随单类最大条数（100 - 500000）。",
    },
    "otlp.max_logs": {
      label: "日志上限",
      description: "留空或填 0 表示跟随单类最大条数（100 - 500000）。",
    },
    "otlp.retention_hours": {
      label: "保留时长（小时）",
      description: "滚动数据保留时长（0 - 8760 小时；默认 6 小时，0 表示禁用按时间过期）。",
    },
    "otlp.persist": {
      label: "持久化 JSONL WAL",
      description: "将接收到的链路、指标与日志持久化到 DataDir 下的 JSONL 文件，重启后恢复。",
    },
    "otlp.grpc_port": {
      label: "OTLP/gRPC 端口",
      description: "OTLP/gRPC（HTTP/2 h2c 与 TLS）监听端口（默认 4317；0 表示禁用 gRPC）。",
    },

    // PostgreSQL
    "postgres.version": {
      label: "PostgreSQL 版本",
      description: "托管原生 PostgreSQL 主版本（支持 18、17、16）。",
    },
    "postgres.database": {
      label: "默认数据库",
      description: "启动后自动创建并默认连接的数据库名称。",
    },
    "postgres.username": {
      label: "超级用户名",
      description: "initdb 初始化与本地免密登录使用的 PostgreSQL 角色名。",
    },
    "postgres.binary_dir": {
      label: "自定义二进制目录",
      description: "可选，显式指定本地包含 postgres 与 initdb 的 bin 目录路径。",
    },
    "postgres.download_url": {
      label: "自定义下载 URL",
      description: "可选，填写归档直链（.tar.gz/.tar.xz/.zip/.jar）或 GitHub Releases 镜像前缀（留空默认从 GitHub Releases 下载）。",
    },
    "postgres.auto_download": {
      label: "自动下载运行时",
      description: "当本机未命中缓存或系统 PATH 时，自动下载对应版本的 PostgreSQL 运行时。",
    },
    "postgres.shared_buffers": {
      label: "共享缓冲区（shared_buffers）",
      description: "PostgreSQL 共享内存缓冲区大小（如 32MB、128MB）。",
    },
    "postgres.max_connections": {
      label: "最大连接数",
      description: "PostgreSQL 允许的最大并发客户端连接数。",
    },
    "postgres.durability": {
      label: "持久化模式",
      description: "safe 启用 fsync、synchronous_commit 与 full_page_writes；fast 关闭以加速临时开发与 CI 运行。",
    },
    "postgres.extensions": {
      label: "预装扩展",
      description: "逗号分隔的 PostgreSQL 扩展列表，启动时校验运行时并在默认数据库中自动创建（如 vector,pg_trgm）。",
    },
    "postgres.shared_preload_libraries": {
      label: "预加载共享库",
      description: "写入 postgresql.conf 的 shared_preload_libraries（逗号分隔，如 pg_stat_statements）。",
    },
    "postgres.custom_conf": {
      label: "自定义 postgresql.conf",
      description: "追加到 postgresql.conf 的额外 key = value 参数（换行或分号分隔）。",
    },

    // MySQL
    "mysql.version": {
      label: "MySQL 版本",
      description: "托管原生 MySQL 发行系列（支持 8.4 LTS、8.0、5.7）。",
    },
    "mysql.database": {
      label: "默认数据库",
      description: "启动后自动创建并默认连接的 UTF8MB4 数据库名称。",
    },
    "mysql.username": {
      label: "初始化用户名",
      description: "启动时确保存在的本地免密超级账号名（root 始终免密）。",
    },
    "mysql.binary_dir": {
      label: "自定义二进制目录",
      description: "可选，显式指定本地包含 mysqld 的 bin 目录路径。",
    },
    "mysql.download_url": {
      label: "自定义下载 URL",
      description: "可选，填写归档直链（.tar.gz/.tar.xz/.zip）或镜像前缀（留空默认从 Oracle MySQL 官方归档下载）。",
    },
    "mysql.auto_download": {
      label: "自动下载运行时",
      description: "当本机未命中缓存或系统 PATH 时，自动下载对应版本的官方 MySQL 运行时。",
    },
    "mysql.buffer_pool_size": {
      label: "InnoDB 缓冲池（buffer_pool_size）",
      description: "MySQL innodb_buffer_pool_size 内存大小（开发态默认 64M）。",
    },
    "mysql.max_connections": {
      label: "最大连接数",
      description: "MySQL 允许的最大并发客户端连接数。",
    },
    "mysql.durability": {
      label: "持久化模式",
      description: "safe 启用 innodb_flush_log_at_trx_commit=1；fast 关闭每次提交刷盘与 doublewrite 以加速临时开发与 CI。",
    },
    "mysql.sql_mode": {
      label: "SQL Mode",
      description: "可选覆盖 MySQL sql_mode（留空沿用所选版本的默认模式）。",
    },
    "mysql.custom_conf": {
      label: "自定义 my.cnf",
      description: "追加到 my.cnf [mysqld] 段的额外 key = value 参数（换行或分号分隔）。",
    },
  },
  en: {
    "redis.aof_rewrite_min_mb": {
      label: "AOF Rewrite Min Size (MiB)",
      description: "Minimum AOF size in MiB before triggering automatic background rewrite (0 disables auto-rewrite).",
    },
    "redis.aof_rewrite_percentage": {
      label: "AOF Rewrite Growth (%)",
      description: "Trigger automatic AOF rewrite when AOF grows by this percentage over the base size (0 disables auto-rewrite).",
    },
    "otlp.max_records": {
      label: "Max Records per Signal",
      description: "Shared retention cap for spans, metric points, and logs (100 - 500000; default 10000).",
    },
    "otlp.max_spans": {
      label: "Spans",
      description: "Leave blank or 0 to follow Max Records per Signal (100 - 500000).",
    },
    "otlp.max_metrics": {
      label: "Metric Points",
      description: "Leave blank or 0 to follow Max Records per Signal (100 - 500000).",
    },
    "otlp.max_logs": {
      label: "Logs",
      description: "Leave blank or 0 to follow Max Records per Signal (100 - 500000).",
    },
    "otlp.retention_hours": {
      label: "Retention (hours)",
      description: "Rolling retention period in hours (0 - 8760; default 6h, 0 disables time-based expiry).",
    },
    "postgres.version": {
      label: "PostgreSQL Version",
      description: "Managed native PostgreSQL major version (18, 17, or 16).",
    },
    "postgres.database": {
      label: "Default Database",
      description: "Database automatically created on boot and selected by default.",
    },
    "postgres.username": {
      label: "Superuser Name",
      description: "PostgreSQL role initialized via initdb for local trust login.",
    },
    "postgres.binary_dir": {
      label: "Custom Binary Dir",
      description: "Optional explicit path to a local bin directory containing postgres and initdb.",
    },
    "postgres.download_url": {
      label: "Custom Download URL",
      description: "Optional direct archive URL (.tar.gz/.tar.xz/.zip/.jar) or GitHub Releases mirror prefix (defaults to GitHub Releases).",
    },
    "postgres.auto_download": {
      label: "Auto-download Runtime",
      description: "Automatically download the requested PostgreSQL runtime if not cached or on PATH.",
    },
    "postgres.shared_buffers": {
      label: "Shared Buffers",
      description: "PostgreSQL shared_buffers memory allocation (e.g. 32MB, 128MB).",
    },
    "postgres.max_connections": {
      label: "Max Connections",
      description: "Maximum concurrent client connections allowed by PostgreSQL.",
    },
    "postgres.durability": {
      label: "Durability Mode",
      description: "safe enables fsync, synchronous_commit and full_page_writes; fast disables them for disposable dev/CI runs.",
    },
    "postgres.extensions": {
      label: "Required Extensions",
      description: "Comma-separated PostgreSQL extensions to verify during runtime resolution and auto-create in the default database (e.g. vector,pg_trgm).",
    },
    "postgres.shared_preload_libraries": {
      label: "Shared Preload Libraries",
      description: "Comma-separated libraries for postgresql.conf shared_preload_libraries (e.g. pg_stat_statements).",
    },
    "postgres.custom_conf": {
      label: "Custom postgresql.conf",
      description: "Additional key = value directives appended to postgresql.conf (newline or semicolon separated).",
    },
    "mysql.version": {
      label: "MySQL Version",
      description: "Managed native MySQL release series (8.4 LTS, 8.0, or 5.7).",
    },
    "mysql.database": {
      label: "Default Database",
      description: "UTF8MB4 database automatically created on boot and selected by default.",
    },
    "mysql.username": {
      label: "Bootstrap Username",
      description: "Passwordless superuser account ensured on boot (root is always passwordless locally).",
    },
    "mysql.binary_dir": {
      label: "Custom Binary Dir",
      description: "Optional explicit path to a local bin directory containing mysqld.",
    },
    "mysql.download_url": {
      label: "Custom Download URL",
      description: "Optional direct archive URL (.tar.gz/.tar.xz/.zip) or mirror prefix (defaults to Oracle MySQL Archives).",
    },
    "mysql.auto_download": {
      label: "Auto-download Runtime",
      description: "Automatically download the requested MySQL runtime if not cached or on PATH.",
    },
    "mysql.buffer_pool_size": {
      label: "InnoDB Buffer Pool",
      description: "MySQL innodb_buffer_pool_size memory allocation (dev-tuned default 64M).",
    },
    "mysql.max_connections": {
      label: "Max Connections",
      description: "Maximum concurrent client connections allowed by MySQL.",
    },
    "mysql.durability": {
      label: "Durability Mode",
      description: "safe uses innodb_flush_log_at_trx_commit=1; fast disables per-commit flush and doublewrite for disposable dev/CI runs.",
    },
    "mysql.sql_mode": {
      label: "SQL Mode",
      description: "Optional MySQL sql_mode override (empty keeps the version default).",
    },
    "mysql.custom_conf": {
      label: "Custom my.cnf",
      description: "Additional key = value directives appended to [mysqld] in my.cnf (newline or semicolon separated).",
    },
    "nats.jetstream": {
      label: "Enable JetStream",
      description: "Enable embedded JetStream persistent streams, consumers, and Key-Value store.",
    },
    "smtp.starttls": {
      label: "Advertise STARTTLS",
      description: "Advertise 250-STARTTLS in EHLO (STARTTLS command and implicit SMTPS are always accepted on the same port).",
    },
    "webhook.max_requests": {
      label: "Max Requests",
      description: "Maximum captured HTTP requests retained before evicting oldest (10 - 50000).",
    },
    "webhook.max_body_mb": {
      label: "Max Body Size (MB)",
      description: "Maximum captured request body size in megabytes (1 - 64).",
    },
    "webhook.default_status": {
      label: "Default Status Code",
      description: "HTTP status code returned when no rule matches (100 - 599).",
    },
    "webhook.default_content_type": {
      label: "Default Content-Type",
      description: "Default Content-Type header when no rule matches.",
    },
    "webhook.default_body": {
      label: "Default Response Body",
      description: "Default response payload returned when no rule matches.",
    },
    "webhook.persist": {
      label: "Persist Requests & Rules",
      description: "Persist captured request bodies, index.jsonl, and rules.json under DataDir across restarts.",
    },
    "llmproxy.mode": {
      label: "Proxy Mode",
      description: "auto replays cached cassettes and records misses; record always calls upstream; replay serves strictly offline.",
    },
    "llmproxy.upstream_url": {
      label: "Upstream Base URL",
      description: "Upstream LLM or HTTP gateway base URL (e.g. https://api.openai.com). Optional in replay/auto mode.",
    },
    "llmproxy.upstream_timeout_sec": {
      label: "Upstream Timeout (s)",
      description: "HTTP client timeout in seconds when forwarding to upstream (5 - 600).",
    },
    "llmproxy.redact_headers": {
      label: "Redacted Headers",
      description: "Comma-separated header names automatically redacted to [REDACTED] before persisting cassettes.",
    },
    "llmproxy.allow_insecure_tls": {
      label: "Skip Upstream TLS Verify",
      description: "Allow forwarding to upstream HTTPS gateways with self-signed certificates.",
    },
    "livekit.version": {
      label: "LiveKit Version",
      description: "Managed native livekit-server major version.",
    },
    "livekit.api_key": {
      label: "API Key",
      description: "Dev API key used for JWT signing and RoomService calls.",
    },
    "livekit.api_secret": {
      label: "API Secret",
      description: "Dev API secret paired with api_key (short secrets allowed in development mode).",
    },
    "livekit.rtc_tcp_port": {
      label: "WebRTC TCP Port",
      description: "WebRTC ICE over TCP port (0 disables TCP listener; ideal for localhost voice dev).",
    },
    "livekit.rtc_udp_port": {
      label: "WebRTC UDP Mux Port",
      description: "Single-port UDP mux for media traffic (0 disables UDP mux).",
    },
    "livekit.rtc_force_tcp": {
      label: "Force WebRTC TCP",
      description: "Force WebRTC ICE over TCP instead of UDP (recommended for localhost loopback dev).",
    },
    "livekit.node_ip": {
      label: "Advertised Node IP",
      description: "IP advertised in ICE candidates (loopback IPs auto-enable enable_loopback_candidate).",
    },
    "livekit.log_level": {
      label: "Log Level",
      description: "LiveKit server log verbosity.",
    },
    "livekit.binary_dir": {
      label: "Custom Binary Dir",
      description: "Optional explicit path to a local directory containing livekit-server.",
    },
    "livekit.download_url": {
      label: "Custom Download URL",
      description: "Optional direct archive URL (.tar.gz/.zip) or releases mirror prefix.",
    },
    "livekit.auto_download": {
      label: "Auto-download Runtime",
      description: "Automatically download livekit-server if not cached or on PATH.",
    },
    "livekit.custom_yaml": {
      label: "Custom livekit.yaml",
      description: "Optional YAML snippet deep-merged into generated livekit.yaml (supports nested rtc/room/turn overrides).",
    },
    "nacos.grpc_port": {
      label: "Nacos 2.x / 3.x gRPC Port",
      description: "Nacos 2.x / 3.x gRPC port (0 = auto HTTP port + 1000, e.g. 9848; -1 disables gRPC).",
    },
    "nacos.persist": {
      label: "Persist Hosted Config Files",
      description: "Persist hosted config files under DataDir/configs, revision history, namespaces, and persistent services across restarts and world snapshots.",
    },
    "nacos.max_history_per_config": {
      label: "Max Revisions per Config",
      description: "Maximum revision history entries retained per configuration item (5 - 1000).",
    },
    "nacos.heartbeat_timeout_ms": {
      label: "Heartbeat Timeout (ms)",
      description: "Milliseconds without heartbeat before an HTTP ephemeral instance is marked unhealthy.",
    },
    "nacos.ip_delete_timeout_ms": {
      label: "Instance Evict Timeout (ms)",
      description: "Milliseconds without heartbeat before an HTTP ephemeral instance is automatically deregistered.",
    },
  },
};
