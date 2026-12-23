# <img src="./docs/assets/logo.svg" alt="MidBox" width="32" height="32" valign="middle" /> MidBox

[简体中文](./README.md) | **English**

[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-red.svg)](./LICENSE)

**A single-binary Go executable bundling 16 real wire-protocol middlewares and a unified web console — replace your local and CI Docker middleware stack with one binary.**

**Single Go Binary (Zero CGO)** · **13 Embedded Pure-Go Engines + 3 Managed Native Engines (PostgreSQL, MySQL & LiveKit)** · **Zero-Auth + Same-Port Auto TLS** · **Multi-Namespace & World Snapshots** · **Agent-Friendly CLI / MCP**

<p align="center">
  <img src="./docs/assets/screenshot-dashboard.webp" alt="MidBox Unified Console and Self-Monitoring Dashboard" width="100%" />
</p>

| Managed PostgreSQL Runtime & Data Browser | Redis Workbench & Quick Start |
| :---: | :---: |
| <img src="./docs/assets/screenshot-postgres.webp" alt="PostgreSQL Workbench" width="100%" /> | <img src="./docs/assets/screenshot-redis.webp" alt="Redis Workbench" width="100%" /> |

---

## Positioning & Boundaries

MidBox eliminates the friction of spinning up and maintaining a fleet of local infrastructure services before writing code, while keeping protocol compatibility and throughput close to the real components in a single process.

- **Designed For**
  - **Local & Intranet Development**: Replace an entire `docker-compose.yml` with one command; isolate ports and data directories per namespace; back up or migrate full state by copying a folder.
  - **Drop-In Dev Dependency Replacement**: Every middleware runs **zero-auth with automatic same-port plaintext/SSL/TLS detection** — just change `host:port` without altering application passwords, tokens, SigV4 credentials, or TLS settings.
  - **CI & Integration Testing**: No Docker service containers required, sub-second (approx. 318 ms) 13-engine cold start, direct connections from official SDKs and CLIs.
- **Deliberate Non-Goals**
  - **No Authentication or Security Isolation** (never expose to the public internet or use in production): All middlewares and the control plane accept client passwords, tokens, signatures, ACLs, and client certificates permissively per protocol.
  - **No Distributed Clustering or HA**: Built for single-node local/CI development; switch back to official components in production without code changes.
  - **No Long-Tail Bloat**: Focuses on the everyday 80% workload; unsupported commands return standard protocol error codes; the console only manages middlewares inside this process.

---

## Built-In Middlewares (16)

MidBox uses a dual-engine architecture: **13 in-process pure-Go engines** (zero external binaries, millisecond startup/shutdown) + **3 managed native kernel engines** (`postgres`, `mysql`, and `livekit`, caching official binaries separately on demand). 15 engines and the control plane support **automatic plaintext and SSL/TLS detection on the same port** (LiveKit serves local HTTP/WS signaling plus WebRTC ICE/TCP & UDP).

| Middleware | Default Port | Protocol & Core Capabilities | Storage & Persistence | Console Workbench |
| :--- | :--- | :--- | :--- | :--- |
| **Redis** (`redis`) | `:6379` | RESP2 / Inline / Pipeline / Lua 5.1 / Streams / PubSub | In-memory + SkipList ZSet + `appendonly.aof` (non-blocking rewrite) | Keys / Runtime / CLI |
| **Kafka** (`kafka`) | `:9092` | Kafka Wire (26 API keys / 5 codecs / permissive SASL) | Segmented sequential logs + 4 KiB sparse index + `offsets.json` | Topics & Stream / Consumer Groups |
| **Elasticsearch** (`es`) | `:9200` | ES 8.14 HTTP JSON (19 queries / 16 aggs / CJK & English tokenizer) | In-memory inverted index + BM25 + `wal.jsonl` / `snapshot.json` | Dev Console / Indices |
| **MongoDB** (`mongo`) | `:27017` | `OP_MSG` / `OP_QUERY` / `OP_COMPRESSED` + BSON (37 commands) | In-memory BSON + secondary hash/TTL indexes + binary WAL/Snapshot | Collections / Query & Pipeline |
| **S3 Storage** (`s3`) | `:9000` | S3 HTTP XML (permissive SigV4 / Multipart / Versioning) | Streaming local object files + per-bucket metadata log | Objects / Buckets |
| **MQTT Broker** (`mqtt`) | `:1883` | MQTT v3.1.1 & v5.0 (TCP / `mqtts` / WS `/mqtt` / `wss`) | Topic Trie + `retained.json` & `sessions.json` | Live Stream / Retained / Clients |
| **SMTP Mail Catcher** (`smtp`) | `:1025` | SMTP / ESMTP (permissive `AUTH` / implicit SMTPS / `STARTTLS`) | Atomic `.eml` files + `index.jsonl` | Inbox (HTML/Text/Attachments/OTP) / Send Test |
| **Webhook Catcher** (`webhook`) | `:9789` | HTTP / HTTPS (path rules / fault injection / auto-forwarding targets) | `bodies/*.bin` + `index.jsonl` + `rules.json` + `targets.json` | Requests / Targets / Rules / Replay |
| **LLM Replay Proxy** (`llmproxy`) | `:20490` | HTTP / HTTPS / WS / WSS (real-time SSE streaming passthrough / WS frame replay / credential redaction) | `cassettes/<sha256>.json` (canonical request hash) | Cassettes (3-column) / Hot Mode Switch / Quick Start |
| **RabbitMQ** (`rabbitmq`) | `:5672` | AMQP 0-9-1 (Exchange/Queue/QoS/DLX/Confirms/`amqps`) | `topology.json` + segmented WAL (`messages.wal`/`messages.snap`) | Queues / Exchanges / Publish |
| **NATS** (`nats`) | `:4222` | Core NATS + JetStream (Streams / Consumers / KV / in-place TLS) | Subject Trie + `history.jsonl` + `jetstream/` persistent streams | Live Stream / Subscriptions / Clients |
| **Nacos** (`nacos`) | `:8848`<br>`:9848` | Nacos 3.x / 2.x / 1.x HTTP v1/v2/v3 + gRPC Push & Fuzzy Watch + Service Discovery | Real hosted plaintext config files (`configs/`) + JSONL revision history | Configs (highlight/diff/rollback) / Services / Namespaces |
| **OTLP Telemetry** (`otlp`) | `:4318`<br>`:4317` | OTLP HTTP & gRPC + Prom Remote Write + Loki Push | Compact bounded ring storage + `traces`/`metrics`/`logs.jsonl` + self-monitoring | Traces Waterfall / Metrics / Logs |
| **PostgreSQL** (`postgres`) | `:5432` | PG Wire v3 (Managed native PG 16/17/18 + extensions + `SSLRequest` TLS) | Native PGDATA + APFS/reflink CoW instant snapshots & rollback | Browser / Query / Snapshots / Extensions / Quick Start |
| **MySQL** (`mysql`) | `:3306` | MySQL Wire v10 (Managed native MySQL 8.4 LTS / 8.0 / 5.7 + `SSLRequest` TLS) | Native InnoDB datadir + APFS/reflink CoW instant snapshots & rollback | Browser / Query / Snapshots / Quick Start |
| **LiveKit** (`livekit`) | `:7880`<br>`:7881`/`:7882` | Managed native LiveKit 1.x WebRTC SFU (HTTP/WS + ICE/TCP + UDP Mux + Twirp + JWT) | Managed native subprocess + generated `livekit.yaml` (`custom_yaml` merge) | Rooms / Participants / Token Mint / Quick Start |

- **Capabilities & Compatibility**: See [**Compatibility Matrix (`docs/compatibility.md`)**](./docs/compatibility.md) (Chinese) for full command, operator, option, and unsupported-behavior details; see [**PostgreSQL Guide (`docs/postgres.md`)**](./docs/postgres.md) and [**MySQL Guide (`docs/mysql.md`)**](./docs/mysql.md) (Chinese) for managed native database usage.
- **Roadmap**: Vector DB / Qdrant (Embedded HNSW + snapshots).

---

## Core Design Principles

1. **Real Wire Protocols, Zero-Auth + Auto TLS**: Listens on official default ports with standard error codes; persists a machine-wide Dev Root CA at `~/.midbox/tls/ca.crt` (installable into your OS trust store via `midbox tls trust`) and dynamically signs certificates by SNI (or uses custom `tls_cert`/`tls_key`) so existing client credentials and TLS configs work untouched.
2. **Single Binary, Zero CGO**: Compiled with `CGO_ENABLED=0` and only 4 pure-Go dependencies (`gopher-lua`, `klauspost/compress`, `lz4`, `xz`). The React web console is embedded via `embed.FS` with no Docker, JVM, or Python runtime required.
3. **Polyglot Embedded Storage**: Matches each middleware to the right lightweight storage model — in-memory data structures + compacted WAL/AOF for KV/document/search, segmented logs + sparse index for streams, local streaming files for object storage, bounded ring buffers for telemetry, and a managed native kernel + CoW snapshots for relational SQL.
4. **Unified Control Plane**: A pluggable `core.Registry` + `core.Supervisor` manages lifecycle, live config updates, port conflict checks, multi-namespace isolation, and self-monitoring across every engine.

---

## Quick Start

```bash
# Build the single binary (zero CGO, includes embedded React 19 web console)
make build

# Start the control plane (Web UI at http://127.0.0.1:20480, auto-starts enabled services)
./dist/midbox serve

# Enable specific middlewares immediately
./dist/midbox serve --enable redis,postgres,mysql,s3,kafka,es,mongo,mqtt,smtp,webhook,llmproxy,rabbitmq,nats,nacos,otlp,livekit

# Start only the control plane and toggle middlewares manually from the Web UI
./dist/midbox serve --no-autostart

# List all compiled-in middlewares
./dist/midbox list
```

Connect directly to each default port with official SDKs and CLIs (`redis-cli`, `psql`/`pgx`/`psycopg`, `aws s3`/`minio-go`, `kcat`/`franz-go`, `mosquitto`/`paho`, `curl`/ES SDK, `mongosh`/Mongo Driver, `swaks`/`net/smtp`, `amqp091-go`/`pika`, `nats` CLI/`nats.go`, `nacos-client`/Spring Cloud Alibaba, `livekit-client`/`livekit-agents`, OpenTelemetry OTLP HTTP/gRPC SDKs, Prometheus, Promtail/Alloy).

---

## CLI & Agent Automation

`midbox` provides a complete control-plane CLI built for shell scripts, CI pipelines, and AI agents:

- **Machine-Readable**: Every control-plane command supports `--json` (clean JSON on stdout, `{"error":"..."}` on stderr) with deterministic exit codes (`0` success, `1` runtime/health failure, `2` usage error).
- **Multi-Instance & Multi-Namespace**: Supports `--addr` (`MIDBOX_ADDR`), `--instance`/`-i`/`--pid` (`MIDBOX_INSTANCE`), `--ns`/`--project` (`MIDBOX_NS`), and leading-PID targeting (e.g. `midbox 28390 mail otp`).

```bash
# 1. Start detached daemon (idempotent) and wait for readiness
./dist/midbox up --enable redis,smtp,webhook,otlp --json
./dist/midbox health --wait 10s --services redis,smtp,webhook,otlp

# 2. Discover and manage multiple instances (pass PID / dir / addr without -i)
./dist/midbox ps -a                                 # List all running instances on this host
./dist/midbox env 28390 --format export             # Export connection env vars for a specific instance
./dist/midbox 28390 start redis                     # Target an instance directly with a leading PID
./dist/midbox down 28390                            # Gracefully stop an instance (--all stops every instance)

# 3. Environment injection, namespaces, and configuration
eval "$(./dist/midbox env --format export)"
./dist/midbox config set redis --port 6380 --set databases=8
./dist/midbox ns create ci-e2e --enable redis,smtp --activate
./dist/midbox seed all --json

# 4. Everyday shortcuts & generic Inspector
./dist/midbox redis SET session:agent "ready"
./dist/midbox pg "SELECT id, email FROM users LIMIT 5"
./dist/midbox mysql "SELECT id, email FROM users LIMIT 5"
./dist/midbox snapshot create postgres before-mig --desc "Seeded baseline"
./dist/midbox snapshot apply postgres before-mig    # Sub-second CoW rollback (auto-saves _last)
./dist/midbox runtime status postgres --version 18
./dist/midbox runtime status mysql --version 8.4
./dist/midbox runtime status livekit --version 1
./dist/midbox tls trust                             # Install machine-wide ~/.midbox/tls/ca.crt into OS trust store
./dist/midbox mail otp                              # Extract verification code from recent emails
./dist/midbox webhook target add --name local --url http://127.0.0.1:8080 --path /hooks --auto-forward
./dist/midbox webhook wait --path /hooks/orders     # Block until a matching HTTP/HTTPS callback arrives
./dist/midbox webhook replay last                   # Replay to mapped or default downstream target
./dist/midbox config set llmproxy --set upstream_url=https://api.openai.com --set mode=auto --enable
./dist/midbox inspect llmproxy set_mode --param mode=replay  # Hot-switch to offline cassette replay
./dist/midbox inspect nacos configs --param namespace=public # Browse hosted config files
./dist/midbox inspect livekit token.mint --param room=voice-lobby --param identity=dev-user
./dist/midbox otlp traces --status error --json     # Inspect error traces and logs
./dist/midbox inspect kafka topics --ns default

# 5. World snapshots / Diff / Declarative profiles / Built-in MCP & graceful shutdown
./dist/midbox apply --manifest midbox.yaml
./dist/midbox snapshot create world baseline --json
./dist/midbox diff baseline active --json
./dist/midbox mcp                                   # Run built-in stdio MCP server for AI coding agents
./dist/midbox describe --json
./dist/midbox down --json
```

---

## Project Layout

```text
cmd/midbox/                 CLI entry point, multi-instance discovery, shortcuts & offline self-discovery
internal/config/            Multi-namespace configuration model & atomic persistence (.midbox/midbox.json + .midbox/namespaces/*.json)
internal/core/              Control plane abstractions (Service / Inspector / Registry / Supervisor / AutoTLS / TelemetryHub)
internal/console/           Control plane REST API + embed.FS unified web console
internal/runtime/           Managed native runtime manager (PG 16/17/18 + extensions, MySQL 8.4/8.0/5.7 & LiveKit 1.x 4-tier resolution, offline import & caching)
internal/snapshot/          Cross-platform CoW directory snapshot & atomic rollback engine (APFS / Linux reflink / fallback copy)
internal/services/
  ├── redis/                RESP2 / SkipList ZSet / Bitmaps / Streams / Lua 5.1 / AOF
  ├── kafka/                Kafka Wire (26 APIs) / 5 compression codecs / segmented log / consumer groups
  ├── es/                   ES 8.14 HTTP JSON / inverted index / BM25 / CJK tokenizer / WAL
  ├── mongo/                OP_MSG & OP_COMPRESSED / BSON / 21 aggregation stages / TTL index
  ├── s3/                   S3 HTTP XML / permissive SigV4 / Multipart / Versioning / Tagging
  ├── mqtt/                 MQTT v3.1.1 & v5.0 / TCP & WS / Topic Trie / persistent sessions
  ├── smtp/                 SMTP & ESMTP / implicit SMTPS & STARTTLS / MIME / OTP extraction
  ├── webhook/              HTTP & HTTPS capture / path rules & fault injection / auto-forwarding targets / Replay
  ├── llmproxy/             Real-time HTTP/SSE streaming passthrough + WS/WSS frame record/replay + credential redaction
  ├── rabbitmq/             AMQP 0-9-1 / Exchange & Queue / QoS / DLX / Confirms / WAL
  ├── nats/                 Core NATS + JetStream (Streams / Consumers / KV) / in-place TLS
  ├── nacos/                Nacos 3.x / 2.x / 1.x HTTP v1-v3 + gRPC Fuzzy Watch + real hosted config files
  ├── otlp/                 OTLP HTTP & gRPC / Prom Remote Write / Loki Push / bounded ring store / self-monitoring
  ├── postgres/             Managed native PG 16/17/18 / pure-Go Wire v3 client / extensions / CoW snapshots
  ├── mysql/                Managed native MySQL 8.4/8.0/5.7 / pure-Go Wire v10 client / CoW snapshots
  └── livekit/              Managed native LiveKit 1.x WebRTC SFU / Twirp RoomService / HS256 JWT minting
web/src/workbenches/        Lazy-loaded per-engine console workbenches (React 19 + TypeScript + Vite)
test/smoke/                 Zero-dependency end-to-end wire protocol smoke suite (control plane + AutoTLS + 16 engines)
docs/                       Compatibility matrix, benchmarks, PostgreSQL / MySQL guides & smoke-testing spec
```

---

## Documentation

| Document | Summary |
| :--- | :--- |
| [**Compatibility Matrix (`docs/compatibility.md`)**](./docs/compatibility.md) | Engine-by-engine comparison across all 16 middlewares: protocol versions, options, workbenches, and unsupported-feature errors (Chinese) |
| [**Benchmarks (`docs/benchmarks.md`)**](./docs/benchmarks.md) | Single-binary footprint, cold/warm startup, OS RSS measurements, 16-engine microbenchmarks, wire-protocol load tests & sizing guide (Chinese) |
| [**PostgreSQL Runtime & Snapshots (`docs/postgres.md`)**](./docs/postgres.md) | PG 16/17/18 4-tier runtime resolution, offline import, CoW instant rollback & multi-namespace auto-port increment (Chinese) |
| [**MySQL Runtime & Snapshots (`docs/mysql.md`)**](./docs/mysql.md) | MySQL 8.4 LTS / 8.0 / 5.7 4-tier runtime resolution, offline import, CoW instant rollback & same-port auto TLS (Chinese) |
| [**Smoke Testing Spec (`docs/smoke-testing.md`)**](./docs/smoke-testing.md) | 4-layer verification gates, per-engine E2E coverage matrix & onboarding checklist for new engines (Chinese) |

---

## Verification & Benchmarks

```bash
make harness          # Full engineering gates: version / file size / arch / service-completeness / go vet / cross-compile / UI typecheck
make test-unit        # Offline Go unit tests (-race)
make smoke-embedded   # E2E smoke tests for all 13 pure-Go embedded engines (offline, < 10s)
make smoke-native     # Managed native PostgreSQL, MySQL & LiveKit E2E smoke tests
make smoke-svc SVC=Kafka  # Run smoke tests for a single middleware
make bench            # Run Go benchmarks across all 16 engines
```

---

## License

This project is licensed under the **MIT + NO CLAUDE License (`MITNC-1.0`, SPDX: `LicenseRef-MITNC-1.0`)**. See [`LICENSE`](./LICENSE) for the full text.
