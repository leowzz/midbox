# <img src="./docs/assets/logo.svg" alt="MidBox" width="32" height="32" valign="middle" /> MidBox

[简体中文](./README.md) | **English**

**A single-binary Go executable bundling 12 real wire-protocol middlewares and a unified web console — replace your local and CI Docker middleware stack with one binary.**

**15.8 MiB Single Binary (Zero CGO)** · **11 Embedded Pure-Go Engines + Managed Native PostgreSQL** · **Zero-Auth + Same-Port Auto TLS** · **Multi-Namespace Isolation** · **Agent-Friendly CLI**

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
  - **CI & Integration Testing**: No Docker service containers required, 10-15 ms cold start, direct connections from official SDKs and CLIs.
- **Deliberate Non-Goals**
  - **No Authentication or Security Isolation** (never expose to the public internet or use in production): All middlewares and the control plane accept client passwords, tokens, signatures, ACLs, and client certificates permissively per protocol.
  - **No Distributed Clustering or HA**: Built for single-node local/CI development; switch back to official components in production without code changes.
  - **No Long-Tail Bloat**: Focuses on the everyday 80% workload; unsupported commands return standard protocol error codes; the console only manages middlewares inside this process.

---

## Built-In Middlewares (12)

MidBox uses a dual-engine architecture: **11 in-process pure-Go engines** (zero external binaries, millisecond startup/shutdown) + **1 managed native kernel engine** (`postgres`, caching official binaries separately with instant CoW snapshots). All 12 engines support **automatic plaintext and SSL/TLS detection on the same port**.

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
| **RabbitMQ** (`rabbitmq`) | `:5672` | AMQP 0-9-1 (Exchange/Queue/QoS/DLX/Confirms/`amqps`) | `topology.json` + segmented WAL (`messages.wal`/`messages.snap`) | Queues / Exchanges / Publish |
| **NATS** (`nats`) | `:4222` | Core NATS + JetStream (Streams / Consumers / KV / in-place TLS) | Subject Trie + `history.jsonl` + `jetstream/` persistent streams | Live Stream / Subscriptions / Clients |
| **OTLP Telemetry** (`otlp`) | `:4318`<br>`:4317` | OTLP HTTP & gRPC + Prom Remote Write + Loki Push | Compact bounded ring storage + `traces`/`metrics`/`logs.jsonl` + self-monitoring | Traces Waterfall / Metrics / Logs |
| **PostgreSQL** (`postgres`) | `:5432` | PG Wire v3 (Managed native PG 16/17/18 + `SSLRequest` TLS) | Native PGDATA + APFS/reflink CoW instant snapshots & rollback | Browser / Query / Snapshots / Quick Start |

- **Capabilities & Compatibility**: See [**Compatibility Matrix (`docs/compatibility.md`)**](./docs/compatibility.md) (Chinese) for full command, operator, option, and unsupported-behavior details; see [**PostgreSQL Guide (`docs/postgres.md`)**](./docs/postgres.md) (Chinese) for managed native PG usage.
- **Roadmap**: MySQL (managed native binary + CoW snapshots), Vector DB / Qdrant (Embedded HNSW + snapshots).

---

## Core Design Principles

1. **Real Wire Protocols, Zero-Auth + Auto TLS**: Listens on official default ports with standard error codes; persists a local Dev Root CA at `<data_dir>/_tls/ca.crt` and dynamically signs certificates by SNI (or uses custom `tls_cert`/`tls_key`) so existing client credentials and TLS configs work untouched.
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
./dist/midbox serve --enable redis,postgres,s3,kafka,es,mongo,mqtt,smtp,webhook,rabbitmq,nats,otlp

# Start only the control plane and toggle middlewares manually from the Web UI
./dist/midbox serve --no-autostart

# List all compiled-in middlewares
./dist/midbox list
```

Connect directly to each default port with official SDKs and CLIs (`redis-cli`, `psql`/`pgx`/`psycopg`, `aws s3`/`minio-go`, `kcat`/`franz-go`, `mosquitto`/`paho`, `curl`/ES SDK, `mongosh`/Mongo Driver, `swaks`/`net/smtp`, `amqp091-go`/`pika`, `nats` CLI/`nats.go`, OpenTelemetry OTLP HTTP/gRPC SDKs, Prometheus, Promtail/Alloy).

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
./dist/midbox snapshot create postgres before-mig --desc "Seeded baseline"
./dist/midbox snapshot apply postgres before-mig    # Sub-second CoW rollback (auto-saves _last)
./dist/midbox runtime status postgres --version 18
./dist/midbox mail otp                              # Extract verification code from recent emails
./dist/midbox webhook target add local http://127.0.0.1:8080 --prefix /hooks --auto-forward
./dist/midbox webhook wait --path /hooks/orders     # Block until a matching HTTP/HTTPS callback arrives
./dist/midbox webhook replay last                   # Replay to mapped or default downstream target
./dist/midbox otlp traces --status error --json     # Inspect error traces and logs
./dist/midbox inspect kafka topics --ns default

# 5. Single-shot offline agent self-discovery & graceful shutdown
./dist/midbox describe --json
./dist/midbox describe webhook --json
./dist/midbox down --json
```

---

## Find a service in Overview

Choose a namespace and search by name, group, address or port. Start a service, copy its address or select the name to open its workbench. Clear filters before using bulk actions. Stop all lists the affected services and disables their automatic startup after confirmation. Open **Deployment checks** to see the requirements for each workload. Check the running receiver with [`midbox home status`](docs/home.md).

## Test notification retries in Webhook

Open **Webhook → Retry example** even when the service is stopped. When entering from a captured request, first confirm the lost acknowledgement hypothesis. The test uses synthetic events, a temporary Redis and an SMTP catcher. It leaves the selected namespace and its services untouched.

```bash
midbox plan --out retry.json
midbox run retry.json --strategy always --out before.json   # Expected failure, exit 3
midbox replay before.json --strategy dedupe --compare before.json --out after.json
```

The retry should generate one email instead of two. The control must still send one email per distinct event. See the [scenario guide](docs/scenarios.md#replay-a-notification-failure) for application tests, native Redis, MCP permissions and deployment limits.

## Run a small telemetry receiver independently

The same executable can run a bounded receiver for disposable local gauge aggregates. It has independent listeners, credentials, checkpoints and process lifetime. Existing development commands need no new configuration.

```sh
midbox home plan --config docs/home.example.json --json
midbox describe home --json
```

See [Home telemetry](docs/home.md#home-telemetry) for a working example, read-only agent access, recovery and operational limits.

## Project Layout

```text
cmd/midbox/                 CLI entry point, multi-instance discovery, shortcuts & offline self-discovery
internal/config/            Multi-namespace configuration model & atomic persistence (.midbox/midbox.json + .midbox/namespaces/*.json)
internal/core/              Control plane abstractions (Service / Inspector / Registry / Supervisor / AutoTLS / TelemetryHub)
internal/console/           Control plane REST API + embed.FS unified web console
internal/runtime/           Managed native runtime manager (PG 16/17/18 4-tier resolution, offline import & caching)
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
  ├── rabbitmq/             AMQP 0-9-1 / Exchange & Queue / QoS / DLX / Confirms / WAL
  ├── nats/                 Core NATS + JetStream (Streams / Consumers / KV) / in-place TLS
  ├── otlp/                 OTLP HTTP & gRPC / Prom Remote Write / Loki Push / bounded ring store / self-monitoring
  └── postgres/             Managed native PG 16/17/18 / pure-Go Wire v3 client / CoW snapshots
web/src/workbenches/        Lazy-loaded per-engine console workbenches (React 19 + TypeScript + Vite)
test/smoke/                 Zero-dependency end-to-end wire protocol smoke suite (control plane + AutoTLS + 12 engines)
docs/                       Compatibility matrix, benchmarks, PostgreSQL guide & smoke-testing spec
```

---

## Documentation

| Document | Summary |
| :--- | :--- |
| [**Compatibility Matrix (`docs/compatibility.md`)**](./docs/compatibility.md) | Engine-by-engine comparison with official components, protocol versions, options, workbenches, and unsupported-feature errors (Chinese) |
| [**Benchmarks (`docs/benchmarks.md`)**](./docs/benchmarks.md) | 15.8 MiB single-binary cold/warm startup, OS RSS measurements, microbenchmarks, wire-protocol load tests & sizing guide (Chinese) |
| [**PostgreSQL Runtime & Snapshots (`docs/postgres.md`)**](./docs/postgres.md) | PG 16/17/18 4-tier runtime resolution, offline import, CoW instant rollback & multi-namespace auto-port increment (Chinese) |
| [**Smoke Testing Spec (`docs/smoke-testing.md`)**](./docs/smoke-testing.md) | 4-layer verification gates, per-engine E2E coverage matrix & onboarding checklist for new engines (Chinese) |

---

## Verification & Benchmarks

```bash
make harness          # Full engineering gates: file size / arch boundaries / go vet / cross-compile / UI typecheck
make test-unit        # Offline Go unit tests (-race)
make smoke-embedded   # E2E smoke tests for all 11 pure-Go embedded engines (offline, < 10s)
make smoke-native     # Managed native PostgreSQL E2E smoke tests (enforces MIDBOX_REQUIRE_NATIVE_PG=1)
make smoke-svc SVC=Kafka  # Run smoke tests for a single middleware
make bench            # Run Go benchmarks across all 12 engines
```
