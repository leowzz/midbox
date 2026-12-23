package main

import (
	"errors"
	"flag"
	"fmt"
	"strings"

	"github.com/leo/midbox/internal/core"
)

type cliCommandDesc struct {
	Name    string   `json:"name"`
	Aliases []string `json:"aliases,omitempty"`
	Usage   string   `json:"usage"`
	Summary string   `json:"summary"`
	Flags   []string `json:"flags,omitempty"`
}

type inspectActionDesc struct {
	Action  string   `json:"action"`
	Params  []string `json:"params,omitempty"`
	Summary string   `json:"summary"`
}

type serviceDescription struct {
	core.ServiceMeta
	EnvVars        []string            `json:"env_vars"`
	SeedAction     string              `json:"seed_action"`
	Shortcuts      []string            `json:"shortcuts,omitempty"`
	InspectActions []inspectActionDesc `json:"inspect_actions"`
}

type fullDescription struct {
	Name      string               `json:"name"`
	Version   string               `json:"version"`
	EnvVars   map[string]string    `json:"env_vars"`
	ExitCodes map[string]string    `json:"exit_codes"`
	Commands  []cliCommandDesc     `json:"commands"`
	Services  []serviceDescription `json:"services"`
}

func cmdDescribe(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("describe", flag.ContinueOnError)
	jsonOut := fs.Bool("json", false, "Emit structured JSON for Agent self-discovery")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox describe [service] [--json]

Offline self-discovery command for humans and AI Agents.
Outputs CLI commands, environment variables, registered middlewares, options, and Inspector actions.

Flags:
  --json  Emit machine-readable JSON
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 1 {
		return usageError("usage: midbox describe [service] [--json]")
	}

	desc := buildFullDescription()
	if len(pos) == 1 {
		target := strings.ToLower(strings.TrimSpace(pos[0]))
		for _, s := range desc.Services {
			if s.Type == target {
				if *jsonOut {
					return writePrettyJSON(streams.out, s)
				}
				printServiceDescriptionText(streams, s)
				return nil
			}
		}
		var avail []string
		for _, s := range desc.Services {
			avail = append(avail, s.Type)
		}
		return usageError("unknown service %q (available: %s)", pos[0], strings.Join(avail, ", "))
	}

	if *jsonOut {
		return writePrettyJSON(streams.out, desc)
	}
	printFullDescriptionText(streams, desc)
	return nil
}

func buildFullDescription() fullDescription {
	reg := buildRegistry()
	metas := reg.List()
	svcs := make([]serviceDescription, 0, len(metas))
	for _, m := range metas {
		svcs = append(svcs, serviceDescription{
			ServiceMeta:    m,
			EnvVars:        serviceEnvVarNames(m.Type),
			SeedAction:     seedActionForService(m.Type),
			Shortcuts:      serviceShortcuts(m.Type),
			InspectActions: serviceInspectActions(m.Type),
		})
	}

	return fullDescription{
		Name:    "midbox",
		Version: version,
		EnvVars: map[string]string{
			"MIDBOX_ADDR":         "Control plane address or URL (overridden by --addr)",
			"MIDBOX_INSTANCE":     "Target MidBox instance selector: PID, workdir, basename, or addr (overridden by -i / --instance / --pid)",
			"MIDBOX_REGISTRY_DIR": "Override global per-user instance registry directory (default: user cache dir)",
			"MIDBOX_NS":           "Target namespace (overridden by --ns / --project)",
			"MIDBOX_HOME":         "Workspace state directory for midbox.json, namespaces/, and data/ (default: ./.midbox)",
			"MIDBOX_CONFIG":       "Path to midbox.json (overridden by --config; default: ./.midbox/midbox.json)",
			"MIDBOX_RUNTIME_DIR":  "Override local managed runtime cache directory (default: ~/.midbox/runtimes)",
			"MIDBOX_TLS_DIR":      "Override global Dev Root CA directory (default: ~/.midbox/tls)",
		},
		ExitCodes: map[string]string{
			"0": "success",
			"1": "runtime, API, or unhealthy error",
			"2": "usage or argument error",
		},
		Commands: []cliCommandDesc{
			{Name: "serve", Usage: "midbox serve [--config ...] [--addr ...] [--data ...] [--ns ...] [--enable a,b] [--no-autostart] [--debug]", Summary: "Run MidBox control plane in the foreground"},
			{Name: "up", Usage: "midbox up [--enable a,b] [--ns ...] [--addr ...] [--ephemeral] [--owner-pid <pid>] [--manifest <path>] [--profile <name>] [--wait 10s] [--json]", Summary: "Start MidBox as a background daemon and wait until healthy (idempotent unless --ephemeral)"},
			{Name: "down", Usage: "midbox down [target...] [-i <sel>|--pid <pid>|--addr <addr>|-a|--all] [--pid-file ...] [--config ...] [--data ...] [--timeout 10s] [--force] [--json]", Summary: "Gracefully stop the local MidBox daemon, one or more positional targets, a targeted instance (-i/--pid/--addr), or all instances (--all)"},
			{Name: "status", Aliases: []string{"ps"}, Usage: "midbox status [target] [-a|--all] [-i <sel>|--pid <pid>] [--ns ...] [--addr ...] [--json]", Summary: "Show control plane overview and service states (optionally for [target]), or list all running MidBox instances (-a/--all)"},
			{Name: "health", Usage: "midbox health [target] [--wait 10s] [--services redis,smtp] [--ns ...] [--json]", Summary: "Check or wait for control plane and middleware readiness (optionally for [target])"},
			{Name: "env", Usage: "midbox env [target] [--format dotenv|export|json] [--render <tmpl> [--out <file>]] [--services a,b] [--all] [--ns ...]", Summary: "Emit connection string environment variables or render a config template"},
			{Name: "start", Usage: "midbox start <svc|all|--enabled> [svc2 ...] [--ns ...] [--json]", Summary: "Start one or more middlewares, all, or only enabled services in a namespace"},
			{Name: "stop", Usage: "midbox stop <svc|all> [svc2 ...] [--ns ...] [--json]", Summary: "Stop one or more middlewares (or all)"},
			{Name: "restart", Usage: "midbox restart <svc|all> [svc2 ...] [--ns ...] [--json]", Summary: "Restart one or more middlewares (or all running)"},
			{Name: "config", Usage: "midbox config <get|set> <svc> [--host ...] [--port ...] [--set k=v ...] [--enable|--disable] [--json]", Summary: "Read or update middleware configuration and enabled state"},
			{Name: "ns", Aliases: []string{"project"}, Usage: "midbox ns <list|create|use|fork|mount|unmount|mounts|delete> [args] [--json]", Summary: "Manage isolated namespaces (projects), mounted dirs, and instant CoW forks"},
			{Name: "apply", Usage: "midbox apply [--manifest <path>] [--profile <name>] [--ns ...] [--skip-init] [--wait 30s] [--json]", Summary: "Reconcile a namespace declaratively from midbox.yaml"},
			{Name: "inspect", Usage: "midbox inspect <svc> <action> [--param k=v ...] [--data '<json>'|'-'] [--ns ...]", Summary: "Invoke any middleware Inspector action and return JSON"},
			{Name: "seed", Usage: "midbox seed <svc|all> [svc2 ...] [--ns ...] [--json]", Summary: "Seed demo data into running middlewares"},
			{Name: "redis", Usage: "midbox redis [--db N] [--ns ...] [--json] <CMD> [ARGS...]", Summary: "Run a Redis command via Inspector"},
			{Name: "pg", Usage: "midbox pg [--db <name>] [--limit N] [--ns ...] [--json] <SQL...>", Summary: "Execute SQL against PostgreSQL via Inspector"},
			{Name: "mysql", Usage: "midbox mysql [--db <name>] [--limit N] [--ns ...] [--json] <SQL...>", Summary: "Execute SQL against MySQL via Inspector"},
			{Name: "snapshot", Usage: "midbox snapshot <list|create|apply|delete|export|import> [service|world] [name] [--world] [--out|--from <file>] [--ns ...] [--json]", Summary: "Manage CoW service snapshots, world snapshots, and portable export/import archives"},
			{Name: "diff", Usage: "midbox diff <from-snap> [to-snap|active] | --canary c1,c2 [--assert-zero] [--ns ...] [--json]", Summary: "Compute structured world-state diff or scan all stores for canary tokens"},
			{Name: "canary", Usage: "midbox canary <c1> [c2 ...] [--assert-zero] [--limit N] [--ns ...] [--json]", Summary: "Cross-store canary zero-hit verification probe"},
			{Name: "bundle", Usage: "midbox bundle export --out <file.tar.gz> [--baseline <snap>] [--canaries c1,c2] [--include-snapshot <name>] [--ns ...] [--json]", Summary: "Export forensic debug bundle with OTLP, webhooks, diff, and snapshots"},
			{Name: "mcp", Usage: "midbox mcp [--addr <addr>] [--ns <name>] [--timeout 30s]", Summary: "Run built-in stdio JSON-RPC 2.0 MCP server for AI coding agents"},
			{Name: "proxy", Usage: "midbox proxy --dir <cassettes> [--upstream <url>] [--addr 127.0.0.1:20490] [--mode auto|record|replay]", Summary: "Deterministic HTTP/LLM record-and-replay proxy for offline evals"},
			{Name: "runtime", Usage: "midbox runtime <list|status|install|import|remove|compact|ext> [postgres|mysql|livekit] [--version <ver>] [--from <archive>] [--cache-dir <dir>] [--json]", Summary: "Manage local managed native runtimes and extension overlays offline"},
			{Name: "tls", Usage: "midbox tls <trust|untrust|status|ca> [--system] [--tls-dir <dir>] [--cert <path>] [--pem] [--json]", Summary: "Install, remove, or inspect MidBox machine-wide Dev Root CA (~/.midbox/tls/ca.crt) in the OS certificate store"},
			{Name: "mail", Usage: "midbox mail [list|get <id>|otp|send|clear] [--ns ...] [--json]", Summary: "Inspect caught SMTP emails and extract OTP codes"},
			{Name: "webhook", Usage: "midbox webhook [list|get <id>|wait|replay <id|last>|send|target|rule|clear] [--ns ...] [--json]", Summary: "Inspect caught HTTP webhooks, wait for callbacks, replay to targets, and manage rules"},
			{Name: "otlp", Usage: "midbox otlp [summary|traces|trace <id>|metrics|logs|clear] [--ns ...] [--json]", Summary: "Query OpenTelemetry traces, metrics, and logs"},
			{Name: "list", Usage: "midbox list [--json]", Summary: "List compiled-in middleware catalog (offline)"},
			{Name: "describe", Usage: "midbox describe [service] [--json]", Summary: "Self-discovery metadata for CLI commands, services, options, and actions"},
			{Name: "version", Aliases: []string{"--version", "-v"}, Usage: "midbox version [--json]", Summary: "Print MidBox binary version and build metadata"},
		},
		Services: svcs,
	}
}

func serviceEnvVarNames(svc string) []string {
	switch svc {
	case "redis":
		return []string{"REDIS_URL", "REDIS_HOST", "REDIS_PORT"}
	case "s3":
		return []string{"S3_ENDPOINT", "AWS_ENDPOINT_URL", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION"}
	case "kafka":
		return []string{"KAFKA_BROKERS"}
	case "es":
		return []string{"ELASTICSEARCH_URL"}
	case "mongo":
		return []string{"MONGODB_URI"}
	case "mqtt":
		return []string{"MQTT_URL", "MQTT_WS_URL"}
	case "smtp":
		return []string{"SMTP_HOST", "SMTP_PORT", "SMTP_URL"}
	case "webhook":
		return []string{"WEBHOOK_HOST", "WEBHOOK_PORT", "WEBHOOK_URL"}
	case "llmproxy":
		return []string{"LLMPROXY_HOST", "LLMPROXY_PORT", "LLMPROXY_URL", "LLMPROXY_OPENAI_BASE_URL"}
	case "livekit":
		return []string{"LIVEKIT_HOST", "LIVEKIT_PORT", "LIVEKIT_URL", "LIVEKIT_HTTP_URL", "LIVEKIT_API_KEY", "LIVEKIT_API_SECRET", "LIVEKIT_RTC_TCP_PORT", "LIVEKIT_RTC_UDP_PORT"}
	case "rabbitmq":
		return []string{"AMQP_URL", "RABBITMQ_URL"}
	case "nats":
		return []string{"NATS_URL"}
	case "nacos":
		return []string{"NACOS_HOST", "NACOS_PORT", "NACOS_SERVER_ADDR", "NACOS_URL", "NACOS_NAMESPACE", "NACOS_GRPC_PORT"}
	case "otlp":
		return []string{"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_PROTOCOL"}
	case "postgres":
		return []string{"POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB", "POSTGRES_URL", "POSTGRES_ASYNC_URL", "DATABASE_URL"}
	case "mysql":
		return []string{"MYSQL_HOST", "MYSQL_PORT", "MYSQL_USER", "MYSQL_PASSWORD", "MYSQL_DATABASE", "MYSQL_URL", "MYSQL_DSN"}
	default:
		return nil
	}
}

func serviceShortcuts(svc string) []string {
	switch svc {
	case "redis":
		return []string{"midbox redis [--db N] <CMD> [ARGS...]"}
	case "smtp":
		return []string{"midbox mail [list|get <id>|otp|send|clear]"}
	case "webhook":
		return []string{"midbox webhook [list|get <id>|wait|replay <id|last>|send|target|rule|clear]"}
	case "llmproxy":
		return []string{"midbox inspect llmproxy <overview|cassettes|get|set_mode|send_test|seed_demo|clear>"}
	case "livekit":
		return []string{
			"midbox inspect livekit <overview|rooms|room.create|room.delete|participants|token.mint|runtime.status|seed_demo>",
			"midbox runtime <list|status|install|import|remove> livekit [--version 1]",
		}
	case "nacos":
		return []string{
			"midbox inspect nacos <overview|namespaces|configs|config.get|config.publish|config.history|config.rollback|services|instance.register|seed_demo>",
		}
	case "otlp":
		return []string{"midbox otlp [summary|traces|trace <id>|metrics|logs|clear]"}
	case "postgres":
		return []string{
			"midbox pg [--db <name>] [--limit N] <SQL...>",
			"midbox snapshot <list|create|apply|delete> postgres [name]",
			"midbox runtime <list|status|install|import|remove> postgres [--version 18]",
		}
	case "mysql":
		return []string{
			"midbox mysql [--db <name>] [--limit N] <SQL...>",
			"midbox snapshot <list|create|apply|delete> mysql [name]",
			"midbox runtime <list|status|install|import|remove> mysql [--version 8.4]",
		}
	default:
		return nil
	}
}

func serviceInspectActions(svc string) []inspectActionDesc {
	switch svc {
	case "redis":
		return []inspectActionDesc{
			{Action: "keys", Params: []string{"db", "pattern", "limit"}, Summary: "Browse keys matching pattern"},
			{Action: "get", Params: []string{"db", "key"}, Summary: "Inspect key type, TTL, and value"},
			{Action: "set", Params: []string{"db", "key", "value", "ttl"}, Summary: "Set a string key"},
			{Action: "del", Params: []string{"db", "key"}, Summary: "Delete a key"},
			{Action: "exec", Params: []string{"db", "command"}, Summary: "Execute any inline Redis command"},
			{Action: "rewrite", Summary: "Compact appendonly.aof"},
			{Action: "demo", Summary: "Seed demo keys"},
		}
	case "s3":
		return []inspectActionDesc{
			{Action: "overview", Summary: "Storage summary"},
			{Action: "buckets", Summary: "List buckets"},
			{Action: "create_bucket", Params: []string{"bucket"}, Summary: "Create bucket"},
			{Action: "delete_bucket", Params: []string{"bucket"}, Summary: "Delete bucket"},
			{Action: "list_objects", Params: []string{"bucket", "prefix", "limit"}, Summary: "List objects in bucket"},
			{Action: "get_object", Params: []string{"bucket", "key"}, Summary: "Read object content/metadata"},
			{Action: "put_object", Params: []string{"bucket", "key", "body", "body_base64", "content_type"}, Summary: "Upload object"},
			{Action: "delete_object", Params: []string{"bucket", "key"}, Summary: "Delete object"},
			{Action: "presign", Params: []string{"bucket", "key", "method", "expires_seconds"}, Summary: "Generate presigned URL"},
			{Action: "seed_demo", Summary: "Seed demo buckets and objects"},
		}
	case "kafka":
		return []inspectActionDesc{
			{Action: "overview", Summary: "Broker and partition overview"},
			{Action: "topics", Summary: "List topics"},
			{Action: "create_topic", Params: []string{"name", "partitions"}, Summary: "Create topic"},
			{Action: "delete_topic", Params: []string{"name"}, Summary: "Delete topic"},
			{Action: "messages", Params: []string{"topic", "partition", "seek", "offset", "limit"}, Summary: "Browse topic messages"},
			{Action: "produce", Params: []string{"topic", "key", "value", "partition"}, Summary: "Produce message"},
			{Action: "groups", Summary: "List consumer groups"},
			{Action: "group_offsets", Params: []string{"group_id"}, Summary: "Inspect consumer group offsets"},
			{Action: "reset_offset", Params: []string{"group_id", "topic", "partition", "mode", "offset"}, Summary: "Reset consumer group offset"},
			{Action: "seed_demo", Summary: "Seed demo topics and messages"},
		}
	case "es":
		return []inspectActionDesc{
			{Action: "overview", Summary: "Cluster overview"},
			{Action: "indices", Summary: "List indices"},
			{Action: "create_index", Params: []string{"index", "mappings"}, Summary: "Create index"},
			{Action: "delete_index", Params: []string{"index"}, Summary: "Delete index"},
			{Action: "index_doc", Params: []string{"index", "id", "doc"}, Summary: "Index a document"},
			{Action: "delete_doc", Params: []string{"index", "id"}, Summary: "Delete a document"},
			{Action: "search", Params: []string{"index", "query", "size"}, Summary: "Search documents"},
			{Action: "request", Params: []string{"method", "path", "body"}, Summary: "Run raw ES HTTP request"},
			{Action: "seed_demo", Summary: "Seed demo indices and docs"},
		}
	case "mongo":
		return []inspectActionDesc{
			{Action: "overview", Summary: "MongoDB stats"},
			{Action: "databases", Summary: "List databases"},
			{Action: "collections", Params: []string{"db"}, Summary: "List collections"},
			{Action: "find", Params: []string{"db", "collection", "filter", "limit"}, Summary: "Query documents"},
			{Action: "insert_doc", Params: []string{"db", "collection", "document"}, Summary: "Insert document"},
			{Action: "update_doc", Params: []string{"db", "collection", "filter", "update"}, Summary: "Update document"},
			{Action: "delete_doc", Params: []string{"db", "collection", "filter"}, Summary: "Delete document"},
			{Action: "aggregate", Params: []string{"db", "collection", "pipeline"}, Summary: "Run aggregation pipeline"},
			{Action: "indexes", Params: []string{"db", "collection"}, Summary: "List indexes"},
			{Action: "seed_demo", Summary: "Seed demo collections and documents"},
		}
	case "mqtt":
		return []inspectActionDesc{
			{Action: "overview", Summary: "Broker overview"},
			{Action: "messages", Params: []string{"topic_filter", "limit"}, Summary: "Recent live messages"},
			{Action: "publish", Params: []string{"topic", "payload", "qos", "retain"}, Summary: "Publish MQTT message"},
			{Action: "retained", Params: []string{"filter"}, Summary: "List retained messages"},
			{Action: "delete_retained", Params: []string{"topic"}, Summary: "Delete retained message"},
			{Action: "clients", Summary: "List connected clients"},
			{Action: "topics", Summary: "List active topics"},
			{Action: "seed_demo", Summary: "Seed demo topics and retained messages"},
		}
	case "smtp":
		return []inspectActionDesc{
			{Action: "messages", Params: []string{"q", "limit", "offset"}, Summary: "List caught emails (newest first)"},
			{Action: "get", Params: []string{"id"}, Summary: "Get full parsed email + raw EML"},
			{Action: "attachment", Params: []string{"id", "index"}, Summary: "Download decoded attachment (base64)"},
			{Action: "send_test", Params: []string{"from", "to", "subject", "text", "html"}, Summary: "Inject a test email"},
			{Action: "mark_read", Params: []string{"id", "read"}, Summary: "Mark email read/unread"},
			{Action: "delete", Params: []string{"id"}, Summary: "Delete one email"},
			{Action: "clear", Summary: "Delete all caught emails"},
			{Action: "stats", Summary: "Inbox counters and config"},
			{Action: "seed_demo", Summary: "Seed demo emails including OTP samples"},
		}
	case "webhook":
		return []inspectActionDesc{
			{Action: "requests", Params: []string{"q", "method", "path", "status", "rule_id", "limit", "offset"}, Summary: "List captured webhook requests (newest first)"},
			{Action: "get", Params: []string{"id"}, Summary: "Get full request headers, query, body, response, and replays"},
			{Action: "wait", Params: []string{"path", "method", "q", "since_id", "timeout_ms"}, Summary: "Block until a matching webhook request arrives"},
			{Action: "replay", Params: []string{"id", "target", "target_id", "target_url", "method", "headers", "body"}, Summary: "Replay a captured request (or 'last') to auto-mapped/named target or URL"},
			{Action: "targets", Summary: "List saved destination targets and path mappings"},
			{Action: "save_target", Params: []string{"id", "name", "base_url", "path_prefix", "strip_prefix", "rewrite_prefix", "headers", "is_default", "auto_forward"}, Summary: "Create or update a persisted destination target"},
			{Action: "delete_target", Params: []string{"id"}, Summary: "Delete a saved target by ID or name"},
			{Action: "set_default_target", Params: []string{"id"}, Summary: "Set the global default replay target"},
			{Action: "send_test", Params: []string{"method", "path", "content_type", "headers", "body"}, Summary: "Send a real test HTTP request to the local Webhook Catcher"},
			{Action: "rules", Summary: "List configured response/fault-injection rules"},
			{Action: "save_rule", Params: []string{"id", "name", "enabled", "method", "path_pattern", "match_type", "status_code", "body", "delay_ms", "fail_first_n", "fail_status", "echo_field", "forward_url", "secret", "sig_scheme"}, Summary: "Create or update a webhook response rule"},
			{Action: "delete_rule", Params: []string{"id"}, Summary: "Delete a response rule"},
			{Action: "reset_rule", Params: []string{"id"}, Summary: "Reset rule hit counter(s)"},
			{Action: "verify_signature", Params: []string{"id", "secret", "scheme"}, Summary: "Verify a captured request signature against a secret"},
			{Action: "delete", Params: []string{"id"}, Summary: "Delete one captured request"},
			{Action: "clear", Summary: "Delete all captured requests"},
			{Action: "stats", Summary: "Request/rule counters and active config"},
			{Action: "seed_demo", Summary: "Seed demo webhook rules and sample callbacks"},
		}
	case "llmproxy":
		return []inspectActionDesc{
			{Action: "overview", Summary: "Proxy mode, upstream URL, hit/miss counters, and storage metrics"},
			{Action: "cassettes", Params: []string{"q", "method", "status", "limit"}, Summary: "List recorded HTTP/LLM cassettes (newest first)"},
			{Action: "get", Params: []string{"key"}, Summary: "Inspect full redacted request and decoded response payload"},
			{Action: "set_mode", Params: []string{"mode"}, Summary: "Hot-switch proxy mode (auto | record | replay)"},
			{Action: "set_upstream", Params: []string{"upstream_url"}, Summary: "Update upstream gateway URL at runtime"},
			{Action: "send_test", Params: []string{"method", "path", "headers", "body"}, Summary: "Send a test HTTP/LLM request through the proxy"},
			{Action: "delete", Params: []string{"key"}, Summary: "Delete one cassette by SHA-256 key"},
			{Action: "clear", Summary: "Delete all cassettes and reset hit/miss counters"},
			{Action: "seed_demo", Summary: "Seed sample OpenAI/SSE redacted cassettes for offline replay"},
		}
	case "livekit":
		return []inspectActionDesc{
			{Action: "overview", Summary: "LiveKit version, runtime source, WS/HTTP/RTC ports, API keys, and active room counts"},
			{Action: "rooms", Params: []string{"name"}, Summary: "List active LiveKit rooms via Twirp RoomService"},
			{Action: "room.create", Params: []string{"name", "empty_timeout", "max_participants", "metadata"}, Summary: "Create a LiveKit room"},
			{Action: "room.delete", Params: []string{"room"}, Summary: "Delete an active LiveKit room"},
			{Action: "participants", Params: []string{"room"}, Summary: "List participants currently in a room"},
			{Action: "participant.remove", Params: []string{"room", "identity"}, Summary: "Disconnect and remove a participant from a room"},
			{Action: "token.mint", Params: []string{"room", "identity", "name", "ttl_sec", "can_publish", "can_subscribe", "can_publish_data", "room_admin"}, Summary: "Mint a signed HS256 LiveKit participant access JWT"},
			{Action: "runtime.status", Summary: "Show resolved and cached managed LiveKit runtimes (online or offline)"},
			{Action: "seed_demo", Summary: "Create sample voice-lobby and agent-debug rooms"},
		}
	case "nacos":
		return []inspectActionDesc{
			{Action: "overview", Summary: "Nacos HTTP/gRPC ports, hosted configs dir, and namespace/config/service counts"},
			{Action: "namespaces", Summary: "List namespaces with config and service counts"},
			{Action: "namespace.create", Params: []string{"namespace", "name", "desc"}, Summary: "Create a custom namespace"},
			{Action: "namespace.update", Params: []string{"namespace", "name", "desc"}, Summary: "Update namespace metadata"},
			{Action: "namespace.delete", Params: []string{"namespace"}, Summary: "Delete a custom namespace and its configs"},
			{Action: "configs", Params: []string{"namespace", "group", "q", "limit", "offset"}, Summary: "List hosted configuration files"},
			{Action: "config.get", Params: []string{"namespace", "group", "data_id"}, Summary: "Read hosted config content, on-disk path, MD5, and recent history"},
			{Action: "config.publish", Params: []string{"namespace", "group", "data_id", "content", "type", "desc", "app_name", "tags"}, Summary: "Create or update a hosted config file and notify subscribers"},
			{Action: "config.delete", Params: []string{"namespace", "group", "data_id"}, Summary: "Delete a hosted config file"},
			{Action: "config.history", Params: []string{"namespace", "group", "data_id", "limit"}, Summary: "List revision history for a config"},
			{Action: "config.rollback", Params: []string{"nid"}, Summary: "Rollback a config to a historical revision nid"},
			{Action: "services", Params: []string{"namespace", "group", "q", "limit"}, Summary: "List registered naming services"},
			{Action: "service.get", Params: []string{"namespace", "group", "service_name"}, Summary: "Inspect a service and its instances"},
			{Action: "service.delete", Params: []string{"namespace", "group", "service_name", "force"}, Summary: "Delete a naming service"},
			{Action: "instance.register", Params: []string{"namespace", "group", "service_name", "ip", "port", "weight", "healthy", "enabled", "ephemeral", "cluster", "metadata"}, Summary: "Register a service instance"},
			{Action: "instance.update", Params: []string{"namespace", "group", "service_name", "ip", "port", "weight", "healthy", "enabled", "cluster", "metadata"}, Summary: "Update an existing instance"},
			{Action: "instance.deregister", Params: []string{"namespace", "group", "service_name", "ip", "port", "cluster"}, Summary: "Deregister a service instance"},
			{Action: "seed_demo", Summary: "Seed demo namespaces, hosted config files, history, and naming services"},
			{Action: "clear", Summary: "Clear all custom namespaces, configs, history, and services"},
		}
	case "rabbitmq":
		return []inspectActionDesc{
			{Action: "overview", Summary: "Broker overview"},
			{Action: "exchanges", Summary: "List exchanges"},
			{Action: "declare_exchange", Params: []string{"name", "type", "durable"}, Summary: "Declare exchange"},
			{Action: "queues", Summary: "List queues"},
			{Action: "declare_queue", Params: []string{"name", "durable"}, Summary: "Declare queue"},
			{Action: "purge_queue", Params: []string{"name"}, Summary: "Purge queue"},
			{Action: "bindings", Summary: "List bindings"},
			{Action: "bind_queue", Params: []string{"queue", "exchange", "routing_key"}, Summary: "Bind queue to exchange"},
			{Action: "publish", Params: []string{"exchange", "routing_key", "payload"}, Summary: "Publish message"},
			{Action: "peek", Params: []string{"queue", "limit"}, Summary: "Peek queued messages"},
			{Action: "seed_demo", Summary: "Seed demo exchanges, queues, and messages"},
		}
	case "nats":
		return []inspectActionDesc{
			{Action: "overview", Summary: "NATS broker overview"},
			{Action: "messages", Params: []string{"subject", "limit"}, Summary: "Recent captured messages"},
			{Action: "subjects", Summary: "List observed subjects"},
			{Action: "publish", Params: []string{"subject", "payload"}, Summary: "Publish NATS message"},
			{Action: "request", Params: []string{"subject", "payload", "timeout_ms"}, Summary: "Send request-reply message"},
			{Action: "subscriptions", Summary: "List active subscriptions"},
			{Action: "clients", Summary: "List connected clients"},
			{Action: "clear_history", Summary: "Clear captured history"},
			{Action: "seed_demo", Summary: "Seed demo subjects and messages"},
		}
	case "otlp":
		return []inspectActionDesc{
			{Action: "summary", Summary: "Telemetry counts, services, retention, and self-monitor status"},
			{Action: "self_dashboard", Params: []string{"limit", "recent_limit", "project", "window", "since_ns"}, Summary: "Aggregated MidBox self-monitoring metrics, service telemetry, traces, and logs"},
			{Action: "traces", Params: []string{"service", "status", "q", "window", "since_ns", "limit"}, Summary: "Query grouped traces"},
			{Action: "trace", Params: []string{"trace_id"}, Summary: "Get ordered waterfall spans for a trace"},
			{Action: "metrics", Params: []string{"name", "service", "q", "window", "since_ns", "limit"}, Summary: "List metric series or query points"},
			{Action: "logs", Params: []string{"service", "severity", "trace_id", "q", "window", "since_ns", "limit"}, Summary: "Query structured logs"},
			{Action: "clear", Params: []string{"signal"}, Summary: "Clear traces, metrics, logs, or all"},
			{Action: "seed_demo", Summary: "Seed demo traces, metrics, and logs"},
		}
	case "postgres":
		return []inspectActionDesc{
			{Action: "overview", Summary: "PostgreSQL version, runtime source, TLS status, snapshot summary, and connection info"},
			{Action: "databases", Summary: "List databases with sizes and table counts"},
			{Action: "database.create", Params: []string{"name"}, Summary: "Create a database"},
			{Action: "database.drop", Params: []string{"name"}, Summary: "Drop a non-system database"},
			{Action: "tables", Params: []string{"database", "schema"}, Summary: "List schemas and tables with row estimates and sizes"},
			{Action: "table.schema", Params: []string{"database", "schema", "table"}, Summary: "Inspect columns, indexes, and foreign keys for a table"},
			{Action: "table.rows", Params: []string{"database", "schema", "table", "limit", "offset", "order_by", "order_dir", "filter"}, Summary: "Browse paginated table rows with sorting and filtering"},
			{Action: "query", Params: []string{"database", "sql", "limit"}, Summary: "Execute SQL query and return columns, rows, command tag, and timing"},
			{Action: "snapshots.list", Summary: "List CoW snapshots and active baseline"},
			{Action: "snapshots.create", Params: []string{"name", "description", "overwrite"}, Summary: "Quiesce PostgreSQL and create a named CoW snapshot"},
			{Action: "snapshots.apply", Params: []string{"name"}, Summary: "Roll back PostgreSQL data directory to a snapshot (auto-backs up _last)"},
			{Action: "snapshots.delete", Params: []string{"name"}, Summary: "Delete a stored snapshot"},
			{Action: "runtime.status", Summary: "Show resolved and cached managed PostgreSQL runtimes"},
			{Action: "extensions", Params: []string{"database"}, Summary: "List available and installed PostgreSQL extensions (online or offline overlay)"},
			{Action: "extensions.catalog", Params: []string{"q", "remote", "version"}, Summary: "Search curated third-party and PGXN PostgreSQL extensions"},
			{Action: "extensions.enable", Params: []string{"database", "name", "cascade"}, Summary: "Run CREATE EXTENSION IF NOT EXISTS in the target database"},
			{Action: "extensions.disable", Params: []string{"database", "name", "cascade"}, Summary: "Run DROP EXTENSION IF EXISTS in the target database"},
			{Action: "extensions.import", Params: []string{"from", "name", "version"}, Summary: "Import an extension archive or directory into the local overlay"},
			{Action: "extensions.install", Params: []string{"name", "url", "version"}, Summary: "Download and install an extension archive into the local overlay"},
			{Action: "extensions.remove", Params: []string{"name", "version"}, Summary: "Remove an installed extension from the local overlay"},
			{Action: "connections.terminate", Params: []string{"database"}, Summary: "Terminate external client connections before quiesce or drop"},
			{Action: "state.digest", Summary: "Compute row counts and content hashes for all user tables"},
			{Action: "canary.scan", Params: []string{"canaries", "limit"}, Summary: "Scan text/JSON columns across user tables for canary substrings"},
			{Action: "seed", Params: []string{"database"}, Summary: "Seed realistic demo users and orders tables"},
		}
	case "mysql":
		return []inspectActionDesc{
			{Action: "overview", Summary: "MySQL version, runtime source, TLS status, snapshot summary, and connection info"},
			{Action: "databases", Summary: "List non-system databases with sizes and table counts"},
			{Action: "database.create", Params: []string{"name"}, Summary: "Create a UTF8MB4 database"},
			{Action: "database.drop", Params: []string{"name"}, Summary: "Drop a non-system database"},
			{Action: "tables", Params: []string{"database", "schema"}, Summary: "List tables and views with row estimates and sizes"},
			{Action: "table.schema", Params: []string{"database", "schema", "table"}, Summary: "Inspect columns, indexes, and foreign keys for a table"},
			{Action: "table.rows", Params: []string{"database", "schema", "table", "limit", "offset", "order_by", "order_dir", "filter"}, Summary: "Browse paginated table rows with sorting and filtering"},
			{Action: "query", Params: []string{"database", "sql", "limit"}, Summary: "Execute SQL query and return columns, rows, command tag, and timing"},
			{Action: "snapshots.list", Summary: "List CoW snapshots and active baseline"},
			{Action: "snapshots.create", Params: []string{"name", "description", "overwrite"}, Summary: "Quiesce MySQL and create a named CoW snapshot"},
			{Action: "snapshots.apply", Params: []string{"name"}, Summary: "Roll back MySQL data directory to a snapshot (auto-backs up _last)"},
			{Action: "snapshots.delete", Params: []string{"name"}, Summary: "Delete a stored snapshot"},
			{Action: "runtime.status", Summary: "Show resolved and cached managed MySQL runtimes"},
			{Action: "state.digest", Summary: "Compute row counts and content hashes for all user tables"},
			{Action: "canary.scan", Params: []string{"canaries", "limit"}, Summary: "Scan text/JSON columns across user tables for canary substrings"},
			{Action: "seed", Params: []string{"database"}, Summary: "Seed realistic demo users and orders tables"},
		}
	default:
		return nil
	}
}

func printFullDescriptionText(streams ioStreams, d fullDescription) {
	_, _ = fmt.Fprintf(streams.out, "MidBox v%s — Agent-First Embedded Middleware CLI\n\n", d.Version)
	_, _ = fmt.Fprintln(streams.out, "Environment Variables:")
	_, _ = fmt.Fprintln(streams.out, "  MIDBOX_ADDR          Control plane address or URL (overridden by --addr)")
	_, _ = fmt.Fprintln(streams.out, "  MIDBOX_INSTANCE      Target instance selector by PID/workdir/basename/addr (overridden by -i/--instance/--pid)")
	_, _ = fmt.Fprintln(streams.out, "  MIDBOX_REGISTRY_DIR  Override global per-user instance registry directory")
	_, _ = fmt.Fprintln(streams.out, "  MIDBOX_NS            Target namespace (overridden by --ns / --project)")
	_, _ = fmt.Fprintln(streams.out, "  MIDBOX_HOME          Workspace state directory for midbox.json, namespaces/, and data/ (default: ./.midbox)")
	_, _ = fmt.Fprintln(streams.out, "  MIDBOX_CONFIG        Path to midbox.json (overridden by --config; default: ./.midbox/midbox.json)")
	_, _ = fmt.Fprintln(streams.out, "  MIDBOX_RUNTIME_DIR   Override local managed runtime cache directory (default: ~/.midbox/runtimes)")
	_, _ = fmt.Fprintln(streams.out, "  MIDBOX_TLS_DIR       Override machine-wide Dev Root CA directory (default: ~/.midbox/tls)")
	_, _ = fmt.Fprintln(streams.out, "\nCross-Instance Targeting (no -i needed):")
	_, _ = fmt.Fprintln(streams.out, "  midbox ps|status|health|env <pid|dir|name|addr> [flags]")
	_, _ = fmt.Fprintln(streams.out, "  midbox down <target1> [target2 ...] [flags]")
	_, _ = fmt.Fprintln(streams.out, "  midbox <pid> <command> [args...] [flags]  (e.g. midbox 28390 start redis, midbox 28390 mail otp)")
	_, _ = fmt.Fprintln(streams.out, "\nCommands:")
	for _, c := range d.Commands {
		_, _ = fmt.Fprintf(streams.out, "  %-10s %s\n", c.Name, c.Summary)
	}
	_, _ = fmt.Fprintln(streams.out, "\nRegistered Services (run 'midbox describe <service>' for details):")
	for _, s := range d.Services {
		_, _ = fmt.Fprintf(streams.out, "  %-10s :%-5d %-14s env=%s\n", s.Type, s.DefaultPort, s.Protocol, strings.Join(s.EnvVars, ","))
	}
}

func printServiceDescriptionText(streams ioStreams, s serviceDescription) {
	_, _ = fmt.Fprintf(streams.out, "%s (%s) — %s\n", s.DisplayName, s.Type, s.Protocol)
	_, _ = fmt.Fprintf(streams.out, "Default:  %s:%d  Engine: %s  Category: %s\n", s.DefaultHost, s.DefaultPort, s.Engine, s.Category)
	_, _ = fmt.Fprintf(streams.out, "Env Vars: %s\n", strings.Join(s.EnvVars, ", "))
	_, _ = fmt.Fprintf(streams.out, "Seed:     midbox seed %s  (action: %s)\n", s.Type, s.SeedAction)
	if len(s.Shortcuts) > 0 {
		_, _ = fmt.Fprintf(streams.out, "Shortcut: %s\n", strings.Join(s.Shortcuts, "; "))
	}
	if len(s.Options) > 0 {
		_, _ = fmt.Fprintln(streams.out, "\nOptions:")
		for _, o := range s.Options {
			_, _ = fmt.Fprintf(streams.out, "  %-20s %-8s default=%-10v %s\n", o.Key, o.Type, o.Default, o.Description)
		}
	}
	if len(s.InspectActions) > 0 {
		_, _ = fmt.Fprintln(streams.out, "\nInspector Actions (midbox inspect "+s.Type+" <action> --param k=v):")
		for _, a := range s.InspectActions {
			params := ""
			if len(a.Params) > 0 {
				params = " [" + strings.Join(a.Params, ", ") + "]"
			}
			_, _ = fmt.Fprintf(streams.out, "  %-18s%s — %s\n", a.Action, params, a.Summary)
		}
	}
}
