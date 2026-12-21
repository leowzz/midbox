package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"strings"
	"time"

	"github.com/leo/midbox/internal/mcp"
)

func cmdMCP(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	if cf.timeout == 0 {
		cf.timeout = 30 * time.Second
	}

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox mcp [--addr <addr>] [--ns <name>] [--timeout 30s]

Run MidBox's built-in stdio MCP (Model Context Protocol, JSON-RPC 2.0) server so AI coding
agents can query status, fork namespaces, snapshot/rollback, diff state, scan canaries,
execute SQL/Redis commands, and inspect OTLP telemetry without shell parsing.
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	defaultNS := cf.resolveNS()
	srv := buildMCPServer(api, defaultNS)
	return srv.Serve(context.Background(), streams.in, streams.out)
}

func buildMCPServer(api *apiClient, defaultNS string) *mcp.Server {
	s := mcp.NewServer("midbox", version)
	nsOf := func(args map[string]any) string {
		if v := mcpStr(args, "ns"); v != "" {
			return v
		}
		return defaultNS
	}

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_status",
		Description: "Get MidBox control plane overview and middleware service statuses.",
		InputSchema: mcpObjSchema(map[string]any{"ns": mcpProp("string", "Optional namespace name")}),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			ov, err := api.Overview(ctx)
			if err != nil {
				return nil, err
			}
			svcs, err := api.ListServices(ctx, nsOf(args))
			if err != nil {
				return nil, err
			}
			return map[string]any{"overview": ov, "project": svcs.Project, "services": svcs.Services, "mounted_dirs": svcs.MountedDirs}, nil
		},
	})

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_env",
		Description: "Return connection strings and mount paths for running services in a namespace.",
		InputSchema: mcpObjSchema(map[string]any{
			"ns":       mcpProp("string", "Optional namespace name"),
			"services": mcpProp("string", "Optional comma-separated service filter"),
			"all":      mcpProp("boolean", "Include stopped configured services"),
		}),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			resp, err := api.ListServices(ctx, nsOf(args))
			if err != nil {
				return nil, err
			}
			var filter map[string]bool
			if raw := mcpStr(args, "services"); raw != "" {
				filter = make(map[string]bool)
				for _, p := range splitCSV(raw) {
					filter[p] = true
				}
			}
			entries := buildEnvEntries(api.baseURL, resp.Services, filter, mcpBool(args, "all", false))
			entries = appendMountEnvEntries(entries, resp.MountedDirs)
			return buildEnvTemplateVars(resp.Project, entries), nil
		},
	})

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_start",
		Description: "Start a middleware service, 'enabled', or 'all' in a namespace.",
		InputSchema: mcpObjSchema(map[string]any{
			"service": mcpProp("string", "Service name, 'enabled', or 'all'"),
			"ns":      mcpProp("string", "Optional namespace name"),
		}, "service"),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			svc := mcpStr(args, "service")
			switch svc {
			case "all":
				return api.StartAll(ctx, nsOf(args))
			case "enabled":
				return api.StartEnabled(ctx, nsOf(args))
			default:
				return api.StartService(ctx, nsOf(args), svc)
			}
		},
	})

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_stop",
		Description: "Stop a middleware service or 'all' in a namespace.",
		InputSchema: mcpObjSchema(map[string]any{
			"service": mcpProp("string", "Service name or 'all'"),
			"ns":      mcpProp("string", "Optional namespace name"),
		}, "service"),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			svc := mcpStr(args, "service")
			if svc == "all" {
				return api.StopAll(ctx, nsOf(args))
			}
			return api.StopService(ctx, nsOf(args), svc)
		},
	})

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_ns_list",
		Description: "List all isolated MidBox namespaces.",
		Handler: func(ctx context.Context, _ map[string]any) (any, error) {
			return api.ListProjects(ctx)
		},
	})

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_ns_fork",
		Description: "CoW-fork a namespace (optionally at a world/native snapshot) into a new isolated slot.",
		InputSchema: mcpObjSchema(map[string]any{
			"source":   mcpProp("string", "Source namespace name"),
			"target":   mcpProp("string", "New target namespace name"),
			"snapshot": mcpProp("string", "Optional world or native snapshot name"),
			"start":    mcpProp("boolean", "Start enabled services in target (default true)"),
		}, "source", "target"),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			return api.ForkProject(ctx, mcpStr(args, "source"), mcpStr(args, "target"), mcpStr(args, "snapshot"), "", mcpBool(args, "start", true), false)
		},
	})

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_ns_delete",
		Description: "Delete a non-default namespace and optionally purge its data directory.",
		InputSchema: mcpObjSchema(map[string]any{
			"name":  mcpProp("string", "Namespace name to delete"),
			"purge": mcpProp("boolean", "Delete disk data (default true)"),
		}, "name"),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			return api.DeleteProject(ctx, mcpStr(args, "name"), mcpBool(args, "purge", true))
		},
	})

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_snapshot_list",
		Description: "List world snapshots (default) or service-specific snapshots.",
		InputSchema: mcpObjSchema(map[string]any{
			"service": mcpProp("string", "'world' (default) or service name like 'postgres'"),
			"ns":      mcpProp("string", "Optional namespace name"),
		}),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			svc := mcpStr(args, "service")
			if svc == "" || svc == "world" {
				return api.ListWorldSnapshots(ctx, nsOf(args))
			}
			raw, err := api.Inspect(ctx, nsOf(args), svc, "snapshots.list", nil)
			return decodeRaw(raw, err)
		},
	})

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_snapshot_create",
		Description: "Create a world snapshot (default) or service-specific CoW snapshot.",
		InputSchema: mcpObjSchema(map[string]any{
			"name":        mcpProp("string", "Snapshot name"),
			"service":     mcpProp("string", "'world' (default) or service name"),
			"description": mcpProp("string", "Optional description"),
			"overwrite":   mcpProp("boolean", "Overwrite if exists"),
			"ns":          mcpProp("string", "Optional namespace name"),
		}, "name"),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			svc := mcpStr(args, "service")
			if svc == "" || svc == "world" {
				return api.CreateWorldSnapshot(ctx, nsOf(args), mcpStr(args, "name"), mcpStr(args, "description"), mcpBool(args, "overwrite", false))
			}
			raw, err := api.Inspect(ctx, nsOf(args), svc, "snapshots.create", map[string]any{
				"name":        mcpStr(args, "name"),
				"description": mcpStr(args, "description"),
				"overwrite":   mcpBool(args, "overwrite", false),
			})
			return decodeRaw(raw, err)
		},
	})

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_snapshot_apply",
		Description: "Roll back a namespace world snapshot (default) or service snapshot (auto-backs up _last).",
		InputSchema: mcpObjSchema(map[string]any{
			"name":    mcpProp("string", "Snapshot name (or '_last')"),
			"service": mcpProp("string", "'world' (default) or service name"),
			"ns":      mcpProp("string", "Optional namespace name"),
		}, "name"),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			svc := mcpStr(args, "service")
			if svc == "" || svc == "world" {
				return api.ApplyWorldSnapshot(ctx, nsOf(args), mcpStr(args, "name"))
			}
			raw, err := api.Inspect(ctx, nsOf(args), svc, "snapshots.apply", map[string]any{"name": mcpStr(args, "name")})
			return decodeRaw(raw, err)
		},
	})

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_diff",
		Description: "Compute a structured state diff between two world snapshots or snapshot vs 'active'.",
		InputSchema: mcpObjSchema(map[string]any{
			"from": mcpProp("string", "Baseline world snapshot name"),
			"to":   mcpProp("string", "Target snapshot name or 'active' (default)"),
			"ns":   mcpProp("string", "Optional namespace name"),
		}, "from"),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			return api.DiffWorldState(ctx, nsOf(args), mcpStr(args, "from"), mcpStr(args, "to"))
		},
	})

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_canary_scan",
		Description: "Scan PG, Redis, generic service files, and mounted directories for forbidden canary strings.",
		InputSchema: mcpObjSchema(map[string]any{
			"canaries": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Canary strings to search for"},
			"limit":    mcpProp("integer", "Maximum hits to return (default 50)"),
			"ns":       mcpProp("string", "Optional namespace name"),
		}, "canaries"),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			return api.ScanWorldCanaries(ctx, nsOf(args), mcpStrSlice(args["canaries"]), mcpInt(args, "limit", 50))
		},
	})

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_pg_query",
		Description: "Execute SQL against managed PostgreSQL via MidBox Inspector.",
		InputSchema: mcpObjSchema(map[string]any{
			"sql":   mcpProp("string", "SQL query or statement"),
			"db":    mcpProp("string", "Optional target database"),
			"limit": mcpProp("integer", "Maximum rows (default 500)"),
			"ns":    mcpProp("string", "Optional namespace name"),
		}, "sql"),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			params := map[string]any{"sql": mcpStr(args, "sql"), "limit": mcpInt(args, "limit", 500)}
			if db := mcpStr(args, "db"); db != "" {
				params["database"] = db
			}
			raw, err := api.Inspect(ctx, nsOf(args), "postgres", "query", params)
			return decodeRaw(raw, err)
		},
	})

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_redis_cmd",
		Description: "Execute a Redis command via MidBox Inspector.",
		InputSchema: mcpObjSchema(map[string]any{
			"command": mcpProp("string", "Redis command string, e.g. 'GET mykey'"),
			"db":      mcpProp("integer", "Logical DB index (default 0)"),
			"ns":      mcpProp("string", "Optional namespace name"),
		}, "command"),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			raw, err := api.Inspect(ctx, nsOf(args), "redis", "exec", map[string]any{
				"db":      mcpInt(args, "db", 0),
				"command": mcpStr(args, "command"),
			})
			return decodeRaw(raw, err)
		},
	})

	s.RegisterTool(mcp.Tool{
		Name:        "midbox_otlp_query",
		Description: "Query embedded OTLP receiver (summary, traces, trace, metrics, logs).",
		InputSchema: mcpObjSchema(map[string]any{
			"action": mcpProp("string", "summary | traces | trace | metrics | logs"),
			"params": map[string]any{"type": "object", "description": "Optional action params"},
			"ns":     mcpProp("string", "Optional namespace name"),
		}),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			action := mcpStr(args, "action")
			if action == "" {
				action = "summary"
			}
			params, _ := args["params"].(map[string]any)
			raw, err := api.Inspect(ctx, nsOf(args), "otlp", action, params)
			return decodeRaw(raw, err)
		},
	})

	return s
}

func mcpProp(typ, desc string) map[string]any {
	return map[string]any{"type": typ, "description": desc}
}

func mcpObjSchema(props map[string]any, required ...string) map[string]any {
	out := map[string]any{"type": "object", "properties": props}
	if len(required) > 0 {
		out["required"] = required
	}
	return out
}

func mcpStr(m map[string]any, k string) string {
	s, _ := m[k].(string)
	return strings.TrimSpace(s)
}

func mcpBool(m map[string]any, k string, def bool) bool {
	if v, ok := m[k].(bool); ok {
		return v
	}
	return def
}

func mcpInt(m map[string]any, k string, def int) int {
	switch v := m[k].(type) {
	case float64:
		return int(v)
	case int:
		return v
	default:
		return def
	}
}

func mcpStrSlice(raw any) []string {
	switch v := raw.(type) {
	case []string:
		return v
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	case string:
		return splitCSV(v)
	default:
		return nil
	}
}

func decodeRaw(raw json.RawMessage, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	var out any
	if uErr := json.Unmarshal(raw, &out); uErr != nil {
		return nil, uErr
	}
	return out, nil
}
