package redis

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
)

func (s *Service) buildInfo() string {
	m := s.Metrics()
	var sb strings.Builder
	sb.WriteString("# Server\r\n")
	sb.WriteString("redis_version:7.2.0-midbox\r\n")
	sb.WriteString("redis_mode:standalone\r\n")
	sb.WriteString(fmt.Sprintf("tcp_port:%d\r\n", s.opts.Port))
	sb.WriteString(fmt.Sprintf("uptime_in_seconds:%d\r\n", m.UptimeSeconds))
	sb.WriteString("\r\n# Clients\r\n")
	sb.WriteString(fmt.Sprintf("connected_clients:%d\r\n", m.Connections))
	sb.WriteString("\r\n# Stats\r\n")
	sb.WriteString(fmt.Sprintf("total_commands_processed:%d\r\n", m.TotalOps))
	sb.WriteString(fmt.Sprintf("instantaneous_ops_per_sec:%.0f\r\n", m.OpsPerSec))
	sb.WriteString("\r\n# Persistence\r\n")
	if s.aof != nil {
		st := s.aof.Stats()
		sb.WriteString("aof_enabled:1\r\n")
		if st.Rewriting {
			sb.WriteString("aof_rewrite_in_progress:1\r\n")
		} else {
			sb.WriteString("aof_rewrite_in_progress:0\r\n")
		}
		sb.WriteString(fmt.Sprintf("aof_current_size:%d\r\n", st.FileSize))
		sb.WriteString(fmt.Sprintf("aof_base_size:%d\r\n", st.BaseSize))
	} else {
		sb.WriteString("aof_enabled:0\r\n")
	}
	sb.WriteString("\r\n# Keyspace\r\n")
	for i := 0; i < s.numDBs; i++ {
		if keys, expires := s.store.DBStats(i); keys > 0 {
			sb.WriteString(fmt.Sprintf("db%d:keys=%d,expires=%d\r\n", i, keys, expires))
		}
	}
	return sb.String()
}

// Inspect implements core.Inspector so the unified web console can browse keys, run CLI commands, and compact AOF.
func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	if !s.running.Load() || s.store == nil {
		return nil, fmt.Errorf("redis service is not running")
	}
	dbIdx := optInt(params, "db", 0)
	if dbIdx < 0 || dbIdx >= s.numDBs {
		dbIdx = 0
	}

	switch action {
	case "keys":
		pattern := optString(params, "pattern", "*")
		limit := optInt(params, "limit", 200)
		items, total := s.store.BrowseKeys(dbIdx, pattern, limit)
		return map[string]any{
			"db":      dbIdx,
			"pattern": pattern,
			"total":   total,
			"keys":    items,
		}, nil
	case "get":
		key := optString(params, "key", "")
		if key == "" {
			return nil, fmt.Errorf("missing key")
		}
		detail, ok := s.store.InspectKey(dbIdx, key)
		if !ok {
			return nil, fmt.Errorf("key %q not found", key)
		}
		return detail, nil
	case "set":
		key := optString(params, "key", "")
		val := optString(params, "value", "")
		ttl := optInt(params, "ttl", 0)
		if key == "" {
			return nil, fmt.Errorf("missing key")
		}
		args := []string{"SET", key, val}
		if ttl > 0 {
			args = append(args, "EX", strconv.Itoa(ttl))
		}
		rep := s.store.Execute(dbIdx, args, true)
		return map[string]any{"reply": rep.ToJSON()}, nil
	case "del":
		key := optString(params, "key", "")
		if key == "" {
			return nil, fmt.Errorf("missing key")
		}
		rep := s.store.Execute(dbIdx, []string{"DEL", key}, true)
		return map[string]any{"deleted": rep.Int}, nil
	case "exec":
		cmdLine := optString(params, "command", "")
		args, err := parseInlineCommand(cmdLine)
		if err != nil {
			return nil, err
		}
		if len(args) == 0 {
			return nil, fmt.Errorf("empty command")
		}
		start := time.Now()
		var rep Reply
		switch strings.ToUpper(args[0]) {
		case "INFO":
			rep = BulkString(s.buildInfo())
		case "CLIENT":
			var cliName string
			rep = handleClientCmd(args[1:], &cliName)
		default:
			rep = s.store.Execute(dbIdx, args, true)
		}
		s.totalOps.Add(1)
		return map[string]any{
			"command":    cmdLine,
			"reply":      rep.ToJSON(),
			"type":       string(rep.Type),
			"elapsed_us": time.Since(start).Microseconds(),
		}, nil
	case "rewrite", "rewrite_aof":
		if s.aof == nil {
			return map[string]any{"status": "aof disabled"}, nil
		}
		if err := s.store.RewriteAOFSync(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"status": "ok", "size_bytes": s.aof.Size()}, nil
	case "demo":
		s.seedDemoData(dbIdx)
		return map[string]any{"status": "seeded", "total_keys": s.store.DBSize(dbIdx)}, nil
	default:
		return nil, fmt.Errorf("unsupported redis inspect action %q", action)
	}
}

func (s *Service) seedDemoData(dbIdx int) {
	cmds := [][]string{
		{"SET", "app:version", "midbox-0.1.0"},
		{"SET", "session:leo", `{"role":"admin","theme":"dark"}`, "EX", "3600"},
		{"HSET", "user:1001", "name", "Leo", "plan", "pro", "region", "cn-hangzhou"},
		{"HSET", "user:1002", "name", "Alice", "plan", "starter", "region", "us-west"},
		{"RPUSH", "queue:webhooks", "evt_order_paid", "evt_user_signup", "evt_invoice_sent"},
		{"SADD", "tags:featured", "go", "single-binary", "redis", "embedded"},
		{"ZADD", "leaderboard:latency", "0.18", "redis", "0.42", "pebble", "1.25", "sqlite", "4.80", "bleve"},
	}
	for _, c := range cmds {
		s.store.Execute(dbIdx, c, true)
	}
}

func optString(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	if v, ok := m[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return def
}

func optBool(m map[string]any, key string, def bool) bool {
	if m == nil {
		return def
	}
	if v, ok := m[key]; ok {
		if b, ok := v.(bool); ok {
			return b
		}
	}
	return def
}

func optInt(m map[string]any, key string, def int) int {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok {
		return def
	}
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	case string:
		if parsed, err := strconv.Atoi(n); err == nil {
			return parsed
		}
	}
	return def
}
