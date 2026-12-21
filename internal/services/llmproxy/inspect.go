package llmproxy

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
)

// Inspect handles control-plane queries and mutations for the LLM Replay Proxy workbench and CLI.
func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	s.mu.Lock()
	proxySrv := s.proxy
	opts := s.opts
	addr := ""
	if s.listener != nil {
		addr = s.listener.Addr().String()
	}
	s.mu.Unlock()

	if proxySrv == nil {
		return nil, fmt.Errorf("llmproxy service is not running")
	}

	host := opts.Host
	port := opts.Port
	if addr != "" {
		if h, pStr, err := net.SplitHostPort(addr); err == nil {
			host = h
			if p, err := strconv.Atoi(pStr); err == nil {
				port = p
			}
		}
	}
	connectHost := host
	if connectHost == "" || connectHost == "0.0.0.0" || connectHost == "::" {
		connectHost = "127.0.0.1"
	}
	baseURL := fmt.Sprintf("http://%s:%d", connectHost, port)

	switch strings.ToLower(strings.TrimSpace(action)) {
	case "", "overview", "stats":
		st := proxySrv.Stats()
		hitRate := 0.0
		if total := st.Hits + st.Misses; total > 0 {
			hitRate = float64(st.Hits) / float64(total)
		}
		return map[string]any{
			"host":            host,
			"port":            port,
			"base_url":        baseURL,
			"openai_base_url": baseURL + "/v1",
			"mode":            st.Mode,
			"upstream_url":    st.UpstreamURL,
			"cassette_dir":    st.Dir,
			"entries":         st.Entries,
			"hits":            st.Hits,
			"misses":          st.Misses,
			"recorded":        st.Recorded,
			"hit_rate":        hitRate,
			"total_ops":       st.TotalOps,
			"error_count":     st.ErrorCount,
			"storage_bytes":   st.StorageBytes,
		}, nil

	case "cassettes", "entries", "list":
		q := paramString(params, "q")
		method := paramString(params, "method")
		status := paramInt(params, "status", 0)
		limit := paramInt(params, "limit", 200)
		items, total, err := proxySrv.ListCassettes(q, method, status, limit)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"cassettes": items,
			"total":     total,
		}, nil

	case "get":
		key := paramString(params, "key")
		if key == "" {
			return nil, fmt.Errorf("missing required parameter 'key'")
		}
		detail, err := proxySrv.GetCassette(key)
		if err != nil {
			return nil, err
		}
		return detail, nil

	case "delete":
		key := paramString(params, "key")
		if key == "" {
			return nil, fmt.Errorf("missing required parameter 'key'")
		}
		if err := proxySrv.DeleteCassette(key); err != nil {
			return nil, err
		}
		return map[string]any{"deleted": key}, nil

	case "clear":
		deleted, err := proxySrv.ClearCassettes()
		if err != nil {
			return nil, err
		}
		return map[string]any{"deleted": deleted}, nil

	case "set_mode":
		mode := paramString(params, "mode")
		updated, err := proxySrv.SetMode(mode)
		if err != nil {
			return nil, err
		}
		return map[string]any{"mode": updated}, nil

	case "set_upstream":
		upstream := paramString(params, "upstream_url")
		updated, err := proxySrv.SetUpstream(upstream)
		if err != nil {
			return nil, err
		}
		return map[string]any{"upstream_url": updated}, nil

	case "send_test":
		method := paramString(params, "method")
		path := paramString(params, "path")
		body := paramString(params, "body")
		headers := paramStringMap(params, "headers")
		status, proxyState, key, respHeaders, respBody, durationMs := proxySrv.SendInternalRequest(ctx, method, path, headers, body)
		return map[string]any{
			"status_code":      status,
			"proxy_state":      proxyState,
			"cassette_key":     key,
			"response_headers": respHeaders,
			"response_body":    respBody,
			"duration_ms":      durationMs,
		}, nil

	case "seed_demo":
		items, err := proxySrv.SeedDemo()
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"seeded":    len(items),
			"cassettes": items,
		}, nil

	default:
		return nil, fmt.Errorf("unknown llmproxy inspect action %q", action)
	}
}

func paramString(params map[string]any, key string) string {
	if params == nil {
		return ""
	}
	v, ok := params[key]
	if !ok || v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return strings.TrimSpace(s)
	}
	return strings.TrimSpace(fmt.Sprint(v))
}

func paramInt(params map[string]any, key string, def int) int {
	if params == nil {
		return def
	}
	v, ok := params[key]
	if !ok || v == nil {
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
		if parsed, err := strconv.Atoi(strings.TrimSpace(n)); err == nil {
			return parsed
		}
	}
	return def
}

func paramStringMap(params map[string]any, key string) map[string]string {
	out := map[string]string{}
	if params == nil {
		return out
	}
	raw, ok := params[key]
	if !ok || raw == nil {
		return out
	}
	switch m := raw.(type) {
	case map[string]string:
		for k, v := range m {
			out[k] = v
		}
	case map[string]any:
		for k, v := range m {
			out[k] = fmt.Sprint(v)
		}
	}
	return out
}
