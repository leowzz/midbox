package nacos

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

func marshalJSONNoEscape(v any) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}

const (
	fuzzyWatchAdd    = "WATCH_TYPE_WATCH"
	fuzzyWatchCancel = "WATCH_TYPE_CANCEL_WATCH"

	fuzzySyncInit = "FUZZY_WATCH_INIT_NOTIFY"
	fuzzySyncDiff = "FUZZY_WATCH_DIFF_SYNC_NOTIFY"
	fuzzyChanged  = "FUZZY_WATCH_RESOURCE_CHANGED"
)

func serverAbilityTable() map[string]bool {
	return map[string]bool{
		"supportPersistentInstanceByGrpc": true,
		"fuzzyWatch":                      true,
		"supportRemoteConnection":         true,
		"supportDeltaPush":                false,
		"supportRemoteMetric":             false,
	}
}

func (h *grpcHandler) sendSetupAckIfRequested(c *grpcClientConn, setupPayload grpcPayload) {
	if c == nil || len(setupPayload.Body) == 0 {
		return
	}
	var body map[string]any
	if err := json.Unmarshal(setupPayload.Body, &body); err != nil {
		return
	}
	// Only Nacos 2.3+ / 3.x clients include abilityTable/abilities and wait for SetupAckRequest.
	_, hasTable := body["abilityTable"]
	_, hasAbilities := body["abilities"]
	if !hasTable && !hasAbilities {
		return
	}
	seq := c.pushSeq.Add(1)
	ackBody, _ := json.Marshal(map[string]any{
		"requestId":    fmt.Sprintf("setup-ack-%d", seq),
		"abilityTable": serverAbilityTable(),
	})
	_ = c.sendPayload(grpcPayload{
		Metadata: grpcMetadata{
			Type:    "SetupAckRequest",
			Headers: map[string]string{},
		},
		Body: ackBody,
	})
}

func (h *grpcHandler) handleConfigFuzzyWatch(connID, reqID string, body map[string]any) grpcPayload {
	pattern := strings.TrimSpace(jsonStr(body, "groupKeyPattern"))
	watchType := strings.ToUpper(strings.TrimSpace(jsonStr(body, "watchType")))
	if watchType == "" {
		watchType = fuzzyWatchAdd
	}
	isInit := jsonBool(body, "isInitializing", false)
	received := extractStringSet(body["receivedGroupKeys"])

	conn := h.ensureConn(connID)
	if conn != nil && pattern != "" {
		conn.mu.Lock()
		if watchType == fuzzyWatchCancel {
			delete(conn.fuzzyCfgs, pattern)
		} else {
			conn.fuzzyCfgs[pattern] = struct{}{}
		}
		conn.mu.Unlock()
	}

	if conn != nil && pattern != "" && watchType != fuzzyWatchCancel {
		// Compute initial / diff sync against current hosted configs.
		matched := make(map[string]struct{})
		for _, k := range h.store.ListAllConfigKeys() {
			if matchFuzzyConfigKey(pattern, k) {
				matched[formatNacosConfigGroupKey(k)] = struct{}{}
			}
		}
		contexts := make([]map[string]string, 0)
		for gk := range matched {
			if _, already := received[gk]; !already {
				contexts = append(contexts, map[string]string{
					"groupKey":    gk,
					"changedType": "ADD_CONFIG",
				})
			}
		}
		for rk := range received {
			if _, exists := matched[rk]; !exists {
				contexts = append(contexts, map[string]string{
					"groupKey":    rk,
					"changedType": "DELETE_CONFIG",
				})
			}
		}
		if isInit || len(contexts) > 0 {
			syncType := fuzzySyncDiff
			if isInit {
				syncType = fuzzySyncInit
			}
			seq := conn.pushSeq.Add(1)
			syncBody := marshalJSONNoEscape(map[string]any{
				"requestId":       fmt.Sprintf("cfg-fuzzy-sync-%d", seq),
				"syncType":        syncType,
				"groupKeyPattern": pattern,
				"contexts":        contexts,
				"totalBatch":      1,
				"currentBatch":    1,
				"module":          "config",
			})
			_ = conn.sendPayload(grpcPayload{
				Metadata: grpcMetadata{
					Type:    "ConfigFuzzyWatchSyncRequest",
					Headers: map[string]string{},
				},
				Body: syncBody,
			})
		}
	}

	return makeGRPCResponse("ConfigFuzzyWatchResponse", reqID, map[string]any{
		"resultCode": 200,
		"errorCode":  0,
		"success":    true,
	})
}

func (h *grpcHandler) handleNamingFuzzyWatch(connID, reqID string, body map[string]any) grpcPayload {
	ns := normalizeNamingNamespace(jsonStr(body, "namespace"))
	pattern := strings.TrimSpace(jsonStr(body, "groupKeyPattern"))
	watchType := strings.ToUpper(strings.TrimSpace(jsonStr(body, "watchType")))
	if watchType == "" {
		watchType = fuzzyWatchAdd
	}
	isInit := jsonBool(body, "isInitializing", false)
	received := extractStringSet(body["receivedGroupKeys"])

	conn := h.ensureConn(connID)
	if conn != nil && pattern != "" {
		conn.mu.Lock()
		if watchType == fuzzyWatchCancel {
			delete(conn.fuzzySvcs, pattern)
		} else {
			conn.fuzzySvcs[pattern] = ns
		}
		conn.mu.Unlock()
	}

	if conn != nil && pattern != "" && watchType != fuzzyWatchCancel {
		matched := make(map[string]struct{})
		for _, k := range h.store.ListAllServiceKeys() {
			if matchFuzzyServiceKey(pattern, ns, k) {
				matched[formatNacosServiceKey(k)] = struct{}{}
			}
		}
		contexts := make([]map[string]string, 0)
		for sk := range matched {
			if _, already := received[sk]; !already {
				contexts = append(contexts, map[string]string{
					"serviceKey":  sk,
					"changedType": "ADD_SERVICE",
				})
			}
		}
		for rk := range received {
			if _, exists := matched[rk]; !exists {
				contexts = append(contexts, map[string]string{
					"serviceKey":  rk,
					"changedType": "DELETE_SERVICE",
				})
			}
		}
		if isInit || len(contexts) > 0 {
			syncType := fuzzySyncDiff
			if isInit {
				syncType = fuzzySyncInit
			}
			seq := conn.pushSeq.Add(1)
			syncBody := marshalJSONNoEscape(map[string]any{
				"requestId":       fmt.Sprintf("ns-fuzzy-sync-%d", seq),
				"syncType":        syncType,
				"groupKeyPattern": pattern,
				"contexts":        contexts,
				"totalBatch":      1,
				"currentBatch":    1,
				"module":          "naming",
			})
			_ = conn.sendPayload(grpcPayload{
				Metadata: grpcMetadata{
					Type:    "NamingFuzzyWatchSyncRequest",
					Headers: map[string]string{},
				},
				Body: syncBody,
			})
		}
	}

	return makeGRPCResponse("NamingFuzzyWatchResponse", reqID, map[string]any{
		"resultCode": 200,
		"errorCode":  0,
		"success":    true,
	})
}

func (h *grpcHandler) pushConfigFuzzyEvent(targets []*grpcClientConn, ev ConfigChangeEvent) {
	key := ConfigKey{Tenant: ev.Tenant, Group: ev.Group, DataID: ev.DataID}
	gk := formatNacosConfigGroupKey(key)
	changeType := "CONFIG_CHANGED"
	if ev.Deleted {
		changeType = "DELETE_CONFIG"
	} else if ev.Created {
		changeType = "ADD_CONFIG"
	}

	for _, c := range targets {
		c.mu.Lock()
		matched := false
		for pat := range c.fuzzyCfgs {
			if matchFuzzyConfigKey(pat, key) {
				matched = true
				break
			}
		}
		c.mu.Unlock()
		if !matched {
			continue
		}
		seq := c.pushSeq.Add(1)
		bodyBytes := marshalJSONNoEscape(map[string]any{
			"requestId":  fmt.Sprintf("cfg-fuzzy-notify-%d", seq),
			"groupKey":   gk,
			"changeType": changeType,
			"syncType":   fuzzyChanged,
			"module":     "config",
		})
		_ = c.sendPayload(grpcPayload{
			Metadata: grpcMetadata{
				Type:    "ConfigFuzzyWatchChangeNotifyRequest",
				Headers: map[string]string{},
			},
			Body: bodyBytes,
		})
	}
}

func (h *grpcHandler) pushNamingFuzzyEvent(targets []*grpcClientConn, ev ServiceChangeEvent) {
	sk := formatNacosServiceKey(ev.Key)
	changedType := "ADD_SERVICE"
	if ev.Deleted {
		changedType = "DELETE_SERVICE"
	}

	for _, c := range targets {
		c.mu.Lock()
		matched := false
		for pat, patNS := range c.fuzzySvcs {
			if matchFuzzyServiceKey(pat, patNS, ev.Key) {
				matched = true
				break
			}
		}
		c.mu.Unlock()
		if !matched {
			continue
		}
		seq := c.pushSeq.Add(1)
		bodyBytes := marshalJSONNoEscape(map[string]any{
			"requestId":   fmt.Sprintf("ns-fuzzy-notify-%d", seq),
			"serviceKey":  sk,
			"changedType": changedType,
			"syncType":    fuzzyChanged,
			"module":      "naming",
		})
		_ = c.sendPayload(grpcPayload{
			Metadata: grpcMetadata{
				Type:    "NamingFuzzyWatchChangeNotifyRequest",
				Headers: map[string]string{},
			},
			Body: bodyBytes,
		})
	}
}

func formatNacosConfigGroupKey(k ConfigKey) string {
	if k.Tenant == "" {
		return k.DataID + "+" + k.Group
	}
	return k.DataID + "+" + k.Group + "+" + k.Tenant
}

func formatNacosServiceKey(k ServiceKey) string {
	return k.NamespaceID + ">>" + k.GroupName + ">>" + k.ServiceName
}

// matchFuzzyConfigKey matches Nacos 3.x groupKeyPattern ("ns>>groupPat>>dataIdPat" or "dataIdPat+groupPat+ns")
// against a ConfigKey, supporting both glob '*' and regex '.*' wildcards.
func matchFuzzyConfigKey(pattern string, k ConfigKey) bool {
	if strings.Contains(pattern, ">>") {
		parts := strings.SplitN(pattern, ">>", 3)
		if len(parts) == 3 {
			nsPat := normalizeConfigTenant(parts[0])
			if parts[0] != "*" && parts[0] != ".*" && nsPat != k.Tenant {
				return false
			}
			return matchWildcardSegment(parts[1], k.Group) && matchWildcardSegment(parts[2], k.DataID)
		}
		if len(parts) == 2 {
			return matchWildcardSegment(parts[0], k.Group) && matchWildcardSegment(parts[1], k.DataID)
		}
	}
	if strings.Contains(pattern, "+") {
		parts := strings.SplitN(pattern, "+", 3)
		if len(parts) == 3 {
			nsPat := normalizeConfigTenant(parts[2])
			if parts[2] != "*" && parts[2] != ".*" && nsPat != k.Tenant {
				return false
			}
			return matchWildcardSegment(parts[0], k.DataID) && matchWildcardSegment(parts[1], k.Group)
		}
		if len(parts) == 2 {
			return matchWildcardSegment(parts[0], k.DataID) && matchWildcardSegment(parts[1], k.Group)
		}
	}
	return matchWildcardSegment(pattern, k.DataID)
}

func matchFuzzyServiceKey(pattern, fallbackNS string, k ServiceKey) bool {
	if strings.Contains(pattern, ">>") {
		parts := strings.SplitN(pattern, ">>", 3)
		if len(parts) == 3 {
			if parts[0] != "*" && parts[0] != ".*" && normalizeNamingNamespace(parts[0]) != k.NamespaceID {
				return false
			}
			return matchWildcardSegment(parts[1], k.GroupName) && matchWildcardSegment(parts[2], k.ServiceName)
		}
		if len(parts) == 2 {
			if fallbackNS != "" && normalizeNamingNamespace(fallbackNS) != k.NamespaceID {
				return false
			}
			return matchWildcardSegment(parts[0], k.GroupName) && matchWildcardSegment(parts[1], k.ServiceName)
		}
	}
	if fallbackNS != "" && normalizeNamingNamespace(fallbackNS) != k.NamespaceID {
		return false
	}
	return matchWildcardSegment(pattern, k.ServiceName)
}

func matchWildcardSegment(pattern, value string) bool {
	pattern = strings.TrimSpace(pattern)
	if pattern == "" || pattern == "*" || pattern == ".*" {
		return true
	}
	if pattern == value {
		return true
	}
	// Convert Nacos glob/regex pattern ('*' or '.*') into an anchored regex safely.
	var sb strings.Builder
	sb.WriteString("^")
	for i := 0; i < len(pattern); i++ {
		if pattern[i] == '.' && i+1 < len(pattern) && pattern[i+1] == '*' {
			sb.WriteString(".*")
			i++
			continue
		}
		if pattern[i] == '*' {
			sb.WriteString(".*")
			continue
		}
		sb.WriteString(regexp.QuoteMeta(pattern[i : i+1]))
	}
	sb.WriteString("$")
	re, err := regexp.Compile(sb.String())
	if err != nil {
		return false
	}
	return re.MatchString(value)
}

func extractStringSet(raw any) map[string]struct{} {
	out := make(map[string]struct{})
	list, ok := raw.([]any)
	if !ok {
		return out
	}
	for _, item := range list {
		if s, ok := item.(string); ok && s != "" {
			out[s] = struct{}{}
		}
	}
	return out
}
