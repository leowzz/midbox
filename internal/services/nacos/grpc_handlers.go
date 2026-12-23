package nacos

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

func (h *grpcHandler) dispatchRequest(req grpcPayload, remoteIP string) grpcPayload {
	var body map[string]any
	if len(req.Body) > 0 {
		_ = json.Unmarshal(req.Body, &body)
	}
	if body == nil {
		body = make(map[string]any)
	}
	reqID := jsonStr(body, "requestId")
	connID := extractConnID(req)

	switch req.Metadata.Type {
	case "ServerCheckRequest":
		if connID == "" {
			connID = newConnID()
		}
		h.ensureConn(connID)
		return makeGRPCResponse("ServerCheckResponse", reqID, map[string]any{
			"resultCode":                200,
			"errorCode":                 0,
			"success":                   true,
			"connectionId":              connID,
			"supportAbilityNegotiation": true,
		})

	case "HealthCheckRequest":
		if connID != "" {
			h.store.TouchConnectionInstances(connID)
		}
		return makeGRPCResponse("HealthCheckResponse", reqID, map[string]any{
			"resultCode": 200,
			"errorCode":  0,
			"success":    true,
		})

	case "ConfigQueryRequest":
		item, ok := h.store.GetConfig(jsonStr(body, "tenant"), jsonStr(body, "group"), jsonStr(body, "dataId"))
		if !ok {
			return makeGRPCResponse("ConfigQueryResponse", reqID, map[string]any{
				"resultCode": 500,
				"errorCode":  300,
				"success":    false,
				"message":    "config data not exist",
			})
		}
		return makeGRPCResponse("ConfigQueryResponse", reqID, map[string]any{
			"resultCode":       200,
			"errorCode":        0,
			"success":          true,
			"content":          item.Content,
			"encryptedDataKey": item.EncryptedDataKey,
			"contentType":      item.Type,
			"md5":              item.MD5,
			"lastModified":     item.UpdatedAt.UnixMilli(),
			"isBeta":           false,
		})

	case "ConfigPublishRequest":
		addition, _ := body["additionMap"].(map[string]any)
		_, err := h.store.PublishConfig(PublishConfigInput{
			Tenant:           jsonStr(body, "tenant"),
			Group:            jsonStr(body, "group"),
			DataID:           jsonStr(body, "dataId"),
			Content:          jsonStr(body, "content"),
			Type:             jsonStr(addition, "type"),
			Desc:             jsonStr(addition, "desc"),
			AppName:          jsonStr(addition, "appName"),
			Tags:             jsonStr(addition, "config_tags"),
			EncryptedDataKey: jsonStr(addition, "encryptedDataKey"),
			ExpectedMD5:      jsonStr(body, "casMd5"),
			SrcUser:          jsonStr(addition, "src_user"),
			SrcIP:            remoteIP,
		})
		if err != nil {
			return makeGRPCResponse("ConfigPublishResponse", reqID, map[string]any{
				"resultCode": 500,
				"errorCode":  500,
				"success":    false,
				"message":    err.Error(),
			})
		}
		return makeGRPCResponse("ConfigPublishResponse", reqID, map[string]any{
			"resultCode": 200,
			"errorCode":  0,
			"success":    true,
		})

	case "ConfigRemoveRequest":
		_, err := h.store.DeleteConfig(jsonStr(body, "tenant"), jsonStr(body, "group"), jsonStr(body, "dataId"), "", remoteIP)
		if err != nil {
			return makeGRPCResponse("ConfigRemoveResponse", reqID, map[string]any{
				"resultCode": 500,
				"errorCode":  500,
				"success":    false,
				"message":    err.Error(),
			})
		}
		return makeGRPCResponse("ConfigRemoveResponse", reqID, map[string]any{
			"resultCode": 200,
			"errorCode":  0,
			"success":    true,
		})

	case "ConfigBatchListenRequest":
		return h.handleConfigBatchListen(connID, reqID, body)

	case "ConfigFuzzyWatchRequest":
		return h.handleConfigFuzzyWatch(connID, reqID, body)

	case "NamingFuzzyWatchRequest":
		return h.handleNamingFuzzyWatch(connID, reqID, body)

	case "InstanceRequest", "PersistentInstanceRequest":
		return h.handleGRPCInstance(connID, reqID, req.Metadata.Type, body)

	case "BatchInstanceRequest":
		return h.handleGRPCBatchInstance(connID, reqID, body)

	case "SubscribeServiceRequest":
		return h.handleGRPCSubscribeService(connID, reqID, body)

	case "ServiceQueryRequest":
		info := h.store.QueryServiceInfo(
			jsonStr(body, "namespace"),
			jsonStr(body, "groupName"),
			jsonStr(body, "serviceName"),
			jsonStr(body, "cluster"),
			jsonBool(body, "healthyOnly", false),
		)
		return makeGRPCResponse("ServiceQueryResponse", reqID, map[string]any{
			"resultCode":  200,
			"errorCode":   0,
			"success":     true,
			"serviceInfo": info,
		})

	case "ServiceListRequest":
		pageNo := jsonInt(body, "pageNo", 1)
		pageSize := jsonInt(body, "pageSize", 100)
		list, total := h.store.ListServices(jsonStr(body, "namespace"), jsonStr(body, "groupName"), "", pageNo, pageSize)
		names := make([]string, 0, len(list))
		for _, s := range list {
			names = append(names, s.ServiceName)
		}
		return makeGRPCResponse("ServiceListResponse", reqID, map[string]any{
			"resultCode":   200,
			"errorCode":    0,
			"success":      true,
			"count":        total,
			"serviceNames": names,
		})

	default:
		return makeGRPCResponse("ErrorResponse", reqID, map[string]any{
			"resultCode": 500,
			"errorCode":  500,
			"success":    false,
			"message":    "unsupported Nacos gRPC request type: " + req.Metadata.Type,
		})
	}
}

func (h *grpcHandler) handleConfigBatchListen(connID, reqID string, body map[string]any) grpcPayload {
	listen := jsonBool(body, "listen", true)
	rawCtxs, _ := body["configListenContexts"].([]any)
	conn := h.ensureConn(connID)

	changed := make([]map[string]string, 0)
	for _, rawItem := range rawCtxs {
		m, ok := rawItem.(map[string]any)
		if !ok {
			continue
		}
		tenant := normalizeConfigTenant(jsonStr(m, "tenant"))
		group := normalizeGroup(jsonStr(m, "group"))
		dataID := strings.TrimSpace(jsonStr(m, "dataId"))
		clientMD5 := jsonStr(m, "md5")
		if dataID == "" {
			continue
		}
		key := ConfigKey{Tenant: tenant, Group: group, DataID: dataID}
		if conn != nil {
			conn.mu.Lock()
			if listen {
				conn.watchedCfgs[key] = struct{}{}
			} else {
				delete(conn.watchedCfgs, key)
			}
			conn.mu.Unlock()
		}
		if listen {
			item, exists := h.store.GetConfig(tenant, group, dataID)
			curMD5 := ""
			if exists {
				curMD5 = item.MD5
			}
			if !strings.EqualFold(curMD5, clientMD5) {
				changed = append(changed, map[string]string{
					"group":  group,
					"dataId": dataID,
					"tenant": tenant,
				})
			}
		}
	}
	return makeGRPCResponse("ConfigChangeBatchListenResponse", reqID, map[string]any{
		"resultCode":     200,
		"errorCode":      0,
		"success":        true,
		"changedConfigs": changed,
	})
}

func (h *grpcHandler) handleGRPCInstance(connID, reqID, reqType string, body map[string]any) grpcPayload {
	action := strings.TrimSpace(jsonStr(body, "type"))
	instMap, _ := body["instance"].(map[string]any)
	ns := jsonStr(body, "namespace")
	group := jsonStr(body, "groupName")
	svcName := jsonStr(body, "serviceName")
	ip := jsonStr(instMap, "ip")
	port := jsonInt(instMap, "port", 0)
	cluster := jsonStr(instMap, "clusterName")

	if strings.EqualFold(action, "deregisterInstance") {
		_, err := h.store.DeregisterInstance(ns, group, svcName, ip, port, cluster)
		if err != nil {
			return makeGRPCResponse("InstanceResponse", reqID, map[string]any{
				"resultCode": 500,
				"errorCode":  500,
				"success":    false,
				"message":    err.Error(),
			})
		}
		return makeGRPCResponse("InstanceResponse", reqID, map[string]any{
			"resultCode": 200,
			"errorCode":  0,
			"success":    true,
			"type":       action,
		})
	}

	ephemeral := jsonBool(instMap, "ephemeral", true)
	if reqType == "PersistentInstanceRequest" {
		ephemeral = false
	}
	in := RegisterInstanceInput{
		NamespaceID: ns,
		GroupName:   group,
		ServiceName: svcName,
		IP:          ip,
		Port:        port,
		Weight:      jsonFloat(instMap, "weight", 1.0),
		HasWeight:   true,
		Healthy:     jsonBool(instMap, "healthy", true),
		HasHealthy:  true,
		Enabled:     jsonBool(instMap, "enabled", true),
		HasEnabled:  true,
		Ephemeral:   ephemeral,
		HasEphem:    true,
		ClusterName: cluster,
		Metadata:    jsonStringMap(instMap["metadata"]),
		ConnID:      connID,
	}
	if _, err := h.store.RegisterInstance(in); err != nil {
		return makeGRPCResponse("InstanceResponse", reqID, map[string]any{
			"resultCode": 500,
			"errorCode":  500,
			"success":    false,
			"message":    err.Error(),
		})
	}
	return makeGRPCResponse("InstanceResponse", reqID, map[string]any{
		"resultCode": 200,
		"errorCode":  0,
		"success":    true,
		"type":       action,
	})
}

func (h *grpcHandler) handleGRPCBatchInstance(connID, reqID string, body map[string]any) grpcPayload {
	action := strings.TrimSpace(jsonStr(body, "type"))
	ns := jsonStr(body, "namespace")
	group := jsonStr(body, "groupName")
	svcName := jsonStr(body, "serviceName")
	rawInsts, _ := body["instances"].([]any)

	for _, item := range rawInsts {
		instMap, ok := item.(map[string]any)
		if !ok {
			continue
		}
		ip := jsonStr(instMap, "ip")
		port := jsonInt(instMap, "port", 0)
		cluster := jsonStr(instMap, "clusterName")
		if strings.EqualFold(action, "batchDeregisterInstance") {
			_, _ = h.store.DeregisterInstance(ns, group, svcName, ip, port, cluster)
			continue
		}
		_, _ = h.store.RegisterInstance(RegisterInstanceInput{
			NamespaceID: ns,
			GroupName:   group,
			ServiceName: svcName,
			IP:          ip,
			Port:        port,
			Weight:      jsonFloat(instMap, "weight", 1.0),
			HasWeight:   true,
			Healthy:     jsonBool(instMap, "healthy", true),
			HasHealthy:  true,
			Enabled:     jsonBool(instMap, "enabled", true),
			HasEnabled:  true,
			Ephemeral:   jsonBool(instMap, "ephemeral", true),
			HasEphem:    true,
			ClusterName: cluster,
			Metadata:    jsonStringMap(instMap["metadata"]),
			ConnID:      connID,
		})
	}
	return makeGRPCResponse("BatchInstanceResponse", reqID, map[string]any{
		"resultCode": 200,
		"errorCode":  0,
		"success":    true,
		"type":       action,
	})
}

func (h *grpcHandler) handleGRPCSubscribeService(connID, reqID string, body map[string]any) grpcPayload {
	ns := normalizeNamingNamespace(jsonStr(body, "namespace"))
	group, svcName := splitServiceGroup(jsonStr(body, "groupName"), jsonStr(body, "serviceName"))
	clusters := jsonStr(body, "clusters")
	subscribe := jsonBool(body, "subscribe", true)
	key := ServiceKey{NamespaceID: ns, GroupName: group, ServiceName: svcName}

	if conn := h.ensureConn(connID); conn != nil && svcName != "" {
		conn.mu.Lock()
		if subscribe {
			conn.watchedSvcs[key] = clusters
		} else {
			delete(conn.watchedSvcs, key)
		}
		conn.mu.Unlock()
	}

	info := h.store.QueryServiceInfo(ns, group, svcName, clusters, false)
	return makeGRPCResponse("SubscribeServiceResponse", reqID, map[string]any{
		"resultCode":  200,
		"errorCode":   0,
		"success":     true,
		"serviceInfo": info,
	})
}

func makeGRPCResponse(respType, reqID string, body map[string]any) grpcPayload {
	if reqID != "" {
		body["requestId"] = reqID
	}
	raw, _ := json.Marshal(body)
	return grpcPayload{
		Metadata: grpcMetadata{
			Type:    respType,
			Headers: map[string]string{},
		},
		Body: raw,
	}
}

func jsonStr(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func jsonInt(m map[string]any, key string, def int) int {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch x := v.(type) {
	case float64:
		return int(x)
	case int:
		return x
	case int64:
		return int(x)
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
			return n
		}
	}
	return def
}

func jsonFloat(m map[string]any, key string, def float64) float64 {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch x := v.(type) {
	case float64:
		return x
	case int:
		return float64(x)
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil {
			return f
		}
	}
	return def
}

func jsonBool(m map[string]any, key string, def bool) bool {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch x := v.(type) {
	case bool:
		return x
	case string:
		if b, err := strconv.ParseBool(strings.TrimSpace(x)); err == nil {
			return b
		}
	}
	return def
}

func jsonStringMap(v any) map[string]string {
	m, ok := v.(map[string]any)
	if !ok || len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, val := range m {
		if val == nil {
			continue
		}
		if s, ok := val.(string); ok {
			out[k] = s
		} else {
			out[k] = fmt.Sprint(val)
		}
	}
	return out
}
