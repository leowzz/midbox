package nacos

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// parseV3Params merges URL query params, form body params, and optional JSON body fields
// into r.Form so Nacos 3.x callers sending either form-urlencoded or application/json work seamlessly.
func parseV3Params(r *http.Request) {
	_ = parseRequestForm(r)
	if r.Form == nil {
		r.Form = make(url.Values)
	}
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if !strings.HasPrefix(ct, "application/json") || r.Body == nil {
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxConfigBodyBytes+1024*1024))
	if err != nil || len(raw) == 0 {
		return
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return
	}
	for k, v := range obj {
		if v == nil || r.Form.Has(k) {
			continue
		}
		switch x := v.(type) {
		case string:
			r.Form.Set(k, x)
		case bool:
			r.Form.Set(k, strconv.FormatBool(x))
		case float64:
			r.Form.Set(k, strconv.FormatFloat(x, 'f', -1, 64))
		default:
			if b, err := json.Marshal(x); err == nil {
				r.Form.Set(k, string(b))
			}
		}
	}
}

// routeV3 handles Nacos 3.x unified Open APIs across /v3/client, /v3/admin, and /v3/console.
func (h *httpHandler) routeV3(w http.ResponseWriter, r *http.Request, p string) bool {
	switch p {
	// Auth
	case "/v3/auth/user/login", "/v3/admin/auth/login", "/v3/console/auth/login":
		h.handleAuthLogin(w, r)
		return true

	// Core State & Cluster
	case "/v3/admin/core/state", "/v3/console/server/state", "/v3/console/core/state":
		h.handleServerStateV3(w, r)
		return true
	case "/v3/admin/core/cluster/nodes", "/v3/console/core/cluster/nodes":
		h.handleClusterNodesV3(w, r)
		return true

	// Core Namespaces
	case "/v3/admin/core/namespace/list", "/v3/console/core/namespace/list":
		h.handleNamespaceListV2(w, r)
		return true
	case "/v3/admin/core/namespace", "/v3/console/core/namespace":
		parseV3Params(r)
		h.handleNamespaceV2(w, r)
		return true
	case "/v3/admin/core/namespace/exist", "/v3/console/core/namespace/exist":
		parseV3Params(r)
		id := paramFirst(r, "customNamespaceId", "namespaceId", "namespace")
		writeV2OK(w, h.store.NamespaceExists(id))
		return true

	// Client Config API (read-only runtime lookup)
	case "/v3/client/cs/config":
		h.handleClientConfigV3(w, r)
		return true

	// Admin & Console Config APIs
	case "/v3/admin/cs/config", "/v3/console/cs/config":
		h.handleAdminConfigV3(w, r)
		return true
	case "/v3/admin/cs/config/batchDelete", "/v3/console/cs/config/batchDelete":
		h.handleConfigBatchDeleteV3(w, r)
		return true
	case "/v3/admin/cs/config/list", "/v3/console/cs/config/list",
		"/v3/admin/cs/config/searchDetail", "/v3/console/cs/config/searchDetail":
		h.handleConfigListV3(w, r)
		return true
	case "/v3/admin/cs/history", "/v3/console/cs/history":
		h.handleConfigHistoryV2(w, r)
		return true
	case "/v3/admin/cs/history/list", "/v3/console/cs/history/list":
		h.handleConfigHistoryListV3(w, r)
		return true
	case "/v3/admin/cs/history/previous", "/v3/console/cs/history/previous":
		h.handleConfigHistoryPreviousV3(w, r)
		return true
	case "/v3/admin/cs/history/configs", "/v3/console/cs/history/configs":
		h.handleConfigHistoryConfigsV3(w, r)
		return true

	// Client Naming APIs
	case "/v3/client/ns/instance":
		parseV3Params(r)
		h.handleInstanceV2(w, r)
		return true
	case "/v3/client/ns/instance/list":
		parseV3Params(r)
		h.handleInstanceListV2(w, r)
		return true
	case "/v3/client/ns/instance/beat":
		parseV3Params(r)
		h.handleClientBeatV3(w, r)
		return true

	// Admin & Console Naming APIs
	case "/v3/admin/ns/instance", "/v3/console/ns/instance":
		parseV3Params(r)
		h.handleInstanceV2(w, r)
		return true
	case "/v3/admin/ns/instance/list", "/v3/console/ns/instance/list":
		parseV3Params(r)
		h.handleAdminInstanceListV3(w, r)
		return true
	case "/v3/admin/ns/health/instance", "/v3/console/ns/health/instance":
		parseV3Params(r)
		h.handleHealthInstanceV2(w, r)
		return true
	case "/v3/admin/ns/service", "/v3/console/ns/service":
		parseV3Params(r)
		h.handleServiceV2(w, r)
		return true
	case "/v3/admin/ns/service/list", "/v3/console/ns/service/list":
		parseV3Params(r)
		h.handleAdminServiceListV3(w, r)
		return true
	case "/v3/admin/ns/ops/metrics", "/v3/console/ns/ops/metrics":
		h.handleNamingMetricsV3(w, r)
		return true
	default:
		return false
	}
}

func (h *httpHandler) handleServerStateV3(w http.ResponseWriter, _ *http.Request) {
	writeV2OK(w, map[string]any{
		"standalone_mode":    "standalone",
		"function_mode":      nil,
		"login_page_enabled": "false",
		"version":            "3.0.0-midbox",
		"auth_enabled":       "false",
		"startup_mode":       "standalone",
		"config_retention":   true,
	})
}

func (h *httpHandler) handleClusterNodesV3(w http.ResponseWriter, r *http.Request) {
	addr := r.Host
	if addr == "" {
		addr = "127.0.0.1:8848"
	}
	writeV2OK(w, []map[string]any{
		{
			"ip":      strings.Split(addr, ":")[0],
			"port":    addr,
			"address": addr,
			"state":   "UP",
			"abilities": map[string]any{
				"remoteAbility": map[string]bool{
					"supportRemoteConnection": true,
					"grpcReportEnabled":       true,
				},
				"configAbility": map[string]bool{
					"supportRemoteMetrics": false,
				},
				"namingAbility": map[string]bool{
					"supportJraft": false,
				},
			},
			"extendInfo": map[string]any{
				"version": "3.0.0-midbox",
			},
		},
	})
}

func (h *httpHandler) handleClientConfigV3(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "GET required for /v3/client/cs/config")
		return
	}
	parseV3Params(r)
	tenant := paramFirst(r, "namespaceId", "tenant")
	group := paramFirst(r, "groupName", "group")
	dataID := paramFirst(r, "dataId")
	if strings.TrimSpace(dataID) == "" {
		h.recordErr()
		writeV2Error(w, http.StatusBadRequest, 20001, "dataId is required")
		return
	}
	item, ok := h.store.GetConfig(tenant, group, dataID)
	if !ok {
		writeV2Error(w, http.StatusNotFound, 20004, "config data not exist")
		return
	}
	w.Header().Set("Content-MD5", item.MD5)
	w.Header().Set("Config-Type", item.Type)
	writeV2OK(w, map[string]any{
		"content":          item.Content,
		"md5":              item.MD5,
		"contentType":      strings.ToUpper(item.Type),
		"encryptedDataKey": item.EncryptedDataKey,
		"lastModified":     item.UpdatedAt.UnixMilli(),
		"beta":             false,
	})
}

func (h *httpHandler) handleAdminConfigV3(w http.ResponseWriter, r *http.Request) {
	parseV3Params(r)
	switch r.Method {
	case http.MethodGet:
		tenant := paramFirst(r, "namespaceId", "tenant")
		group := paramFirst(r, "groupName", "group")
		dataID := paramFirst(r, "dataId")
		if strings.TrimSpace(dataID) == "" {
			h.recordErr()
			writeV2Error(w, http.StatusBadRequest, 20001, "dataId is required")
			return
		}
		item, ok := h.store.GetConfig(tenant, group, dataID)
		if !ok {
			writeV2Error(w, http.StatusNotFound, 20004, "config data not exist")
			return
		}
		writeV2OK(w, formatConfigV3Item(*item))

	case http.MethodPost:
		content, _ := paramPresent(r, "content")
		_, err := h.store.PublishConfig(PublishConfigInput{
			Tenant:           paramFirst(r, "namespaceId", "tenant"),
			Group:            paramFirst(r, "groupName", "group"),
			DataID:           paramFirst(r, "dataId"),
			Content:          content,
			Type:             paramFirst(r, "type"),
			Desc:             paramFirst(r, "desc"),
			AppName:          paramFirst(r, "appName"),
			Tags:             paramFirst(r, "configTags", "config_tags", "tags"),
			EncryptedDataKey: paramFirst(r, "encryptedDataKey"),
			ExpectedMD5:      paramFirst(r, "md5"),
			SrcUser:          paramFirst(r, "srcUser", "username"),
			SrcIP:            clientIP(r),
		})
		if err != nil {
			h.recordErr()
			status := http.StatusBadRequest
			code := 20001
			if errors.Is(err, ErrCASConflict) {
				status = http.StatusConflict
				code = 20006
			}
			writeV2Error(w, status, code, err.Error())
			return
		}
		writeV2OK(w, true)

	case http.MethodDelete:
		if _, err := h.store.DeleteConfig(
			paramFirst(r, "namespaceId", "tenant"),
			paramFirst(r, "groupName", "group"),
			paramFirst(r, "dataId"),
			paramFirst(r, "username"),
			clientIP(r),
		); err != nil {
			h.recordErr()
			writeV2Error(w, http.StatusBadRequest, 20001, err.Error())
			return
		}
		writeV2OK(w, true)

	default:
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "method not allowed")
	}
}

func (h *httpHandler) handleConfigBatchDeleteV3(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete && r.Method != http.MethodPost {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "DELETE or POST required")
		return
	}
	parseV3Params(r)
	rawIDs := strings.TrimSpace(paramFirst(r, "ids"))
	if rawIDs == "" {
		writeV2Error(w, http.StatusBadRequest, 20001, "ids is required")
		return
	}
	deleted := 0
	for _, part := range strings.Split(rawIDs, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, err := strconv.ParseInt(part, 10, 64)
		if err != nil {
			continue
		}
		if ok, _ := h.store.DeleteConfigByID(id, paramFirst(r, "username"), clientIP(r)); ok {
			deleted++
		}
	}
	writeV2OK(w, map[string]any{
		"deleted": deleted,
		"success": true,
	})
}

func (h *httpHandler) handleConfigListV3(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "GET required")
		return
	}
	parseV3Params(r)
	tenant := paramFirst(r, "namespaceId", "tenant")
	group := paramFirst(r, "groupName", "group")
	dataID := paramFirst(r, "dataId")
	search := strings.TrimSpace(paramFirst(r, "search"))
	blur := !strings.EqualFold(search, "accurate")
	pageNo := paramInt(r, 1, "pageNo")
	pageSize := paramInt(r, 20, "pageSize")

	items, total := h.store.ListConfigs(tenant, group, dataID, paramFirst(r, "configDetail"), blur, pageNo, pageSize)
	pageItems := make([]map[string]any, 0, len(items))
	for _, item := range items {
		pageItems = append(pageItems, formatConfigV3Item(item))
	}
	writeV2OK(w, map[string]any{
		"totalCount":     total,
		"pageNumber":     pageNo,
		"pagesAvailable": (total + pageSize - 1) / pageSize,
		"pageItems":      pageItems,
	})
}

func (h *httpHandler) handleConfigHistoryListV3(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "GET required")
		return
	}
	parseV3Params(r)
	pageNo := paramInt(r, 1, "pageNo")
	pageSize := paramInt(r, 20, "pageSize")
	list, total := h.store.ListConfigHistory(
		paramFirst(r, "namespaceId", "tenant"),
		paramFirst(r, "groupName", "group"),
		paramFirst(r, "dataId"),
		pageNo,
		pageSize,
	)
	items := make([]map[string]any, 0, len(list))
	for _, it := range list {
		items = append(items, formatHistoryV3Item(it))
	}
	writeV2OK(w, map[string]any{
		"totalCount":     total,
		"pageNumber":     pageNo,
		"pagesAvailable": (total + pageSize - 1) / pageSize,
		"pageItems":      items,
	})
}

func (h *httpHandler) handleConfigHistoryPreviousV3(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "GET required")
		return
	}
	parseV3Params(r)
	nid, err := strconv.ParseInt(strings.TrimSpace(paramFirst(r, "id", "nid")), 10, 64)
	if err != nil {
		writeV2Error(w, http.StatusBadRequest, 20001, "invalid id")
		return
	}
	prev, ok := h.store.GetPreviousHistory(nid)
	if !ok {
		writeV2Error(w, http.StatusNotFound, 20004, "previous history not found")
		return
	}
	writeV2OK(w, formatHistoryV3Item(*prev))
}

func (h *httpHandler) handleConfigHistoryConfigsV3(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "GET required")
		return
	}
	parseV3Params(r)
	items, _ := h.store.ListConfigs(paramFirst(r, "namespaceId", "tenant"), "", "", "", false, 1, 500)
	out := make([]map[string]any, 0, len(items))
	for _, item := range items {
		out = append(out, map[string]any{
			"id":          item.ID,
			"dataId":      item.DataID,
			"groupName":   item.Group,
			"namespaceId": item.Tenant,
			"type":        item.Type,
		})
	}
	writeV2OK(w, out)
}

func (h *httpHandler) handleClientBeatV3(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut && r.Method != http.MethodPost {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "PUT required")
		return
	}
	weight, _ := paramFloat(r, 1.0, "weight")
	code, err := h.store.HandleBeat(
		paramFirst(r, "namespaceId", "tenant"),
		paramFirst(r, "groupName", "group"),
		paramFirst(r, "serviceName"),
		paramFirst(r, "ip"),
		paramInt(r, 0, "port"),
		paramFirst(r, "clusterName", "cluster"),
		weight,
		parseMetadataParam(paramFirst(r, "metadata")),
		true,
	)
	if err != nil {
		h.recordErr()
		writeV2Error(w, http.StatusBadRequest, 20001, err.Error())
		return
	}
	writeV2OK(w, map[string]any{
		"clientBeatInterval": DefaultClientBeatMillis,
		"code":               code,
		"lightBeatEnabled":   true,
	})
}

func (h *httpHandler) handleAdminInstanceListV3(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "GET required")
		return
	}
	healthyOnly, _ := paramBool(r, false, "healthyOnly")
	info := h.store.QueryServiceInfo(
		paramFirst(r, "namespaceId", "tenant"),
		paramFirst(r, "groupName", "group"),
		paramFirst(r, "serviceName"),
		paramFirst(r, "clusterName", "clusters"),
		healthyOnly,
	)
	writeV2OK(w, info.Hosts)
}

func (h *httpHandler) handleAdminServiceListV3(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "GET required")
		return
	}
	pageNo := paramInt(r, 1, "pageNo")
	pageSize := paramInt(r, 50, "pageSize")
	list, total := h.store.ListServices(
		paramFirst(r, "namespaceId", "tenant"),
		paramFirst(r, "groupNameParam", "groupName", "group"),
		paramFirst(r, "serviceNameParam", "serviceName"),
		pageNo,
		pageSize,
	)
	pageItems := make([]map[string]any, 0, len(list))
	names := make([]string, 0, len(list))
	for _, s := range list {
		names = append(names, s.ServiceName)
		pageItems = append(pageItems, map[string]any{
			"name":                 s.ServiceName,
			"groupName":            s.GroupName,
			"namespaceId":          s.NamespaceID,
			"clusterCount":         s.ClusterCount,
			"ipCount":              s.InstanceCount,
			"healthyInstanceCount": s.HealthyInstanceCount,
			"triggerFlag":          false,
		})
	}
	writeV2OK(w, map[string]any{
		"totalCount":     total,
		"pageNumber":     pageNo,
		"pagesAvailable": (total + pageSize - 1) / pageSize,
		"pageItems":      pageItems,
		"count":          total,
		"services":       names,
	})
}

func (h *httpHandler) handleNamingMetricsV3(w http.ResponseWriter, _ *http.Request) {
	_, cfgCount, svcCount, instCount, healthyCount, _ := h.store.Stats()
	writeV2OK(w, map[string]any{
		"status":               "UP",
		"serviceCount":         svcCount,
		"instanceCount":        instCount,
		"healthyInstanceCount": healthyCount,
		"configCount":          cfgCount,
	})
}

func formatConfigV3Item(c ConfigItem) map[string]any {
	return map[string]any{
		"id":               strconv.FormatInt(c.ID, 10),
		"dataId":           c.DataID,
		"groupName":        c.Group,
		"group":            c.Group,
		"namespaceId":      c.Tenant,
		"tenant":           c.Tenant,
		"content":          c.Content,
		"md5":              c.MD5,
		"encryptedDataKey": c.EncryptedDataKey,
		"appName":          c.AppName,
		"type":             c.Type,
		"desc":             c.Desc,
		"configTags":       c.Tags,
		"createTime":       c.CreatedAt.UnixMilli(),
		"modifyTime":       c.UpdatedAt.UnixMilli(),
	}
}

func formatHistoryV3Item(h ConfigHistory) map[string]any {
	return map[string]any{
		"id":               strconv.FormatInt(h.ID, 10),
		"lastId":           -1,
		"dataId":           h.DataID,
		"groupName":        h.Group,
		"group":            h.Group,
		"namespaceId":      h.Tenant,
		"tenant":           h.Tenant,
		"appName":          h.AppName,
		"md5":              h.MD5,
		"content":          h.Content,
		"type":             h.Type,
		"srcIp":            h.SrcIP,
		"srcUser":          h.SrcUser,
		"opType":           h.OpType,
		"createdTime":      h.CreatedAt.UTC().Format("2006-01-02T15:04:05.000+00:00"),
		"lastModifiedTime": h.UpdatedAt.UTC().Format("2006-01-02T15:04:05.000+00:00"),
	}
}
