package nacos

import (
	"encoding/json"
	"net/http"
	"strings"
)

func parseMetadataParam(raw string) map[string]string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		if v == nil {
			continue
		}
		if s, ok := v.(string); ok {
			out[k] = s
		} else if b, err := json.Marshal(v); err == nil {
			out[k] = string(b)
		}
	}
	return out
}

func readInstanceInput(r *http.Request) RegisterInstanceInput {
	weight, hasWeight := paramFloat(r, 1.0, "weight")
	healthy, hasHealthy := paramBool(r, true, "healthy")
	enabled, hasEnabled := paramBool(r, true, "enabled")
	ephemeral, hasEphem := paramBool(r, true, "ephemeral")
	return RegisterInstanceInput{
		NamespaceID: paramFirst(r, "namespaceId", "tenant"),
		GroupName:   paramFirst(r, "groupName", "group"),
		ServiceName: paramFirst(r, "serviceName"),
		IP:          paramFirst(r, "ip"),
		Port:        paramInt(r, 0, "port"),
		Weight:      weight,
		HasWeight:   hasWeight,
		Healthy:     healthy,
		HasHealthy:  hasHealthy,
		Enabled:     enabled,
		HasEnabled:  hasEnabled,
		Ephemeral:   ephemeral,
		HasEphem:    hasEphem,
		ClusterName: paramFirst(r, "clusterName", "cluster"),
		Metadata:    parseMetadataParam(paramFirst(r, "metadata")),
	}
}

// --- Naming Service HTTP v1 ---

func (h *httpHandler) handleInstanceV1(w http.ResponseWriter, r *http.Request) {
	_ = parseRequestForm(r)
	switch r.Method {
	case http.MethodPost:
		if _, err := h.store.RegisterInstance(readInstanceInput(r)); err != nil {
			h.recordErr()
			writePlain(w, http.StatusBadRequest, err.Error())
			return
		}
		writePlain(w, http.StatusOK, "ok")

	case http.MethodPut:
		if _, err := h.store.UpdateInstance(readInstanceInput(r)); err != nil {
			h.recordErr()
			writePlain(w, http.StatusBadRequest, err.Error())
			return
		}
		writePlain(w, http.StatusOK, "ok")

	case http.MethodDelete:
		_, err := h.store.DeregisterInstance(
			paramFirst(r, "namespaceId", "tenant"),
			paramFirst(r, "groupName", "group"),
			paramFirst(r, "serviceName"),
			paramFirst(r, "ip"),
			paramInt(r, 0, "port"),
			paramFirst(r, "clusterName", "cluster"),
		)
		if err != nil {
			h.recordErr()
			writePlain(w, http.StatusBadRequest, err.Error())
			return
		}
		writePlain(w, http.StatusOK, "ok")

	case http.MethodGet:
		inst, ok := h.store.GetInstance(
			paramFirst(r, "namespaceId", "tenant"),
			paramFirst(r, "groupName", "group"),
			paramFirst(r, "serviceName"),
			paramFirst(r, "ip"),
			paramInt(r, 0, "port"),
			paramFirst(r, "clusterName", "cluster"),
		)
		if !ok {
			writePlain(w, http.StatusNotFound, "instance not found")
			return
		}
		writeJSON(w, http.StatusOK, inst)

	default:
		writePlain(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (h *httpHandler) handleInstanceListV1(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writePlain(w, http.StatusMethodNotAllowed, "GET required")
		return
	}
	_ = parseRequestForm(r)
	svcName := paramFirst(r, "serviceName")
	if strings.TrimSpace(svcName) == "" {
		h.recordErr()
		writePlain(w, http.StatusBadRequest, "serviceName is required")
		return
	}
	healthyOnly, _ := paramBool(r, false, "healthyOnly")
	info := h.store.QueryServiceInfo(
		paramFirst(r, "namespaceId", "tenant"),
		paramFirst(r, "groupName", "group"),
		svcName,
		paramFirst(r, "clusters"),
		healthyOnly,
	)
	writeJSON(w, http.StatusOK, info)
}

func (h *httpHandler) handleInstanceBeatV1(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut && r.Method != http.MethodPost {
		writePlain(w, http.StatusMethodNotAllowed, "PUT required")
		return
	}
	_ = parseRequestForm(r)
	ns := paramFirst(r, "namespaceId", "tenant")
	group := paramFirst(r, "groupName", "group")
	svcName := paramFirst(r, "serviceName")
	ip := paramFirst(r, "ip")
	port := paramInt(r, 0, "port")
	cluster := paramFirst(r, "clusterName", "cluster")
	weight := 1.0
	var meta map[string]string
	hasFullBeat := false

	if rawBeat := strings.TrimSpace(paramFirst(r, "beat")); rawBeat != "" {
		var beat struct {
			IP          string            `json:"ip"`
			Port        int               `json:"port"`
			Weight      float64           `json:"weight"`
			Cluster     string            `json:"cluster"`
			ServiceName string            `json:"serviceName"`
			Metadata    map[string]string `json:"metadata"`
		}
		if err := json.Unmarshal([]byte(rawBeat), &beat); err == nil {
			hasFullBeat = true
			if ip == "" {
				ip = beat.IP
			}
			if port == 0 {
				port = beat.Port
			}
			if cluster == "" {
				cluster = beat.Cluster
			}
			if svcName == "" {
				svcName = beat.ServiceName
			}
			if beat.Weight > 0 {
				weight = beat.Weight
			}
			meta = beat.Metadata
		}
	}

	code, err := h.store.HandleBeat(ns, group, svcName, ip, port, cluster, weight, meta, hasFullBeat)
	if err != nil {
		h.recordErr()
		writePlain(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"clientBeatInterval": DefaultClientBeatMillis,
		"code":               code,
		"lightBeatEnabled":   true,
	})
}

func (h *httpHandler) handleServiceV1(w http.ResponseWriter, r *http.Request) {
	_ = parseRequestForm(r)
	ns := paramFirst(r, "namespaceId", "tenant")
	group := paramFirst(r, "groupName", "group")
	svcName := paramFirst(r, "serviceName")

	switch r.Method {
	case http.MethodPost, http.MethodPut:
		pt, _ := paramFloat(r, 0, "protectThreshold")
		meta := parseMetadataParam(paramFirst(r, "metadata"))
		if _, err := h.store.CreateOrUpdateService(ns, group, svcName, pt, meta); err != nil {
			h.recordErr()
			writePlain(w, http.StatusBadRequest, err.Error())
			return
		}
		writePlain(w, http.StatusOK, "ok")

	case http.MethodDelete:
		if err := h.store.DeleteService(ns, group, svcName, false); err != nil {
			h.recordErr()
			writePlain(w, http.StatusBadRequest, err.Error())
			return
		}
		writePlain(w, http.StatusOK, "ok")

	case http.MethodGet:
		svc, hosts, ok := h.store.GetServiceDetail(ns, group, svcName)
		if !ok {
			writePlain(w, http.StatusNotFound, "service not found")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"namespaceId":      svc.NamespaceID,
			"groupName":        svc.GroupName,
			"name":             svc.ServiceName,
			"protectThreshold": svc.ProtectThreshold,
			"metadata":         svc.Metadata,
			"clusters":         collectClusterNames(hosts),
		})

	default:
		writePlain(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (h *httpHandler) handleServiceListV1(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writePlain(w, http.StatusMethodNotAllowed, "GET required")
		return
	}
	_ = parseRequestForm(r)
	ns := paramFirst(r, "namespaceId", "tenant")
	group := paramFirst(r, "groupName", "group")
	pageNo := paramInt(r, 1, "pageNo")
	pageSize := paramInt(r, 100, "pageSize")

	list, total := h.store.ListServices(ns, group, "", pageNo, pageSize)
	doms := make([]string, 0, len(list))
	for _, s := range list {
		doms = append(doms, s.ServiceName)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"count": total,
		"doms":  doms,
	})
}

func (h *httpHandler) handleCatalogServicesV1(w http.ResponseWriter, r *http.Request) {
	_ = parseRequestForm(r)
	ns := paramFirst(r, "namespaceId", "tenant")
	group := paramFirst(r, "groupNameParam", "groupName")
	query := paramFirst(r, "serviceNameParam", "serviceName")
	pageNo := paramInt(r, 1, "pageNo")
	pageSize := paramInt(r, 50, "pageSize")

	list, total := h.store.ListServices(ns, group, query, pageNo, pageSize)
	items := make([]map[string]any, 0, len(list))
	for _, s := range list {
		items = append(items, map[string]any{
			"name":                 s.ServiceName,
			"groupName":            s.GroupName,
			"clusterCount":         s.ClusterCount,
			"ipCount":              s.InstanceCount,
			"healthyInstanceCount": s.HealthyInstanceCount,
			"triggerFlag":          false,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"count":       total,
		"serviceList": items,
	})
}

func (h *httpHandler) handleCatalogInstancesV1(w http.ResponseWriter, r *http.Request) {
	_ = parseRequestForm(r)
	info := h.store.QueryServiceInfo(
		paramFirst(r, "namespaceId", "tenant"),
		paramFirst(r, "groupName", "group"),
		paramFirst(r, "serviceName"),
		paramFirst(r, "clusterName", "clusters"),
		false,
	)
	writeJSON(w, http.StatusOK, map[string]any{
		"count": len(info.Hosts),
		"list":  info.Hosts,
	})
}

func (h *httpHandler) handleHealthInstanceV1(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut {
		writePlain(w, http.StatusMethodNotAllowed, "PUT required")
		return
	}
	_ = parseRequestForm(r)
	if _, err := h.store.UpdateInstance(readInstanceInput(r)); err != nil {
		h.recordErr()
		writePlain(w, http.StatusBadRequest, err.Error())
		return
	}
	writePlain(w, http.StatusOK, "ok")
}

// --- Naming Service HTTP v2 ---

func (h *httpHandler) handleInstanceV2(w http.ResponseWriter, r *http.Request) {
	_ = parseRequestForm(r)
	switch r.Method {
	case http.MethodPost:
		if _, err := h.store.RegisterInstance(readInstanceInput(r)); err != nil {
			h.recordErr()
			writeV2Error(w, http.StatusBadRequest, 20001, err.Error())
			return
		}
		writeV2OK(w, "ok")
	case http.MethodPut:
		if _, err := h.store.UpdateInstance(readInstanceInput(r)); err != nil {
			h.recordErr()
			writeV2Error(w, http.StatusBadRequest, 20001, err.Error())
			return
		}
		writeV2OK(w, "ok")
	case http.MethodDelete:
		if _, err := h.store.DeregisterInstance(
			paramFirst(r, "namespaceId", "tenant"),
			paramFirst(r, "groupName", "group"),
			paramFirst(r, "serviceName"),
			paramFirst(r, "ip"),
			paramInt(r, 0, "port"),
			paramFirst(r, "clusterName", "cluster"),
		); err != nil {
			h.recordErr()
			writeV2Error(w, http.StatusBadRequest, 20001, err.Error())
			return
		}
		writeV2OK(w, "ok")
	case http.MethodGet:
		inst, ok := h.store.GetInstance(
			paramFirst(r, "namespaceId", "tenant"),
			paramFirst(r, "groupName", "group"),
			paramFirst(r, "serviceName"),
			paramFirst(r, "ip"),
			paramInt(r, 0, "port"),
			paramFirst(r, "clusterName", "cluster"),
		)
		if !ok {
			writeV2Error(w, http.StatusNotFound, 20004, "instance not found")
			return
		}
		writeV2OK(w, inst)
	default:
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "method not allowed")
	}
}

func (h *httpHandler) handleInstanceListV2(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "GET required")
		return
	}
	_ = parseRequestForm(r)
	healthyOnly, _ := paramBool(r, false, "healthyOnly")
	info := h.store.QueryServiceInfo(
		paramFirst(r, "namespaceId", "tenant"),
		paramFirst(r, "groupName", "group"),
		paramFirst(r, "serviceName"),
		paramFirst(r, "clusters"),
		healthyOnly,
	)
	writeV2OK(w, info)
}

func (h *httpHandler) handleServiceV2(w http.ResponseWriter, r *http.Request) {
	_ = parseRequestForm(r)
	ns := paramFirst(r, "namespaceId", "tenant")
	group := paramFirst(r, "groupName", "group")
	svcName := paramFirst(r, "serviceName")

	switch r.Method {
	case http.MethodPost, http.MethodPut:
		pt, _ := paramFloat(r, 0, "protectThreshold")
		meta := parseMetadataParam(paramFirst(r, "metadata"))
		if _, err := h.store.CreateOrUpdateService(ns, group, svcName, pt, meta); err != nil {
			h.recordErr()
			writeV2Error(w, http.StatusBadRequest, 20001, err.Error())
			return
		}
		writeV2OK(w, "ok")
	case http.MethodDelete:
		if err := h.store.DeleteService(ns, group, svcName, false); err != nil {
			h.recordErr()
			writeV2Error(w, http.StatusBadRequest, 20001, err.Error())
			return
		}
		writeV2OK(w, "ok")
	case http.MethodGet:
		svc, hosts, ok := h.store.GetServiceDetail(ns, group, svcName)
		if !ok {
			writeV2Error(w, http.StatusNotFound, 20004, "service not found")
			return
		}
		writeV2OK(w, map[string]any{
			"namespace":        svc.NamespaceID,
			"groupName":        svc.GroupName,
			"serviceName":      svc.ServiceName,
			"protectThreshold": svc.ProtectThreshold,
			"metadata":         svc.Metadata,
			"clusters":         collectClusterNames(hosts),
		})
	default:
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "method not allowed")
	}
}

func (h *httpHandler) handleServiceListV2(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "GET required")
		return
	}
	_ = parseRequestForm(r)
	pageNo := paramInt(r, 1, "pageNo")
	pageSize := paramInt(r, 100, "pageSize")
	list, total := h.store.ListServices(
		paramFirst(r, "namespaceId", "tenant"),
		paramFirst(r, "groupName", "group"),
		"",
		pageNo,
		pageSize,
	)
	names := make([]string, 0, len(list))
	for _, s := range list {
		names = append(names, s.ServiceName)
	}
	writeV2OK(w, map[string]any{
		"count":    total,
		"services": names,
	})
}

func (h *httpHandler) handleHealthInstanceV2(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "PUT required")
		return
	}
	_ = parseRequestForm(r)
	if _, err := h.store.UpdateInstance(readInstanceInput(r)); err != nil {
		h.recordErr()
		writeV2Error(w, http.StatusBadRequest, 20001, err.Error())
		return
	}
	writeV2OK(w, "ok")
}

func collectClusterNames(hosts []*Instance) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, inst := range hosts {
		if _, ok := seen[inst.ClusterName]; !ok {
			seen[inst.ClusterName] = struct{}{}
			out = append(out, inst.ClusterName)
		}
	}
	return out
}
