package nacos

import (
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// --- Config Service HTTP v1 ---

func (h *httpHandler) handleConfigsV1(w http.ResponseWriter, r *http.Request) {
	_ = parseRequestForm(r)
	switch r.Method {
	case http.MethodGet:
		if searchMode := strings.TrimSpace(paramFirst(r, "search")); searchMode != "" {
			h.handleSearchConfigsV1(w, r, strings.EqualFold(searchMode, "blur"))
			return
		}
		tenant := paramFirst(r, "tenant", "namespaceId")
		group := paramFirst(r, "group")
		dataID := paramFirst(r, "dataId")
		if strings.TrimSpace(dataID) == "" {
			h.recordErr()
			writePlain(w, http.StatusBadRequest, "dataId is required")
			return
		}
		item, ok := h.store.GetConfig(tenant, group, dataID)
		if !ok {
			writePlain(w, http.StatusNotFound, "config data not exist")
			return
		}
		w.Header().Set("Content-Type", contentTypeForConfig(item.Type))
		w.Header().Set("Content-MD5", item.MD5)
		w.Header().Set("Config-Type", item.Type)
		w.Header().Set("Last-Modified", item.UpdatedAt.UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(item.Content))

	case http.MethodPost:
		dataID := paramFirst(r, "dataId")
		group := paramFirst(r, "group")
		tenant := paramFirst(r, "tenant", "namespaceId")
		content, hasContent := paramPresent(r, "content")
		if !hasContent {
			content = ""
		}
		_, err := h.store.PublishConfig(PublishConfigInput{
			Tenant:           tenant,
			Group:            group,
			DataID:           dataID,
			Content:          content,
			Type:             paramFirst(r, "type"),
			Desc:             paramFirst(r, "desc"),
			AppName:          paramFirst(r, "appName"),
			Tags:             paramFirst(r, "config_tags", "tags"),
			EncryptedDataKey: paramFirst(r, "encryptedDataKey"),
			ExpectedMD5:      expectedMD5Param(r),
			SrcUser:          paramFirst(r, "src_user", "username"),
			SrcIP:            clientIP(r),
		})
		if err != nil {
			h.recordErr()
			status := http.StatusBadRequest
			if errors.Is(err, ErrCASConflict) {
				status = http.StatusConflict
			}
			writePlain(w, status, err.Error())
			return
		}
		writePlain(w, http.StatusOK, "true")

	case http.MethodDelete:
		tenant := paramFirst(r, "tenant", "namespaceId")
		group := paramFirst(r, "group")
		dataID := paramFirst(r, "dataId")
		if _, err := h.store.DeleteConfig(tenant, group, dataID, paramFirst(r, "username"), clientIP(r)); err != nil {
			h.recordErr()
			writePlain(w, http.StatusBadRequest, err.Error())
			return
		}
		writePlain(w, http.StatusOK, "true")

	default:
		writePlain(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (h *httpHandler) handleSearchConfigsV1(w http.ResponseWriter, r *http.Request, blur bool) {
	tenant := paramFirst(r, "tenant", "namespaceId")
	group := paramFirst(r, "group")
	dataID := paramFirst(r, "dataId")
	pageNo := paramInt(r, 1, "pageNo")
	pageSize := paramInt(r, 10, "pageSize")

	items, total := h.store.ListConfigs(tenant, group, dataID, "", blur, pageNo, pageSize)
	pageItems := make([]map[string]any, 0, len(items))
	for _, item := range items {
		pageItems = append(pageItems, formatConfigPageItem(item))
	}
	pages := (total + pageSize - 1) / pageSize
	if pages == 0 && total > 0 {
		pages = 1
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"totalCount":     total,
		"pageNumber":     pageNo,
		"pagesAvailable": pages,
		"pageItems":      pageItems,
	})
}

type listenEntry struct {
	DataID string
	Group  string
	MD5    string
	Tenant string
}

func parseListeningConfigs(raw string) []listenEntry {
	if raw == "" {
		return nil
	}
	records := strings.Split(raw, "\x01")
	out := make([]listenEntry, 0, len(records))
	for _, rec := range records {
		if rec == "" {
			continue
		}
		fields := strings.Split(rec, "\x02")
		if len(fields) < 3 {
			continue
		}
		entry := listenEntry{
			DataID: fields[0],
			Group:  normalizeGroup(fields[1]),
			MD5:    fields[2],
		}
		if len(fields) >= 4 {
			entry.Tenant = normalizeConfigTenant(fields[3])
		}
		out = append(out, entry)
	}
	return out
}

func encodeChangedConfigs(entries []listenEntry) string {
	if len(entries) == 0 {
		return ""
	}
	var sb strings.Builder
	for _, e := range entries {
		sb.WriteString(e.DataID)
		sb.WriteByte(0x02)
		sb.WriteString(e.Group)
		if e.Tenant != "" {
			sb.WriteByte(0x02)
			sb.WriteString(e.Tenant)
		}
		sb.WriteByte(0x01)
	}
	return url.QueryEscape(sb.String())
}

func (h *httpHandler) checkChangedEntries(entries []listenEntry) []listenEntry {
	var changed []listenEntry
	for _, e := range entries {
		item, ok := h.store.GetConfig(e.Tenant, e.Group, e.DataID)
		currentMD5 := ""
		if ok {
			currentMD5 = item.MD5
		}
		if !strings.EqualFold(currentMD5, e.MD5) {
			changed = append(changed, e)
		}
	}
	return changed
}

func (h *httpHandler) handleConfigListenerV1(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writePlain(w, http.StatusMethodNotAllowed, "POST required")
		return
	}
	_ = parseRequestForm(r)
	raw := paramFirst(r, "Listening-Configs")
	entries := parseListeningConfigs(raw)
	if len(entries) == 0 {
		writePlain(w, http.StatusOK, "")
		return
	}

	// Fast path: check immediate diff.
	if changed := h.checkChangedEntries(entries); len(changed) > 0 {
		writePlain(w, http.StatusOK, encodeChangedConfigs(changed))
		return
	}

	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Long-Pulling-Timeout-No-Hangup")), "true") {
		writePlain(w, http.StatusOK, "")
		return
	}

	timeoutMs := 30000
	if rawTimeout := strings.TrimSpace(r.Header.Get("Long-Pulling-Timeout")); rawTimeout != "" {
		if parsed, err := strconv.Atoi(rawTimeout); err == nil && parsed > 0 {
			timeoutMs = parsed
		}
	}
	if timeoutMs > 60000 {
		timeoutMs = 60000
	}
	// Nacos subtracts 500ms server-side headroom when timeout > 1s so client never times out first.
	waitDur := time.Duration(timeoutMs) * time.Millisecond
	if waitDur > 1500*time.Millisecond {
		waitDur -= 500 * time.Millisecond
	}

	// Subscribe BEFORE re-checking to prevent missed updates between check and subscribe.
	subID, ch := h.store.SubscribeConfigEvents()
	defer h.store.UnsubscribeConfigEvents(subID)

	if changed := h.checkChangedEntries(entries); len(changed) > 0 {
		writePlain(w, http.StatusOK, encodeChangedConfigs(changed))
		return
	}

	watched := make(map[ConfigKey]listenEntry, len(entries))
	for _, e := range entries {
		watched[ConfigKey{Tenant: e.Tenant, Group: e.Group, DataID: e.DataID}] = e
	}

	h.activeLongPolls.Add(1)
	defer h.activeLongPolls.Add(-1)

	timer := time.NewTimer(waitDur)
	defer timer.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-timer.C:
			writePlain(w, http.StatusOK, "")
			return
		case ev, ok := <-ch:
			if !ok {
				writePlain(w, http.StatusOK, "")
				return
			}
			key := ConfigKey{Tenant: ev.Tenant, Group: ev.Group, DataID: ev.DataID}
			if e, match := watched[key]; match {
				if changed := h.checkChangedEntries([]listenEntry{e}); len(changed) > 0 {
					writePlain(w, http.StatusOK, encodeChangedConfigs(changed))
					return
				}
			}
		}
	}
}

func (h *httpHandler) handleConfigHistoryV1(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writePlain(w, http.StatusMethodNotAllowed, "GET required")
		return
	}
	_ = parseRequestForm(r)
	if nidStr := strings.TrimSpace(paramFirst(r, "nid")); nidStr != "" {
		nid, err := strconv.ParseInt(nidStr, 10, 64)
		if err != nil {
			writePlain(w, http.StatusBadRequest, "invalid nid")
			return
		}
		item, ok := h.store.GetHistoryByID(nid)
		if !ok {
			writePlain(w, http.StatusNotFound, "history not found")
			return
		}
		writeJSON(w, http.StatusOK, formatHistoryItem(*item))
		return
	}

	tenant := paramFirst(r, "tenant", "namespaceId")
	group := paramFirst(r, "group")
	dataID := paramFirst(r, "dataId")
	pageNo := paramInt(r, 1, "pageNo")
	pageSize := paramInt(r, 20, "pageSize")

	list, total := h.store.ListConfigHistory(tenant, group, dataID, pageNo, pageSize)
	items := make([]map[string]any, 0, len(list))
	for _, it := range list {
		items = append(items, formatHistoryItem(it))
	}
	pages := (total + pageSize - 1) / pageSize
	writeJSON(w, http.StatusOK, map[string]any{
		"totalCount":     total,
		"pageNumber":     pageNo,
		"pagesAvailable": pages,
		"pageItems":      items,
	})
}

func (h *httpHandler) handleConfigHistoryPreviousV1(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writePlain(w, http.StatusMethodNotAllowed, "GET required")
		return
	}
	_ = parseRequestForm(r)
	nid, err := strconv.ParseInt(strings.TrimSpace(paramFirst(r, "id", "nid")), 10, 64)
	if err != nil {
		writePlain(w, http.StatusBadRequest, "invalid id")
		return
	}
	prev, ok := h.store.GetPreviousHistory(nid)
	if !ok {
		writePlain(w, http.StatusNotFound, "previous history not found")
		return
	}
	writeJSON(w, http.StatusOK, formatHistoryItem(*prev))
}

// --- Config Service HTTP v2 ---

func (h *httpHandler) handleConfigsV2(w http.ResponseWriter, r *http.Request) {
	_ = parseRequestForm(r)
	switch r.Method {
	case http.MethodGet:
		tenant := paramFirst(r, "namespaceId", "tenant")
		group := paramFirst(r, "group")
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
		writeV2OK(w, item.Content)

	case http.MethodPost:
		content, _ := paramPresent(r, "content")
		_, err := h.store.PublishConfig(PublishConfigInput{
			Tenant:           paramFirst(r, "namespaceId", "tenant"),
			Group:            paramFirst(r, "group"),
			DataID:           paramFirst(r, "dataId"),
			Content:          content,
			Type:             paramFirst(r, "type"),
			Desc:             paramFirst(r, "desc"),
			AppName:          paramFirst(r, "appName"),
			Tags:             paramFirst(r, "configTags", "config_tags", "tags"),
			EncryptedDataKey: paramFirst(r, "encryptedDataKey"),
			ExpectedMD5:      expectedMD5Param(r),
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
			paramFirst(r, "group"),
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

func (h *httpHandler) handleConfigHistoryV2(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "GET required")
		return
	}
	_ = parseRequestForm(r)
	nid, err := strconv.ParseInt(strings.TrimSpace(paramFirst(r, "nid")), 10, 64)
	if err != nil {
		writeV2Error(w, http.StatusBadRequest, 20001, "invalid nid")
		return
	}
	item, ok := h.store.GetHistoryByID(nid)
	if !ok {
		writeV2Error(w, http.StatusNotFound, 20004, "history not found")
		return
	}
	writeV2OK(w, formatHistoryItem(*item))
}

func (h *httpHandler) handleConfigHistoryListV2(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "GET required")
		return
	}
	_ = parseRequestForm(r)
	pageNo := paramInt(r, 1, "pageNo")
	pageSize := paramInt(r, 20, "pageSize")
	list, total := h.store.ListConfigHistory(
		paramFirst(r, "namespaceId", "tenant"),
		paramFirst(r, "group"),
		paramFirst(r, "dataId"),
		pageNo,
		pageSize,
	)
	items := make([]map[string]any, 0, len(list))
	for _, it := range list {
		items = append(items, formatHistoryItem(it))
	}
	writeV2OK(w, map[string]any{
		"totalCount":     total,
		"pageNumber":     pageNo,
		"pagesAvailable": (total + pageSize - 1) / pageSize,
		"pageItems":      items,
	})
}

func formatConfigPageItem(c ConfigItem) map[string]any {
	return map[string]any{
		"id":               strconv.FormatInt(c.ID, 10),
		"dataId":           c.DataID,
		"group":            c.Group,
		"content":          c.Content,
		"md5":              c.MD5,
		"encryptedDataKey": c.EncryptedDataKey,
		"tenant":           c.Tenant,
		"appName":          c.AppName,
		"type":             c.Type,
		"desc":             c.Desc,
		"configTags":       c.Tags,
		"createTime":       c.CreatedAt.UnixMilli(),
		"modifyTime":       c.UpdatedAt.UnixMilli(),
	}
}

func formatHistoryItem(h ConfigHistory) map[string]any {
	return map[string]any{
		"id":               strconv.FormatInt(h.ID, 10),
		"lastId":           -1,
		"dataId":           h.DataID,
		"group":            h.Group,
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

func expectedMD5Param(r *http.Request) string {
	if v := strings.TrimSpace(paramFirst(r, "casMd5", "md5")); v != "" {
		return v
	}
	return strings.TrimSpace(r.Header.Get("casMd5"))
}
