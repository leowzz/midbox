package nacos

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/leo/midbox/internal/fsutil"
)

func (s *Store) ensureNamespaceLocked(tenant string) {
	tenant = normalizeConfigTenant(tenant)
	if _, ok := s.namespaces[tenant]; ok {
		return
	}
	now := time.Now().UTC()
	s.namespaces[tenant] = &Namespace{
		ID:        tenant,
		ShowName:  tenant,
		Desc:      "Auto-created namespace",
		Quota:     DefaultNamespaceQuota,
		Type:      2,
		CreatedAt: now,
		UpdatedAt: now,
	}
	_ = s.saveNamespacesLocked()
}

func (s *Store) GetConfig(tenant, group, dataID string) (*ConfigItem, bool) {
	key := ConfigKey{
		Tenant: normalizeConfigTenant(tenant),
		Group:  normalizeGroup(group),
		DataID: strings.TrimSpace(dataID),
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	item, ok := s.configs[key]
	if !ok {
		return nil, false
	}
	cp := *item
	return &cp, true
}

func (s *Store) PublishConfig(in PublishConfigInput) (*ConfigItem, error) {
	dataID := strings.TrimSpace(in.DataID)
	if dataID == "" {
		return nil, fmt.Errorf("%w: dataId is required", ErrInvalidArg)
	}
	if len(in.Content) > MaxConfigBodyBytes {
		return nil, fmt.Errorf("%w: config content exceeds %d bytes", ErrInvalidArg, MaxConfigBodyBytes)
	}
	tenant := normalizeConfigTenant(in.Tenant)
	group := normalizeGroup(in.Group)
	key := ConfigKey{Tenant: tenant, Group: group, DataID: dataID}

	s.mu.Lock()
	s.ensureNamespaceLocked(tenant)
	existing, exists := s.configs[key]
	if in.ExpectedMD5 != "" {
		if !exists || !strings.EqualFold(existing.MD5, in.ExpectedMD5) {
			s.mu.Unlock()
			return nil, ErrCASConflict
		}
	}

	now := time.Now().UTC()
	newMD5 := md5Hex(in.Content)
	cfgType := inferConfigType(dataID, in.Type)
	if in.Type == "" && exists && existing.Type != "" {
		cfgType = existing.Type
	}

	var item *ConfigItem
	opType := "I"
	if exists {
		opType = "U"
		item = existing
		item.Content = in.Content
		item.MD5 = newMD5
		item.Type = cfgType
		if in.Desc != "" {
			item.Desc = in.Desc
		}
		if in.AppName != "" {
			item.AppName = in.AppName
		}
		if in.Tags != "" {
			item.Tags = in.Tags
		}
		if in.EncryptedDataKey != "" {
			item.EncryptedDataKey = in.EncryptedDataKey
		}
		item.UpdatedAt = now
	} else {
		id := s.nextConfigID
		s.nextConfigID++
		relFile := s.allocateRelFileLocked(key)
		item = &ConfigItem{
			ID:               id,
			Tenant:           tenant,
			Group:            group,
			DataID:           dataID,
			Content:          in.Content,
			MD5:              newMD5,
			Type:             cfgType,
			Desc:             in.Desc,
			AppName:          in.AppName,
			Tags:             in.Tags,
			EncryptedDataKey: in.EncryptedDataKey,
			RelFile:          relFile,
			CreatedAt:        now,
			UpdatedAt:        now,
		}
		s.configs[key] = item
	}

	if item.RelFile == "" {
		item.RelFile = s.allocateRelFileLocked(key)
	}

	if s.persist && s.dataDir != "" {
		absFile := filepath.Join(s.dataDir, filepath.FromSlash(item.RelFile))
		if err := fsutil.AtomicWriteFile(absFile, []byte(item.Content), 0o644); err != nil {
			s.mu.Unlock()
			return nil, fmt.Errorf("write hosted config file: %w", err)
		}
		if err := s.saveConfigsIndexLocked(); err != nil {
			s.mu.Unlock()
			return nil, err
		}
	}

	hist := &ConfigHistory{
		ID:        s.nextHistoryID,
		Tenant:    item.Tenant,
		Group:     item.Group,
		DataID:    item.DataID,
		Content:   item.Content,
		MD5:       item.MD5,
		Type:      item.Type,
		Desc:      item.Desc,
		AppName:   item.AppName,
		Tags:      item.Tags,
		OpType:    opType,
		SrcUser:   in.SrcUser,
		SrcIP:     in.SrcIP,
		CreatedAt: now,
		UpdatedAt: now,
	}
	s.nextHistoryID++
	s.appendHistoryLocked(key, hist)

	cp := *item
	s.mu.Unlock()

	s.broadcastConfigEvent(ConfigChangeEvent{
		Tenant:  tenant,
		Group:   group,
		DataID:  dataID,
		MD5:     newMD5,
		Created: !exists,
	})
	return &cp, nil
}

func (s *Store) DeleteConfig(tenant, group, dataID, srcUser, srcIP string) (bool, error) {
	dataID = strings.TrimSpace(dataID)
	if dataID == "" {
		return false, fmt.Errorf("%w: dataId is required", ErrInvalidArg)
	}
	tenant = normalizeConfigTenant(tenant)
	group = normalizeGroup(group)
	key := ConfigKey{Tenant: tenant, Group: group, DataID: dataID}

	s.mu.Lock()
	existing, ok := s.configs[key]
	if !ok {
		s.mu.Unlock()
		return false, nil
	}
	relFile := existing.RelFile
	delete(s.configs, key)

	if s.persist && s.dataDir != "" {
		if relFile != "" {
			_ = os.Remove(filepath.Join(s.dataDir, filepath.FromSlash(relFile)))
		}
		if err := s.saveConfigsIndexLocked(); err != nil {
			s.mu.Unlock()
			return false, err
		}
	}

	now := time.Now().UTC()
	hist := &ConfigHistory{
		ID:        s.nextHistoryID,
		Tenant:    existing.Tenant,
		Group:     existing.Group,
		DataID:    existing.DataID,
		Content:   existing.Content,
		MD5:       existing.MD5,
		Type:      existing.Type,
		Desc:      existing.Desc,
		AppName:   existing.AppName,
		Tags:      existing.Tags,
		OpType:    "D",
		SrcUser:   srcUser,
		SrcIP:     srcIP,
		CreatedAt: now,
		UpdatedAt: now,
	}
	s.nextHistoryID++
	s.appendHistoryLocked(key, hist)
	s.mu.Unlock()

	s.broadcastConfigEvent(ConfigChangeEvent{
		Tenant:  tenant,
		Group:   group,
		DataID:  dataID,
		Deleted: true,
	})
	return true, nil
}

func (s *Store) DeleteConfigByID(id int64, srcUser, srcIP string) (bool, error) {
	s.mu.RLock()
	var target *ConfigKey
	for k, item := range s.configs {
		if item.ID == id {
			cp := k
			target = &cp
			break
		}
	}
	s.mu.RUnlock()
	if target == nil {
		return false, nil
	}
	return s.DeleteConfig(target.Tenant, target.Group, target.DataID, srcUser, srcIP)
}

func (s *Store) ListAllConfigKeys() []ConfigKey {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]ConfigKey, 0, len(s.configs))
	for k := range s.configs {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}

// ListConfigs searches configs with exact or substring ("blur") matching.
func (s *Store) ListConfigs(tenant, group, dataID, query string, blur bool, pageNo, pageSize int) ([]ConfigItem, int) {
	tenant = normalizeConfigTenant(tenant)
	group = strings.TrimSpace(group)
	dataID = strings.TrimSpace(dataID)
	query = strings.ToLower(strings.TrimSpace(query))
	if pageNo < 1 {
		pageNo = 1
	}
	if pageSize < 1 {
		pageSize = 100
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	var matched []ConfigItem
	for _, item := range s.configs {
		if item.Tenant != tenant {
			continue
		}
		if group != "" {
			if blur {
				if !strings.Contains(strings.ToLower(item.Group), strings.ToLower(strings.Trim(group, "*"))) {
					continue
				}
			} else if item.Group != group {
				continue
			}
		}
		if dataID != "" {
			if blur {
				if !strings.Contains(strings.ToLower(item.DataID), strings.ToLower(strings.Trim(dataID, "*"))) {
					continue
				}
			} else if item.DataID != dataID {
				continue
			}
		}
		if query != "" {
			hay := strings.ToLower(item.DataID + " " + item.Group + " " + item.Desc + " " + item.AppName + " " + item.Tags)
			if !strings.Contains(hay, query) {
				continue
			}
		}
		matched = append(matched, *item)
	}

	sort.Slice(matched, func(i, j int) bool {
		if matched[i].Group != matched[j].Group {
			return matched[i].Group < matched[j].Group
		}
		return matched[i].DataID < matched[j].DataID
	})

	total := len(matched)
	start := (pageNo - 1) * pageSize
	if start >= total {
		return []ConfigItem{}, total
	}
	end := start + pageSize
	if end > total {
		end = total
	}
	return matched[start:end], total
}

func (s *Store) ListConfigSummaries(tenant, group, query string, limit, offset int) ([]ConfigSummary, int, []string) {
	tenant = normalizeConfigTenant(tenant)
	group = strings.TrimSpace(group)
	query = strings.ToLower(strings.TrimSpace(query))

	s.mu.RLock()
	defer s.mu.RUnlock()

	groupSet := make(map[string]struct{})
	var all []ConfigSummary
	for k, item := range s.configs {
		if k.Tenant != tenant {
			continue
		}
		groupSet[item.Group] = struct{}{}
		if group != "" && item.Group != group {
			continue
		}
		if query != "" {
			hay := strings.ToLower(item.DataID + " " + item.Group + " " + item.Type + " " + item.Desc + " " + item.AppName + " " + item.Tags)
			if !strings.Contains(hay, query) {
				continue
			}
		}
		all = append(all, ConfigSummary{
			ID:        item.ID,
			Tenant:    item.Tenant,
			Group:     item.Group,
			DataID:    item.DataID,
			MD5:       item.MD5,
			Type:      item.Type,
			Desc:      item.Desc,
			AppName:   item.AppName,
			Tags:      item.Tags,
			SizeBytes: len(item.Content),
			RelFile:   item.RelFile,
			Revisions: len(s.history[k]),
			CreatedAt: item.CreatedAt,
			UpdatedAt: item.UpdatedAt,
		})
	}

	sort.Slice(all, func(i, j int) bool {
		if !all[i].UpdatedAt.Equal(all[j].UpdatedAt) {
			return all[i].UpdatedAt.After(all[j].UpdatedAt)
		}
		if all[i].Group != all[j].Group {
			return all[i].Group < all[j].Group
		}
		return all[i].DataID < all[j].DataID
	})

	groups := make([]string, 0, len(groupSet))
	for g := range groupSet {
		groups = append(groups, g)
	}
	sort.Strings(groups)

	total := len(all)
	if offset < 0 {
		offset = 0
	}
	if offset >= total {
		return []ConfigSummary{}, total, groups
	}
	if limit <= 0 {
		limit = 200
	}
	end := offset + limit
	if end > total {
		end = total
	}
	return all[offset:end], total, groups
}

// --- Config Revision History ---

func (s *Store) ListConfigHistory(tenant, group, dataID string, pageNo, pageSize int) ([]ConfigHistory, int) {
	key := ConfigKey{
		Tenant: normalizeConfigTenant(tenant),
		Group:  normalizeGroup(group),
		DataID: strings.TrimSpace(dataID),
	}
	if pageNo < 1 {
		pageNo = 1
	}
	if pageSize < 1 {
		pageSize = 50
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	list := s.history[key]
	total := len(list)
	if total == 0 {
		return []ConfigHistory{}, 0
	}
	rev := make([]ConfigHistory, 0, total)
	for i := total - 1; i >= 0; i-- {
		rev = append(rev, *list[i])
	}
	start := (pageNo - 1) * pageSize
	if start >= total {
		return []ConfigHistory{}, total
	}
	end := start + pageSize
	if end > total {
		end = total
	}
	return rev[start:end], total
}

func (s *Store) GetHistoryByID(nid int64) (*ConfigHistory, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h, ok := s.historyByID[nid]
	if !ok {
		return nil, false
	}
	cp := *h
	return &cp, true
}

func (s *Store) GetPreviousHistory(nid int64) (*ConfigHistory, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cur, ok := s.historyByID[nid]
	if !ok {
		return nil, false
	}
	key := ConfigKey{Tenant: cur.Tenant, Group: cur.Group, DataID: cur.DataID}
	list := s.history[key]
	for i := len(list) - 1; i >= 0; i-- {
		if list[i].ID < nid {
			cp := *list[i]
			return &cp, true
		}
	}
	return nil, false
}

func (s *Store) RollbackConfig(nid int64, srcUser, srcIP string) (*ConfigItem, error) {
	h, ok := s.GetHistoryByID(nid)
	if !ok {
		return nil, fmt.Errorf("%w: history revision %d", ErrNotFound, nid)
	}
	return s.PublishConfig(PublishConfigInput{
		Tenant:  h.Tenant,
		Group:   h.Group,
		DataID:  h.DataID,
		Content: h.Content,
		Type:    h.Type,
		Desc:    h.Desc,
		AppName: h.AppName,
		Tags:    h.Tags,
		SrcUser: srcUser,
		SrcIP:   srcIP,
	})
}
