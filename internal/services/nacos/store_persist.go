package nacos

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/leo/midbox/internal/fsutil"
)

func (s *Store) loadFromDisk() error {
	metaDir := filepath.Join(s.dataDir, metaDirName)

	// 1. Namespaces
	if raw, err := os.ReadFile(filepath.Join(metaDir, namespacesFile)); err == nil {
		var nf persistedNamespacesFile
		if err := json.Unmarshal(raw, &nf); err == nil {
			for _, ns := range nf.Namespaces {
				if ns == nil {
					continue
				}
				id := normalizeConfigTenant(ns.ID)
				ns.ID = id
				if id == PublicNamespaceID {
					ns.ShowName = PublicNamespaceDisplay
					ns.Type = 0
				}
				s.namespaces[id] = ns
			}
		}
	}

	// 2. Configs index + real hosted files
	trackedFiles := make(map[string]struct{})
	if raw, err := os.ReadFile(filepath.Join(metaDir, configsIndexFile)); err == nil {
		var cf persistedConfigsFile
		if err := json.Unmarshal(raw, &cf); err == nil {
			if cf.NextConfigID > s.nextConfigID {
				s.nextConfigID = cf.NextConfigID
			}
			for _, m := range cf.Items {
				key := ConfigKey{
					Tenant: normalizeConfigTenant(m.Tenant),
					Group:  normalizeGroup(m.Group),
					DataID: m.DataID,
				}
				if key.DataID == "" {
					continue
				}
				s.ensureNamespaceLocked(key.Tenant)
				var content string
				if m.RelFile != "" {
					absFile := filepath.Join(s.dataDir, filepath.FromSlash(m.RelFile))
					if b, readErr := os.ReadFile(absFile); readErr == nil {
						content = string(b)
						trackedFiles[filepath.ToSlash(m.RelFile)] = struct{}{}
					} else if errors.Is(readErr, os.ErrNotExist) {
						continue
					}
				}
				actualMD5 := md5Hex(content)
				if m.ID >= s.nextConfigID {
					s.nextConfigID = m.ID + 1
				}
				s.configs[key] = &ConfigItem{
					ID:               m.ID,
					Tenant:           key.Tenant,
					Group:            key.Group,
					DataID:           key.DataID,
					Content:          content,
					MD5:              actualMD5,
					Type:             inferConfigType(key.DataID, m.Type),
					Desc:             m.Desc,
					AppName:          m.AppName,
					Tags:             m.Tags,
					EncryptedDataKey: m.EncryptedDataKey,
					RelFile:          filepath.ToSlash(m.RelFile),
					CreatedAt:        m.CreatedAt,
					UpdatedAt:        m.UpdatedAt,
				}
			}
		}
	}

	// 2b. Discover any manually dropped files under <DataDir>/configs/<ns>/<group>/<file>
	s.discoverUntrackedConfigFilesLocked(trackedFiles)

	// 3. Revision history
	if f, err := os.Open(filepath.Join(metaDir, historyLogFile)); err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 64*1024), MaxConfigBodyBytes+64*1024)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" {
				continue
			}
			var h ConfigHistory
			if err := json.Unmarshal([]byte(line), &h); err != nil {
				continue
			}
			h.Tenant = normalizeConfigTenant(h.Tenant)
			h.Group = normalizeGroup(h.Group)
			if h.ID >= s.nextHistoryID {
				s.nextHistoryID = h.ID + 1
			}
			key := ConfigKey{Tenant: h.Tenant, Group: h.Group, DataID: h.DataID}
			cp := h
			s.addHistoryInMemoryLocked(key, &cp)
		}
		_ = f.Close()
	}

	// 4. Persistent services & non-ephemeral instances
	if raw, err := os.ReadFile(filepath.Join(metaDir, servicesFile)); err == nil {
		var sf persistedServicesFile
		if err := json.Unmarshal(raw, &sf); err == nil {
			for _, svc := range sf.Services {
				if svc == nil || svc.ServiceName == "" {
					continue
				}
				svc.NamespaceID = normalizeNamingNamespace(svc.NamespaceID)
				svc.GroupName = normalizeGroup(svc.GroupName)
				if svc.Instances == nil {
					svc.Instances = make(map[string]*Instance)
				}
				for id, inst := range svc.Instances {
					if inst == nil || inst.Ephemeral {
						delete(svc.Instances, id)
					}
				}
				key := ServiceKey{
					NamespaceID: svc.NamespaceID,
					GroupName:   svc.GroupName,
					ServiceName: svc.ServiceName,
				}
				s.services[key] = svc
			}
		}
	}

	return nil
}

func (s *Store) discoverUntrackedConfigFilesLocked(tracked map[string]struct{}) {
	cfgRoot := filepath.Join(s.dataDir, configsDirName)
	discovered := false
	_ = filepath.WalkDir(cfgRoot, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || strings.HasPrefix(d.Name(), ".") {
			return nil
		}
		relFromData, err := filepath.Rel(s.dataDir, p)
		if err != nil {
			return nil
		}
		relSlash := filepath.ToSlash(relFromData)
		if _, ok := tracked[relSlash]; ok {
			return nil
		}
		relFromCfg, err := filepath.Rel(cfgRoot, p)
		if err != nil {
			return nil
		}
		parts := strings.Split(filepath.ToSlash(relFromCfg), "/")
		if len(parts) < 3 {
			return nil
		}
		tenant := normalizeConfigTenant(parts[0])
		group := normalizeGroup(parts[1])
		dataID := strings.Join(parts[2:], "/")
		key := ConfigKey{Tenant: tenant, Group: group, DataID: dataID}
		if _, exists := s.configs[key]; exists {
			return nil
		}
		raw, err := os.ReadFile(p)
		if err != nil || len(raw) > MaxConfigBodyBytes {
			return nil
		}
		s.ensureNamespaceLocked(tenant)
		now := time.Now().UTC()
		if info, stErr := d.Info(); stErr == nil {
			now = info.ModTime().UTC()
		}
		id := s.nextConfigID
		s.nextConfigID++
		content := string(raw)
		s.configs[key] = &ConfigItem{
			ID:        id,
			Tenant:    tenant,
			Group:     group,
			DataID:    dataID,
			Content:   content,
			MD5:       md5Hex(content),
			Type:      inferConfigType(dataID, ""),
			RelFile:   relSlash,
			CreatedAt: now,
			UpdatedAt: now,
		}
		discovered = true
		return nil
	})
	if discovered {
		_ = s.saveConfigsIndexLocked()
	}
}

func (s *Store) saveNamespacesLocked() error {
	if !s.persist || s.dataDir == "" {
		return nil
	}
	list := make([]*Namespace, 0, len(s.namespaces))
	for _, ns := range s.namespaces {
		cp := *ns
		list = append(list, &cp)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	return fsutil.WriteJSONAtomic(filepath.Join(s.dataDir, metaDirName, namespacesFile), persistedNamespacesFile{
		Namespaces: list,
	}, 0o644)
}

func (s *Store) saveConfigsIndexLocked() error {
	if !s.persist || s.dataDir == "" {
		return nil
	}
	items := make([]persistedConfigMeta, 0, len(s.configs))
	for _, c := range s.configs {
		items = append(items, persistedConfigMeta{
			ID:               c.ID,
			Tenant:           c.Tenant,
			Group:            c.Group,
			DataID:           c.DataID,
			MD5:              c.MD5,
			Type:             c.Type,
			Desc:             c.Desc,
			AppName:          c.AppName,
			Tags:             c.Tags,
			EncryptedDataKey: c.EncryptedDataKey,
			RelFile:          c.RelFile,
			CreatedAt:        c.CreatedAt,
			UpdatedAt:        c.UpdatedAt,
		})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return fsutil.WriteJSONAtomic(filepath.Join(s.dataDir, metaDirName, configsIndexFile), persistedConfigsFile{
		NextConfigID: s.nextConfigID,
		Items:        items,
	}, 0o644)
}

func (s *Store) saveServicesLocked() error {
	if !s.persist || s.dataDir == "" {
		return nil
	}
	list := make([]*ServiceRecord, 0, len(s.services))
	for _, svc := range s.services {
		persistedInsts := make(map[string]*Instance)
		for k, inst := range svc.Instances {
			if !inst.Ephemeral {
				persistedInsts[k] = cloneInstance(inst)
			}
		}
		if len(persistedInsts) == 0 && len(svc.Metadata) == 0 && svc.ProtectThreshold == 0 {
			continue
		}
		cp := *svc
		cp.Instances = persistedInsts
		list = append(list, &cp)
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].NamespaceID != list[j].NamespaceID {
			return list[i].NamespaceID < list[j].NamespaceID
		}
		if list[i].GroupName != list[j].GroupName {
			return list[i].GroupName < list[j].GroupName
		}
		return list[i].ServiceName < list[j].ServiceName
	})
	return fsutil.WriteJSONAtomic(filepath.Join(s.dataDir, metaDirName, servicesFile), persistedServicesFile{
		Services: list,
	}, 0o644)
}

func (s *Store) appendHistoryLocked(key ConfigKey, h *ConfigHistory) {
	s.addHistoryInMemoryLocked(key, h)
	if !s.persist || s.dataDir == "" {
		return
	}
	histPath := filepath.Join(s.dataDir, metaDirName, historyLogFile)
	line, err := json.Marshal(h)
	if err != nil {
		return
	}
	line = append(line, '\n')
	f, err := os.OpenFile(histPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	_, _ = f.Write(line)
	_ = f.Close()
}

func (s *Store) addHistoryInMemoryLocked(key ConfigKey, h *ConfigHistory) {
	list := append(s.history[key], h)
	if len(list) > s.maxHistoryPerConfig {
		evicted := list[:len(list)-s.maxHistoryPerConfig]
		for _, old := range evicted {
			delete(s.historyByID, old.ID)
		}
		list = append([]*ConfigHistory(nil), list[len(list)-s.maxHistoryPerConfig:]...)
	}
	s.history[key] = list
	s.historyByID[h.ID] = h
}

func (s *Store) allocateRelFileLocked(key ConfigKey) string {
	nsSeg := PublicNamespaceDisplay
	if key.Tenant != "" {
		nsSeg = safePathSegment(key.Tenant)
	}
	grpSeg := safePathSegment(key.Group)
	fileSeg := safePathSegment(key.DataID)

	candidate := filepath.ToSlash(filepath.Join(configsDirName, nsSeg, grpSeg, fileSeg))
	for otherKey, otherItem := range s.configs {
		if otherKey == key {
			continue
		}
		if strings.EqualFold(otherItem.RelFile, candidate) {
			sum := sha256.Sum256([]byte(key.Tenant + "\x00" + key.Group + "\x00" + key.DataID))
			fileSeg = fileSeg + "." + hex.EncodeToString(sum[:4])
			candidate = filepath.ToSlash(filepath.Join(configsDirName, nsSeg, grpSeg, fileSeg))
			break
		}
	}
	return candidate
}

func safePathSegment(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || s == "." || s == ".." {
		sum := sha256.Sum256([]byte(raw))
		return "item-" + hex.EncodeToString(sum[:4])
	}
	needsHash := false
	var b strings.Builder
	for _, r := range s {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '-' || r == '_' || r == '@':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
			needsHash = true
		}
	}
	clean := b.String()
	if strings.HasPrefix(clean, ".") || strings.Contains(clean, "..") || len(clean) > 120 {
		needsHash = true
		clean = strings.TrimLeft(clean, ".")
		clean = strings.ReplaceAll(clean, "..", "_")
		if len(clean) > 100 {
			clean = clean[:100]
		}
		if clean == "" {
			clean = "cfg"
		}
	}
	if needsHash {
		sum := sha256.Sum256([]byte(raw))
		return clean + "." + hex.EncodeToString(sum[:4])
	}
	return clean
}

func slugifyNamespaceID(name string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(strings.TrimSpace(name)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else if r == ' ' {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-_")
	if out == "" {
		sum := sha256.Sum256([]byte(name))
		return "ns-" + hex.EncodeToString(sum[:4])
	}
	return out
}
