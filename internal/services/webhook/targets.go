package webhook

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"
)

// NormalizeTarget validates and normalizes a Target configuration.
func NormalizeTarget(t Target) (Target, error) {
	t.ID = strings.TrimSpace(t.ID)
	t.Name = strings.TrimSpace(t.Name)
	t.BaseURL = strings.TrimRight(strings.TrimSpace(t.BaseURL), "/")
	if t.BaseURL == "" {
		return Target{}, fmt.Errorf("missing base_url")
	}
	parsed, err := url.Parse(t.BaseURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return Target{}, fmt.Errorf("invalid base_url %q (must be http:// or https:// with host)", t.BaseURL)
	}
	if t.Name == "" {
		t.Name = parsed.Host
	}

	t.PathPrefix = normalizeOptionalPathPrefix(t.PathPrefix)
	t.StripPrefix = normalizeOptionalPathPrefix(t.StripPrefix)
	t.RewritePrefix = normalizeOptionalPathPrefix(t.RewritePrefix)
	t.Headers = cloneStringMap(t.Headers)
	return t, nil
}

func normalizeOptionalPathPrefix(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if !strings.HasPrefix(s, "/") {
		s = "/" + s
	}
	if len(s) > 1 {
		s = strings.TrimRight(s, "/")
	}
	return s
}

func pathMatchesPrefix(reqPath, prefix string) bool {
	if prefix == "" {
		return false
	}
	if prefix == "/" {
		return true
	}
	if reqPath == prefix {
		return true
	}
	return strings.HasPrefix(reqPath, prefix+"/")
}

// BuildTargetURL constructs the concrete destination URL for a Target given a captured request path and query.
func BuildTargetURL(t Target, reqPath, rawQuery string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(t.BaseURL))
	if err != nil {
		return "", fmt.Errorf("invalid target base_url: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("target base_url must use http or https")
	}

	p := reqPath
	if p == "" {
		p = "/"
	} else if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}

	if t.StripPrefix != "" && pathMatchesPrefix(p, t.StripPrefix) {
		if t.StripPrefix == "/" {
			p = ""
		} else {
			p = strings.TrimPrefix(p, t.StripPrefix)
		}
		if p == "" {
			p = "/"
		} else if !strings.HasPrefix(p, "/") {
			p = "/" + p
		}
	}

	if t.RewritePrefix != "" {
		rw := strings.TrimRight(t.RewritePrefix, "/")
		if p == "/" {
			p = rw
			if p == "" {
				p = "/"
			}
		} else {
			p = rw + p
		}
	}

	basePath := strings.TrimRight(u.Path, "/")
	if basePath != "" && basePath != "/" {
		if p == "/" {
			u.Path = basePath
		} else {
			u.Path = basePath + p
		}
	} else {
		u.Path = p
	}

	if u.RawQuery == "" && rawQuery != "" {
		u.RawQuery = rawQuery
	}
	return u.String(), nil
}

// ListTargets returns all configured targets ordered by default first, then most recently used, then name.
func (st *webhookStore) ListTargets() []Target {
	st.mu.RLock()
	defer st.mu.RUnlock()
	out := make([]Target, 0, len(st.targets))
	for _, t := range st.targets {
		out = append(out, cloneTarget(*t))
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].IsDefault != out[j].IsDefault {
			return out[i].IsDefault
		}
		ti := out[i].LastUsedAt
		tj := out[j].LastUsedAt
		if ti != nil && tj != nil && !ti.Equal(*tj) {
			return ti.After(*tj)
		}
		if (ti != nil) != (tj != nil) {
			return ti != nil
		}
		return strings.ToLower(out[i].Name) < strings.ToLower(out[j].Name)
	})
	return out
}

// FindTarget locates a target by ID or case-insensitive name.
func (st *webhookStore) FindTarget(idOrName string) (Target, bool) {
	key := strings.TrimSpace(idOrName)
	if key == "" {
		return Target{}, false
	}
	st.mu.RLock()
	defer st.mu.RUnlock()
	for _, t := range st.targets {
		if t.ID == key {
			return cloneTarget(*t), true
		}
	}
	for _, t := range st.targets {
		if strings.EqualFold(t.Name, key) {
			return cloneTarget(*t), true
		}
	}
	return Target{}, false
}

// MatchTargetByPath finds the target whose PathPrefix best matches reqPath (longest prefix wins).
func (st *webhookStore) MatchTargetByPath(reqPath string) (Target, bool) {
	st.mu.RLock()
	defer st.mu.RUnlock()
	return st.matchTargetByPathLocked(reqPath)
}

func (st *webhookStore) matchTargetByPathLocked(reqPath string) (Target, bool) {
	var best *Target
	bestLen := -1
	for _, t := range st.targets {
		if t.PathPrefix == "" {
			continue
		}
		if pathMatchesPrefix(reqPath, t.PathPrefix) && len(t.PathPrefix) > bestLen {
			best = t
			bestLen = len(t.PathPrefix)
		}
	}
	if best == nil {
		return Target{}, false
	}
	return cloneTarget(*best), true
}

// ResolveTargetForRequest computes the recommended 1-click replay target for a request.
// Priority: 1) path mapping, 2) last replay target, 3) default target, 4) most recently used target.
func (st *webhookStore) ResolveTargetForRequest(detail RequestDetail) *ResolvedTarget {
	st.mu.RLock()
	defer st.mu.RUnlock()
	return st.resolveTargetLocked(detail)
}

func (st *webhookStore) resolveTargetLocked(detail RequestDetail) *ResolvedTarget {
	// 1. Fixed path prefix mapping
	if mapped, ok := st.matchTargetByPathLocked(detail.Path); ok {
		if u, err := BuildTargetURL(mapped, detail.Path, detail.RawQuery); err == nil {
			return &ResolvedTarget{
				TargetID:   mapped.ID,
				TargetName: mapped.Name,
				URL:        u,
				Reason:     "mapped",
			}
		}
	}

	// 2. Most recent replay on this request
	if len(detail.Replays) > 0 {
		last := detail.Replays[0]
		if last.TargetID != "" {
			for _, t := range st.targets {
				if t.ID == last.TargetID {
					if u, err := BuildTargetURL(*t, detail.Path, detail.RawQuery); err == nil {
						return &ResolvedTarget{
							TargetID:   t.ID,
							TargetName: t.Name,
							URL:        u,
							Reason:     "last_replay",
						}
					}
				}
			}
		}
		if last.TargetURL != "" {
			return &ResolvedTarget{
				TargetID:   last.TargetID,
				TargetName: last.TargetName,
				URL:        last.TargetURL,
				Reason:     "last_replay",
			}
		}
	}

	// 3. Global default target
	for _, t := range st.targets {
		if t.IsDefault {
			if u, err := BuildTargetURL(*t, detail.Path, detail.RawQuery); err == nil {
				return &ResolvedTarget{
					TargetID:   t.ID,
					TargetName: t.Name,
					URL:        u,
					Reason:     "default",
				}
			}
		}
	}

	// 4. Most recently used target (or first saved target)
	var chosen *Target
	for _, t := range st.targets {
		if chosen == nil {
			chosen = t
			continue
		}
		if t.LastUsedAt != nil && (chosen.LastUsedAt == nil || t.LastUsedAt.After(*chosen.LastUsedAt)) {
			chosen = t
		}
	}
	if chosen != nil {
		if u, err := BuildTargetURL(*chosen, detail.Path, detail.RawQuery); err == nil {
			return &ResolvedTarget{
				TargetID:   chosen.ID,
				TargetName: chosen.Name,
				URL:        u,
				Reason:     "recent",
			}
		}
	}
	return nil
}

// SaveTarget inserts or updates a Target and persists targets.json.
func (st *webhookStore) SaveTarget(raw Target) (Target, error) {
	norm, err := NormalizeTarget(raw)
	if err != nil {
		return Target{}, err
	}

	st.mu.Lock()
	defer st.mu.Unlock()
	now := time.Now().UTC()

	if norm.IsDefault {
		for _, existing := range st.targets {
			existing.IsDefault = false
		}
	}

	if norm.ID != "" {
		for i, existing := range st.targets {
			if existing.ID == norm.ID {
				norm.CreatedAt = existing.CreatedAt
				norm.LastUsedAt = existing.LastUsedAt
				norm.LastStatus = existing.LastStatus
				norm.LastError = existing.LastError
				norm.UpdatedAt = now
				cp := cloneTarget(norm)
				st.targets[i] = &cp
				if st.persist {
					if err := st.saveTargetsLocked(); err != nil {
						return Target{}, err
					}
				}
				return cloneTarget(cp), nil
			}
		}
	}

	if norm.ID == "" {
		norm.ID = st.nextID("tgt")
	}
	norm.CreatedAt = now
	norm.UpdatedAt = now
	cp := cloneTarget(norm)
	st.targets = append(st.targets, &cp)
	if st.persist {
		if err := st.saveTargetsLocked(); err != nil {
			return Target{}, err
		}
	}
	return cloneTarget(cp), nil
}

// DeleteTarget deletes a target by ID or name.
func (st *webhookStore) DeleteTarget(idOrName string) (bool, error) {
	key := strings.TrimSpace(idOrName)
	if key == "" {
		return false, nil
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	for i, t := range st.targets {
		if t.ID == key || strings.EqualFold(t.Name, key) {
			st.targets = append(st.targets[:i], st.targets[i+1:]...)
			if st.persist {
				if err := st.saveTargetsLocked(); err != nil {
					return false, err
				}
			}
			return true, nil
		}
	}
	return false, nil
}

// SetDefaultTarget marks one target (by ID or name) as the default destination.
func (st *webhookStore) SetDefaultTarget(idOrName string) (Target, error) {
	key := strings.TrimSpace(idOrName)
	st.mu.Lock()
	defer st.mu.Unlock()
	var found *Target
	for _, t := range st.targets {
		if t.ID == key || strings.EqualFold(t.Name, key) {
			found = t
			break
		}
	}
	if found == nil {
		return Target{}, fmt.Errorf("target %q not found", idOrName)
	}
	for _, t := range st.targets {
		t.IsDefault = (t.ID == found.ID)
	}
	found.UpdatedAt = time.Now().UTC()
	if st.persist {
		if err := st.saveTargetsLocked(); err != nil {
			return Target{}, err
		}
	}
	return cloneTarget(*found), nil
}

// RecordTargetDelivery updates LastUsedAt, LastStatus, and LastError for a target.
func (st *webhookStore) RecordTargetDelivery(id string, statusCode int, errMsg string) {
	if strings.TrimSpace(id) == "" {
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	for _, t := range st.targets {
		if t.ID == id {
			now := time.Now().UTC()
			t.LastUsedAt = &now
			t.LastStatus = statusCode
			t.LastError = errMsg
			if st.persist {
				_ = st.saveTargetsLocked()
			}
			return
		}
	}
}

// LatestRequestID returns the most recently captured request ID (empty if none).
func (st *webhookStore) LatestRequestID() string {
	st.mu.RLock()
	defer st.mu.RUnlock()
	if len(st.order) == 0 {
		return ""
	}
	return st.order[len(st.order)-1]
}

func (st *webhookStore) saveTargetsLocked() error {
	if !st.persist || st.targetsPath == "" {
		return nil
	}
	list := make([]Target, 0, len(st.targets))
	for _, t := range st.targets {
		list = append(list, cloneTarget(*t))
	}
	data, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return writeFileAtomic(st.targetsPath, data, 0o644)
}

func (st *webhookStore) loadTargetsFromDisk() error {
	if st.targetsPath == "" {
		return nil
	}
	raw, err := os.ReadFile(st.targetsPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var list []Target
	if err := json.Unmarshal(raw, &list); err != nil {
		return err
	}
	st.targets = make([]*Target, 0, len(list))
	for _, t := range list {
		norm, err := NormalizeTarget(t)
		if err != nil {
			continue
		}
		if norm.ID == "" {
			norm.ID = st.nextID("tgt")
		}
		st.targets = append(st.targets, &norm)
	}
	return nil
}

func cloneTarget(t Target) Target {
	t.Headers = cloneStringMap(t.Headers)
	if t.LastUsedAt != nil {
		cp := *t.LastUsedAt
		t.LastUsedAt = &cp
	}
	return t
}
