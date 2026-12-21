package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"
)

const (
	worldDigestsFileName = "state_digests.json"
	maxCanaryFileBytes   = 4 * 1024 * 1024
)

// FileDiff summarizes file-level differences in a directory or mount alias.
type FileDiff struct {
	Added    []string `json:"added,omitempty"`
	Removed  []string `json:"removed,omitempty"`
	Modified []string `json:"modified,omitempty"`
}

// TableDiff summarizes one relational table's row count and hash delta.
type TableDiff struct {
	Table       string `json:"table"`
	Status      string `json:"status"` // "added" | "removed" | "modified"
	BeforeRows  int64  `json:"before_rows"`
	AfterRows   int64  `json:"after_rows"`
	DeltaRows   int64  `json:"delta_rows"`
	HashChanged bool   `json:"hash_changed,omitempty"`
}

// ServiceDiff summarizes state differences for one middleware service between two snapshots.
type ServiceDiff struct {
	Service        string      `json:"service"`
	Changed        bool        `json:"changed"`
	Tables         []TableDiff `json:"tables,omitempty"`
	AddedKeys      []string    `json:"added_keys,omitempty"`
	RemovedKeys    []string    `json:"removed_keys,omitempty"`
	ModifiedKeys   []string    `json:"modified_keys,omitempty"`
	Files          *FileDiff   `json:"files,omitempty"`
	BeforeKeyCount int         `json:"before_key_count,omitempty"`
	AfterKeyCount  int         `json:"after_key_count,omitempty"`
}

// WorldDiffResult is the structured diff between two world snapshots (or snapshot vs active).
type WorldDiffResult struct {
	Project     string                 `json:"project"`
	From        string                 `json:"from"`
	To          string                 `json:"to"`
	Changed     bool                   `json:"changed"`
	Services    map[string]ServiceDiff `json:"services,omitempty"`
	MountedDirs map[string]FileDiff    `json:"mounted_dirs,omitempty"`
}

// CanaryScanResult reports cross-store hits for forbidden canary tokens.
type CanaryScanResult struct {
	Project         string         `json:"project"`
	Clean           bool           `json:"clean"`
	CheckedCanaries []string       `json:"checked_canaries"`
	TotalHits       int            `json:"total_hits"`
	HitsByCanary    map[string]int `json:"hits_by_canary"`
	Hits            []CanaryHit    `json:"hits"`
}

func (s *Supervisor) captureLiveStateDigests(ctx context.Context, project string) map[string]map[string]any {
	out := make(map[string]map[string]any)
	for _, m := range s.registry.List() {
		running, liveSvc := s.serviceRuntimeState(project, m.Type)
		if !running || liveSvc == nil {
			continue
		}
		provider, ok := liveSvc.(StateDigestProvider)
		if !ok {
			continue
		}
		digest, err := provider.CaptureStateDigest(ctx)
		if err == nil && len(digest) > 0 {
			out[m.Type] = digest
		}
	}
	return out
}

func loadWorldDigests(snapDir string) map[string]map[string]any {
	raw, err := os.ReadFile(filepath.Join(snapDir, worldDigestsFileName))
	if err != nil {
		return nil
	}
	var out map[string]map[string]any
	if json.Unmarshal(raw, &out) != nil {
		return nil
	}
	return out
}

// DiffWorldState computes a structured diff between two world snapshots (or from a world snapshot
// to the live "active" state when toSnap is "" or "active").
func (s *Supervisor) DiffWorldState(ctx context.Context, project, fromSnap, toSnap string) (*WorldDiffResult, error) {
	fromSnap = strings.TrimSpace(fromSnap)
	toSnap = strings.TrimSpace(toSnap)
	if fromSnap == "" {
		return nil, fmt.Errorf("source snapshot name is required")
	}
	if toSnap == "" {
		toSnap = "active"
	}

	cfg := s.cfgMgr.Snapshot()
	if project == "" {
		project = cfg.ActiveProject
	}
	proj, ok := cfg.Projects[project]
	if !ok {
		return nil, fmt.Errorf("project %q does not exist", project)
	}
	root := worldSnapshotsRoot(cfg.DataDir, project)
	store, err := loadWorldMeta(root)
	if err != nil {
		return nil, err
	}
	fromMeta, ok := store.Snapshots[fromSnap]
	if !ok {
		return nil, fmt.Errorf("world snapshot %q not found in project %q", fromSnap, project)
	}
	fromDir := filepath.Join(root, fromSnap)
	fromDigests := loadWorldDigests(fromDir)

	var (
		toMeta    WorldSnapshotMeta
		toDir     string
		toDigests map[string]map[string]any
		toActive  = toSnap == "active"
	)
	if toActive {
		toDigests = s.captureLiveStateDigests(ctx, project)
	} else {
		var exists bool
		toMeta, exists = store.Snapshots[toSnap]
		if !exists {
			return nil, fmt.Errorf("target world snapshot %q not found in project %q", toSnap, project)
		}
		toDir = filepath.Join(root, toSnap)
		toDigests = loadWorldDigests(toDir)
	}

	res := &WorldDiffResult{
		Project:     project,
		From:        fromSnap,
		To:          toSnap,
		Services:    make(map[string]ServiceDiff),
		MountedDirs: make(map[string]FileDiff),
	}

	svcSet := make(map[string]struct{})
	for k := range fromMeta.Services {
		svcSet[k] = struct{}{}
	}
	for k := range fromDigests {
		svcSet[k] = struct{}{}
	}
	if toActive {
		for k := range toDigests {
			svcSet[k] = struct{}{}
		}
		for k, sc := range proj.Services {
			if sc.Enabled {
				svcSet[k] = struct{}{}
			}
		}
	} else {
		for k := range toMeta.Services {
			svcSet[k] = struct{}{}
		}
		for k := range toDigests {
			svcSet[k] = struct{}{}
		}
	}

	svcNames := sortedKeys(svcSet)
	for _, svcName := range svcNames {
		sd := ServiceDiff{Service: svcName}
		fd, hasFD := fromDigests[svcName]
		td, hasTD := toDigests[svcName]
		if hasFD || hasTD {
			if diffTables, changed := diffTableDigests(fd, td); len(diffTables) > 0 || changed {
				sd.Tables = diffTables
				sd.Changed = true
			}
			added, removed, modified, bCnt, aCnt := diffKeyDigests(fd, td)
			if len(added) > 0 || len(removed) > 0 || len(modified) > 0 {
				sd.AddedKeys = added
				sd.RemovedKeys = removed
				sd.ModifiedKeys = modified
				sd.BeforeKeyCount = bCnt
				sd.AfterKeyCount = aCnt
				sd.Changed = true
			}
		} else if fromMeta.Services[svcName].Mode == worldModeGeneric || (!toActive && toMeta.Services[svcName].Mode == worldModeGeneric) {
			srcFilesDir := filepath.Join(fromDir, "services", svcName)
			dstFilesDir := filepath.Join(cfg.DataDir, project, svcName)
			if !toActive {
				dstFilesDir = filepath.Join(toDir, "services", svcName)
			}
			fdObj := diffDirectories(srcFilesDir, dstFilesDir)
			if !fdObj.isEmpty() {
				sd.Files = &fdObj
				sd.Changed = true
			}
		}
		if sd.Changed {
			res.Services[svcName] = sd
			res.Changed = true
		}
	}

	aliasSet := make(map[string]struct{})
	for a := range fromMeta.MountedDirs {
		aliasSet[a] = struct{}{}
	}
	if toActive {
		for a := range proj.MountedDirs {
			aliasSet[a] = struct{}{}
		}
	} else {
		for a := range toMeta.MountedDirs {
			aliasSet[a] = struct{}{}
		}
	}
	for _, alias := range sortedKeys(aliasSet) {
		srcMount := filepath.Join(fromDir, "dirs", alias)
		dstMount := proj.MountedDirs[alias]
		if !toActive {
			dstMount = filepath.Join(toDir, "dirs", alias)
		} else if dstMount == "" {
			dstMount = fromMeta.MountedDirs[alias].OriginalPath
		}
		fdObj := diffDirectories(srcMount, dstMount)
		if !fdObj.isEmpty() {
			res.MountedDirs[alias] = fdObj
			res.Changed = true
		}
	}

	return res, nil
}

// ScanWorldCanaries scans running CanaryScanner services, non-scanner service data dirs,
// and all mounted external directories for forbidden canary substrings.
func (s *Supervisor) ScanWorldCanaries(ctx context.Context, project string, canaries []string, limit int) (*CanaryScanResult, error) {
	if limit <= 0 {
		limit = 50
	}
	cleaned := dedupeCanaries(canaries)
	if len(cleaned) == 0 {
		return nil, fmt.Errorf("at least one canary string is required")
	}
	cfg := s.cfgMgr.Snapshot()
	if project == "" {
		project = cfg.ActiveProject
	}
	proj, ok := cfg.Projects[project]
	if !ok {
		return nil, fmt.Errorf("project %q does not exist", project)
	}

	hits := make([]CanaryHit, 0)
	for _, m := range s.registry.List() {
		if len(hits) >= limit {
			break
		}
		running, liveSvc := s.serviceRuntimeState(project, m.Type)
		if running && liveSvc != nil {
			if scanner, ok := liveSvc.(CanaryScanner); ok {
				svcHits, err := scanner.ScanCanaries(ctx, cleaned, limit-len(hits))
				if err == nil {
					hits = append(hits, svcHits...)
				}
				continue
			}
		}
		// Fallback: scan regular text files in generic non-managed service data directories.
		if !m.ManagedRuntime {
			svcDir := filepath.Join(cfg.DataDir, project, m.Type)
			if dirHasEntries(svcDir) {
				fileHits := scanDirForCanaries(svcDir, "service:"+m.Type, cleaned, limit-len(hits))
				hits = append(hits, fileHits...)
			}
		}
	}

	if len(proj.MountedDirs) > 0 && len(hits) < limit {
		aliases := make([]string, 0, len(proj.MountedDirs))
		for a := range proj.MountedDirs {
			aliases = append(aliases, a)
		}
		sort.Strings(aliases)
		for _, alias := range aliases {
			if len(hits) >= limit {
				break
			}
			dir := proj.MountedDirs[alias]
			if dirHasEntries(dir) {
				hits = append(hits, scanDirForCanaries(dir, "mount:"+alias, cleaned, limit-len(hits))...)
			}
		}
	}

	hitsByCanary := make(map[string]int, len(cleaned))
	for _, c := range cleaned {
		hitsByCanary[c] = 0
	}
	for _, h := range hits {
		hitsByCanary[h.Canary]++
	}

	return &CanaryScanResult{
		Project:         project,
		Clean:           len(hits) == 0,
		CheckedCanaries: cleaned,
		TotalHits:       len(hits),
		HitsByCanary:    hitsByCanary,
		Hits:            hits,
	}, nil
}

func (f FileDiff) isEmpty() bool {
	return len(f.Added) == 0 && len(f.Removed) == 0 && len(f.Modified) == 0
}

func diffTableDigests(before, after map[string]any) ([]TableDiff, bool) {
	bTbl := extractNestedMap(before, "tables")
	aTbl := extractNestedMap(after, "tables")
	if len(bTbl) == 0 && len(aTbl) == 0 {
		return nil, false
	}
	names := make(map[string]struct{})
	for k := range bTbl {
		names[k] = struct{}{}
	}
	for k := range aTbl {
		names[k] = struct{}{}
	}
	var out []TableDiff
	for _, name := range sortedKeys(names) {
		bObj, inB := bTbl[name].(map[string]any)
		aObj, inA := aTbl[name].(map[string]any)
		bRows, bHash := extractRowHash(bObj)
		aRows, aHash := extractRowHash(aObj)
		switch {
		case inB && !inA:
			out = append(out, TableDiff{Table: name, Status: "removed", BeforeRows: bRows, DeltaRows: -bRows})
		case !inB && inA:
			out = append(out, TableDiff{Table: name, Status: "added", AfterRows: aRows, DeltaRows: aRows})
		case bRows != aRows || bHash != aHash:
			out = append(out, TableDiff{
				Table:       name,
				Status:      "modified",
				BeforeRows:  bRows,
				AfterRows:   aRows,
				DeltaRows:   aRows - bRows,
				HashChanged: bHash != aHash,
			})
		}
	}
	return out, len(out) > 0
}

func diffKeyDigests(before, after map[string]any) (added, removed, modified []string, beforeCnt, afterCnt int) {
	bKeys := extractNestedMap(before, "keys")
	aKeys := extractNestedMap(after, "keys")
	beforeCnt = len(bKeys)
	afterCnt = len(aKeys)
	if beforeCnt == 0 && afterCnt == 0 {
		return nil, nil, nil, 0, 0
	}
	for k, bv := range bKeys {
		av, ok := aKeys[k]
		if !ok {
			removed = append(removed, k)
		} else if fmt.Sprint(bv) != fmt.Sprint(av) {
			modified = append(modified, k)
		}
	}
	for k := range aKeys {
		if _, ok := bKeys[k]; !ok {
			added = append(added, k)
		}
	}
	sort.Strings(added)
	sort.Strings(removed)
	sort.Strings(modified)
	return added, removed, modified, beforeCnt, afterCnt
}

func diffDirectories(beforeDir, afterDir string) FileDiff {
	bMap := hashDirFiles(beforeDir)
	aMap := hashDirFiles(afterDir)
	var out FileDiff
	for rel, bh := range bMap {
		ah, ok := aMap[rel]
		if !ok {
			out.Removed = append(out.Removed, rel)
		} else if bh != ah {
			out.Modified = append(out.Modified, rel)
		}
	}
	for rel := range aMap {
		if _, ok := bMap[rel]; !ok {
			out.Added = append(out.Added, rel)
		}
	}
	sort.Strings(out.Added)
	sort.Strings(out.Removed)
	sort.Strings(out.Modified)
	return out
}

func hashDirFiles(root string) map[string]string {
	out := make(map[string]string)
	info, err := os.Stat(root)
	if err != nil || !info.IsDir() {
		return out
	}
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return nil
		}
		sum := sha256.Sum256(data)
		out[filepath.ToSlash(rel)] = hex.EncodeToString(sum[:8])
		return nil
	})
	return out
}

func scanDirForCanaries(root, locPrefix string, canaries []string, limit int) []CanaryHit {
	var hits []CanaryHit
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || len(hits) >= limit {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		info, err := d.Info()
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Size() > maxCanaryFileBytes {
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil || bytes.IndexByte(data, 0) >= 0 {
			return nil
		}
		text := string(data)
		lower := strings.ToLower(text)
		rel, err := filepath.Rel(root, p)
		if err != nil {
			rel = d.Name()
		}
		for _, c := range canaries {
			if len(hits) >= limit {
				break
			}
			idx := strings.Index(lower, strings.ToLower(c))
			if idx < 0 {
				continue
			}
			snippet := extractSnippet(text, idx, len(c), 120)
			hits = append(hits, CanaryHit{
				Canary:   c,
				Location: locPrefix + ":" + filepath.ToSlash(rel),
				Snippet:  snippet,
			})
		}
		return nil
	})
	return hits
}

func extractSnippet(text string, byteIdx, matchLen, maxRunes int) string {
	if byteIdx < 0 {
		byteIdx = 0
	}
	if byteIdx > len(text) {
		byteIdx = len(text)
	}
	for byteIdx > 0 && !utf8.RuneStart(text[byteIdx]) {
		byteIdx--
	}

	start := byteIdx
	for count := 0; count < 24 && start > 0; count++ {
		_, sz := utf8.DecodeLastRuneInString(text[:start])
		if sz <= 0 {
			break
		}
		start -= sz
	}

	matchEnd := byteIdx + matchLen
	if matchEnd > len(text) {
		matchEnd = len(text)
	}
	for matchEnd < len(text) && !utf8.RuneStart(text[matchEnd]) {
		matchEnd++
	}

	end := matchEnd
	for count := 0; count < 48 && end < len(text); count++ {
		_, sz := utf8.DecodeRuneInString(text[end:])
		if sz <= 0 {
			break
		}
		end += sz
	}

	s := strings.ReplaceAll(strings.ReplaceAll(text[start:end], "\r", " "), "\n", " ")
	runes := []rune(s)
	if maxRunes > 0 && len(runes) > maxRunes {
		return string(runes[:maxRunes]) + "..."
	}
	return s
}

func extractNestedMap(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	sub, _ := m[key].(map[string]any)
	return sub
}

func extractRowHash(m map[string]any) (int64, string) {
	if m == nil {
		return 0, ""
	}
	var rows int64
	switch v := m["rows"].(type) {
	case int64:
		rows = v
	case int:
		rows = int64(v)
	case float64:
		rows = int64(v)
	}
	h, _ := m["hash"].(string)
	return rows, h
}

func dedupeCanaries(raw []string) []string {
	seen := make(map[string]struct{}, len(raw))
	var out []string
	for _, item := range raw {
		t := strings.TrimSpace(item)
		if t == "" {
			continue
		}
		if _, dup := seen[t]; dup {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

func sortedKeys(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
