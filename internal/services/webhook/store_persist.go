package webhook

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type persistedIndexEntry struct {
	Detail RequestDetail `json:"detail"`
}

func (st *webhookStore) initPersistence() error {
	st.bodiesDir = filepath.Join(st.dataDir, "bodies")
	st.indexPath = filepath.Join(st.dataDir, "index.jsonl")
	st.rulesPath = filepath.Join(st.dataDir, "rules.json")
	st.targetsPath = filepath.Join(st.dataDir, "targets.json")

	if err := os.MkdirAll(st.bodiesDir, 0o755); err != nil {
		return fmt.Errorf("create webhook bodies dir: %w", err)
	}
	if err := st.loadTargetsFromDisk(); err != nil && st.logger != nil {
		st.logger.Warn("webhook.load_targets", "failed to load webhook targets", map[string]any{"error": err.Error()})
	}
	if err := st.loadRulesFromDisk(); err != nil && st.logger != nil {
		st.logger.Warn("webhook.load_rules", "failed to load webhook rules", map[string]any{"error": err.Error()})
	}
	if err := st.loadIndexFromDisk(); err != nil && st.logger != nil {
		st.logger.Warn("webhook.load_index", "failed to load webhook index", map[string]any{"error": err.Error()})
	}
	return nil
}

func (st *webhookStore) bodyFilePath(id string) string {
	clean := filepath.Base(strings.TrimSpace(id))
	return filepath.Join(st.bodiesDir, clean+".bin")
}

func (st *webhookStore) writeBodyFile(id string, body []byte) error {
	if !st.persist {
		return nil
	}
	return writeFileAtomic(st.bodyFilePath(id), body, 0o644)
}

func (st *webhookStore) removeBodyFile(id string) {
	if !st.persist {
		return
	}
	_ = os.Remove(st.bodyFilePath(id))
}

func (st *webhookStore) appendIndexRecordLocked(detail RequestDetail) error {
	if !st.persist {
		return nil
	}
	entry := persistedIndexEntry{Detail: stripBodyPayload(detail)}
	line, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	f, err := os.OpenFile(st.indexPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(line)
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func (st *webhookStore) rewriteIndexLocked() error {
	if !st.persist {
		return nil
	}
	var buf []byte
	for _, id := range st.order {
		rec := st.records[id]
		if rec == nil {
			continue
		}
		line, err := json.Marshal(persistedIndexEntry{Detail: stripBodyPayload(rec.detail)})
		if err != nil {
			continue
		}
		buf = append(buf, line...)
		buf = append(buf, '\n')
	}
	return writeFileAtomic(st.indexPath, buf, 0o644)
}

func (st *webhookStore) loadIndexFromDisk() error {
	f, err := os.Open(st.indexPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var entry persistedIndexEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		d := entry.Detail
		if d.ID == "" {
			continue
		}
		rawBody, _ := os.ReadFile(st.bodyFilePath(d.ID))
		populateBodyViews(&d, rawBody)
		if _, exists := st.records[d.ID]; !exists {
			st.order = append(st.order, d.ID)
		}
		st.records[d.ID] = &storedRecord{
			detail:  d,
			rawBody: rawBody,
		}
		st.storageBytes += int64(len(rawBody)) + int64(len(d.ResponseBody))
	}

	// Enforce maxRequests after load.
	if len(st.order) > st.maxRequests {
		drop := len(st.order) - st.maxRequests
		for i := 0; i < drop; i++ {
			oldID := st.order[i]
			if rec, ok := st.records[oldID]; ok {
				st.storageBytes -= int64(len(rec.rawBody)) + int64(len(rec.detail.ResponseBody))
				delete(st.records, oldID)
			}
			st.removeBodyFile(oldID)
		}
		st.order = st.order[drop:]
		if st.storageBytes < 0 {
			st.storageBytes = 0
		}
		_ = st.rewriteIndexLocked()
	}
	return scanner.Err()
}

func (st *webhookStore) saveRulesLocked() error {
	if !st.persist {
		return nil
	}
	rules := make([]Rule, 0, len(st.rules))
	for _, r := range st.rules {
		rules = append(rules, cloneRule(*r))
	}
	data, err := json.MarshalIndent(rules, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return writeFileAtomic(st.rulesPath, data, 0o644)
}

func (st *webhookStore) loadRulesFromDisk() error {
	raw, err := os.ReadFile(st.rulesPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var rules []Rule
	if err := json.Unmarshal(raw, &rules); err != nil {
		return err
	}
	st.rules = make([]*Rule, 0, len(rules))
	for _, r := range rules {
		cp := NormalizeRule(r)
		if cp.ID == "" {
			cp.ID = st.nextID("rule")
		}
		st.rules = append(st.rules, &cp)
	}
	return nil
}

// stripBodyPayload avoids duplicating raw bodies inside index.jsonl because bodies live in bodies/<id>.bin.
func stripBodyPayload(d RequestDetail) RequestDetail {
	cp := cloneDetail(d)
	cp.BodyText = ""
	cp.BodyJSON = ""
	cp.BodyBase64 = ""
	return cp
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}
