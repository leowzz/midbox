package smtp

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type journalEntry struct {
	Op     string       `json:"op"` // add | read | delete | clear
	Record *indexRecord `json:"record,omitempty"`
	ID     string       `json:"id,omitempty"`
	Read   bool         `json:"read,omitempty"`
}

func (s *messageStore) loadFromDisk() error {
	loaded := make(map[string]*indexRecord)
	var order []string
	needsCompact := false

	if f, err := os.Open(s.indexPath); err == nil {
		sc := bufio.NewScanner(f)
		// Allow up to 2MB per JSONL line.
		sc.Buffer(make([]byte, 64*1024), 2*1024*1024)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" {
				continue
			}
			var je journalEntry
			if err := json.Unmarshal([]byte(line), &je); err != nil {
				needsCompact = true
				continue
			}
			switch je.Op {
			case "add":
				if je.Record == nil || !validMessageID(je.Record.Summary.ID) {
					continue
				}
				id := je.Record.Summary.ID
				if _, exists := loaded[id]; !exists {
					order = append(order, id)
				}
				loaded[id] = je.Record
			case "read":
				if rec, ok := loaded[je.ID]; ok {
					rec.Summary.Read = je.Read
				}
				needsCompact = true
			case "delete":
				delete(loaded, je.ID)
				needsCompact = true
			case "clear":
				loaded = make(map[string]*indexRecord)
				order = nil
				needsCompact = true
			}
		}
		_ = f.Close()
	}

	// Keep only entries whose .eml still exists on disk.
	var validRecords []*indexRecord
	seen := make(map[string]struct{})
	for _, id := range order {
		rec, ok := loaded[id]
		if !ok {
			continue
		}
		emlPath := filepath.Join(s.messagesDir, id+".eml")
		st, err := os.Stat(emlPath)
		if err != nil {
			needsCompact = true
			continue
		}
		rec.Summary.Size = int(st.Size())
		if rec.Summary.Attachments == nil {
			rec.Summary.Attachments = []AttachmentMeta{}
		}
		if rec.Summary.OTPCodes == nil {
			rec.Summary.OTPCodes = []string{}
		}
		if rec.Summary.To == nil {
			rec.Summary.To = []string{}
		}
		if rec.Summary.EnvelopeTo == nil {
			rec.Summary.EnvelopeTo = []string{}
		}
		validRecords = append(validRecords, rec)
		seen[id] = struct{}{}
	}

	// Recover any orphaned .eml files written before a crash prior to index append.
	if entries, err := os.ReadDir(s.messagesDir); err == nil {
		var orphans []string
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".eml") {
				continue
			}
			id := strings.TrimSuffix(e.Name(), ".eml")
			if !validMessageID(id) {
				continue
			}
			if _, ok := seen[id]; ok {
				continue
			}
			orphans = append(orphans, id)
		}
		sort.Strings(orphans)
		for _, id := range orphans {
			emlPath := filepath.Join(s.messagesDir, id+".eml")
			raw, err := os.ReadFile(emlPath)
			if err != nil {
				continue
			}
			receivedAt := time.Now().UTC()
			if st, serr := os.Stat(emlPath); serr == nil {
				receivedAt = st.ModTime().UTC()
			}
			rec := buildIndexRecord(id, "", nil, "", "", raw, receivedAt)
			validRecords = append(validRecords, rec)
			seen[id] = struct{}{}
			needsCompact = true
		}
	}

	// Sort chronologically by ReceivedAt, tie-breaking by ID.
	sort.Slice(validRecords, func(i, j int) bool {
		ti, tj := validRecords[i].Summary.ReceivedAt, validRecords[j].Summary.ReceivedAt
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		return validRecords[i].Summary.ID < validRecords[j].Summary.ID
	})

	// Enforce maxMessages on load.
	evictedOnLoad := 0
	if len(validRecords) > s.maxMessages {
		excess := len(validRecords) - s.maxMessages
		for _, old := range validRecords[:excess] {
			_ = os.Remove(filepath.Join(s.messagesDir, old.Summary.ID+".eml"))
		}
		validRecords = validRecords[excess:]
		evictedOnLoad = excess
		needsCompact = true
	}

	s.records = validRecords
	s.byID = make(map[string]*indexRecord, len(validRecords))
	s.storageBytes = 0
	for _, rec := range validRecords {
		s.byID[rec.Summary.ID] = rec
		s.storageBytes += int64(rec.Summary.Size)
	}

	if evictedOnLoad > 0 {
		s.logger.Info("store.evicted", fmt.Sprintf("SMTP store evicted %d oldest messages on load (%d retained)", evictedOnLoad, len(validRecords)), map[string]any{
			"evicted":  evictedOnLoad,
			"retained": len(validRecords),
		})
	}
	if needsCompact {
		msgs, bytes, err := s.compactLocked()
		if err != nil {
			return err
		}
		s.logger.Info("store.compacted", fmt.Sprintf("SMTP store index compacted (%d messages, %d bytes)", msgs, bytes), map[string]any{
			"messages": msgs,
			"bytes":    bytes,
		})
	}
	return nil
}

func (s *messageStore) appendJournalLocked(entry journalEntry) error {
	line, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	f, err := os.OpenFile(s.indexPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(line); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func (s *messageStore) compactLocked() (int, int64, error) {
	var buf []byte
	for _, rec := range s.records {
		line, err := json.Marshal(journalEntry{Op: "add", Record: rec})
		if err != nil {
			return 0, 0, err
		}
		buf = append(buf, line...)
		buf = append(buf, '\n')
	}
	if err := writeFileAtomic(s.indexPath, buf, 0o644); err != nil {
		return 0, 0, err
	}
	s.deadOps = 0
	return len(s.records), int64(len(buf)), nil
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}
