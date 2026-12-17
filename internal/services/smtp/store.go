package smtp

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrNotFound is returned when a requested message or attachment does not exist.
	ErrNotFound = errors.New("message not found")
	// ErrAttachmentNotFound is returned when a requested attachment index is out of bounds.
	ErrAttachmentNotFound = errors.New("attachment not found")
)

// MessageSummary is the lightweight metadata stored in index.jsonl and returned in list views.
type MessageSummary struct {
	ID              string           `json:"id"`
	EnvelopeFrom    string           `json:"envelope_from"`
	EnvelopeTo      []string         `json:"envelope_to"`
	From            string           `json:"from"`
	To              []string         `json:"to"`
	Cc              []string         `json:"cc,omitempty"`
	Subject         string           `json:"subject"`
	Snippet         string           `json:"snippet"`
	Date            time.Time        `json:"date"`
	ReceivedAt      time.Time        `json:"received_at"`
	MessageID       string           `json:"message_id,omitempty"`
	Size            int              `json:"size"`
	Read            bool             `json:"read"`
	HasHTML         bool             `json:"has_html"`
	HasText         bool             `json:"has_text"`
	AttachmentCount int              `json:"attachment_count"`
	Attachments     []AttachmentMeta `json:"attachments"`
	OTPCodes        []string         `json:"otp_codes"`
	OTPCode         string           `json:"otp_code,omitempty"`
	RemoteAddr      string           `json:"remote_addr,omitempty"`
	Helo            string           `json:"helo,omitempty"`
}

// MessageDetail is the complete parsed email plus raw RFC 5322 source returned by inspect("get").
type MessageDetail struct {
	ID           string              `json:"id"`
	EnvelopeFrom string              `json:"envelope_from"`
	EnvelopeTo   []string            `json:"envelope_to"`
	From         string              `json:"from"`
	To           []string            `json:"to"`
	Cc           []string            `json:"cc,omitempty"`
	Subject      string              `json:"subject"`
	Date         time.Time           `json:"date"`
	ReceivedAt   time.Time           `json:"received_at"`
	MessageID    string              `json:"message_id,omitempty"`
	Size         int                 `json:"size"`
	Read         bool                `json:"read"`
	RemoteAddr   string              `json:"remote_addr,omitempty"`
	Helo         string              `json:"helo,omitempty"`
	Headers      map[string][]string `json:"headers"`
	TextBody     string              `json:"text_body"`
	HTMLBody     string              `json:"html_body"`
	Attachments  []AttachmentMeta    `json:"attachments"`
	OTPCodes     []string            `json:"otp_codes"`
	OTPCode      string              `json:"otp_code,omitempty"`
	Raw          string              `json:"raw"`
}

type indexRecord struct {
	Summary    MessageSummary `json:"summary"`
	SearchBody string         `json:"search_body,omitempty"`
}

type journalEntry struct {
	Op     string       `json:"op"` // add | read | delete | clear
	Record *indexRecord `json:"record,omitempty"`
	ID     string       `json:"id,omitempty"`
	Read   bool         `json:"read,omitempty"`
}

type messageStore struct {
	mu           sync.RWMutex
	dataDir      string
	messagesDir  string
	indexPath    string
	persist      bool
	maxMessages  int
	records      []*indexRecord          // oldest -> newest
	byID         map[string]*indexRecord // fast lookup
	memRaw       map[string][]byte       // used when persist == false
	storageBytes int64
	deadOps      int
	seq          atomic.Uint64
}

const (
	compactThreshold = 32
	maxSearchBodyLen = 16 * 1024
)

func newMessageStore(dataDir string, maxMessages int, persist bool) (*messageStore, error) {
	if maxMessages < 10 {
		maxMessages = 10
	}
	st := &messageStore{
		dataDir:     dataDir,
		persist:     persist && dataDir != "",
		maxMessages: maxMessages,
		byID:        make(map[string]*indexRecord),
		memRaw:      make(map[string][]byte),
	}
	if st.persist {
		st.messagesDir = filepath.Join(dataDir, "messages")
		st.indexPath = filepath.Join(dataDir, "index.jsonl")
		if err := os.MkdirAll(st.messagesDir, 0o755); err != nil {
			return nil, fmt.Errorf("create smtp messages dir: %w", err)
		}
		if err := st.loadFromDisk(); err != nil {
			return nil, err
		}
	}
	return st, nil
}

func (s *messageStore) nextID(ts time.Time) string {
	n := s.seq.Add(1)
	return fmt.Sprintf("msg-%d-%06d", ts.UTC().UnixNano(), n)
}

func validMessageID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	if strings.ContainsAny(id, `/\`) || strings.Contains(id, "..") {
		return false
	}
	return filepath.Base(id) == id
}

func buildSearchBody(textBody, htmlBody string) string {
	var parts []string
	if strings.TrimSpace(textBody) != "" {
		parts = append(parts, textBody)
	}
	if stripped := stripHTML(htmlBody); stripped != "" {
		parts = append(parts, stripped)
	}
	combined := strings.ToLower(strings.Join(parts, "\n"))
	if len(combined) > maxSearchBodyLen {
		combined = combined[:maxSearchBodyLen]
	}
	return combined
}

func buildIndexRecord(id, envFrom string, envTo []string, remoteAddr, helo string, raw []byte, receivedAt time.Time) *indexRecord {
	parsed, _ := ParseMIME(raw, receivedAt, false)
	from := parsed.From
	if from == "" {
		from = envFrom
	}
	to := parsed.To
	if len(to) == 0 && len(envTo) > 0 {
		to = append([]string(nil), envTo...)
	}
	if to == nil {
		to = []string{}
	}
	envToCopy := append([]string(nil), envTo...)
	if envToCopy == nil {
		envToCopy = []string{}
	}
	atts := parsed.Attachments
	if atts == nil {
		atts = []AttachmentMeta{}
	}
	otps := parsed.OTPCodes
	if otps == nil {
		otps = []string{}
	}

	summary := MessageSummary{
		ID:              id,
		EnvelopeFrom:    envFrom,
		EnvelopeTo:      envToCopy,
		From:            from,
		To:              to,
		Cc:              parsed.Cc,
		Subject:         parsed.Subject,
		Snippet:         parsed.Snippet,
		Date:            parsed.Date,
		ReceivedAt:      receivedAt,
		MessageID:       parsed.MessageID,
		Size:            len(raw),
		Read:            false,
		HasHTML:         parsed.HTMLBody != "",
		HasText:         parsed.TextBody != "",
		AttachmentCount: len(atts),
		Attachments:     atts,
		OTPCodes:        otps,
		OTPCode:         parsed.OTPCode,
		RemoteAddr:      remoteAddr,
		Helo:            helo,
	}
	return &indexRecord{
		Summary:    summary,
		SearchBody: buildSearchBody(parsed.TextBody, parsed.HTMLBody),
	}
}

// Add parses, persists, and indexes a newly caught email, evicting oldest entries past maxMessages.
func (s *messageStore) Add(envFrom string, envTo []string, remoteAddr, helo string, raw []byte) (MessageSummary, error) {
	now := time.Now().UTC()
	id := s.nextID(now)
	rawCopy := make([]byte, len(raw))
	copy(rawCopy, raw)

	rec := buildIndexRecord(id, envFrom, envTo, remoteAddr, helo, rawCopy, now)

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.persist {
		emlPath := filepath.Join(s.messagesDir, id+".eml")
		if err := writeFileAtomic(emlPath, rawCopy, 0o644); err != nil {
			return MessageSummary{}, fmt.Errorf("write eml %s: %w", id, err)
		}
		if err := s.appendJournalLocked(journalEntry{Op: "add", Record: rec}); err != nil {
			_ = os.Remove(emlPath)
			return MessageSummary{}, fmt.Errorf("append index: %w", err)
		}
	} else {
		s.memRaw[id] = rawCopy
	}

	s.records = append(s.records, rec)
	s.byID[id] = rec
	s.storageBytes += int64(len(rawCopy))

	// Evict oldest messages beyond maxMessages.
	evicted := 0
	for len(s.records) > s.maxMessages {
		oldest := s.records[0]
		s.records[0] = nil
		s.records = s.records[1:]
		delete(s.byID, oldest.Summary.ID)
		s.storageBytes -= int64(oldest.Summary.Size)
		if s.storageBytes < 0 {
			s.storageBytes = 0
		}
		if s.persist {
			_ = os.Remove(filepath.Join(s.messagesDir, oldest.Summary.ID+".eml"))
			_ = s.appendJournalLocked(journalEntry{Op: "delete", ID: oldest.Summary.ID})
		} else {
			delete(s.memRaw, oldest.Summary.ID)
		}
		evicted++
	}
	if evicted > 0 {
		s.deadOps += evicted
	}
	if s.persist && s.deadOps >= compactThreshold {
		_ = s.compactLocked()
	}

	return cloneSummary(rec.Summary), nil
}

// List searches and paginates messages, newest first.
func (s *messageStore) List(query string, limit, offset int) (items []MessageSummary, total int, unread int, matched int) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	if offset < 0 {
		offset = 0
	}
	q := strings.ToLower(strings.TrimSpace(query))

	s.mu.RLock()
	defer s.mu.RUnlock()

	total = len(s.records)
	var allMatched []*indexRecord
	for i := len(s.records) - 1; i >= 0; i-- {
		rec := s.records[i]
		if !rec.Summary.Read {
			unread++
		}
		if q == "" || matchesQuery(rec, q) {
			allMatched = append(allMatched, rec)
		}
	}

	matched = len(allMatched)
	if offset >= matched {
		return []MessageSummary{}, total, unread, matched
	}
	end := min(offset+limit, matched)
	items = make([]MessageSummary, 0, end-offset)
	for _, rec := range allMatched[offset:end] {
		items = append(items, cloneSummary(rec.Summary))
	}
	return items, total, unread, matched
}

func matchesQuery(rec *indexRecord, q string) bool {
	sm := &rec.Summary
	if strings.Contains(strings.ToLower(sm.Subject), q) ||
		strings.Contains(strings.ToLower(sm.From), q) ||
		strings.Contains(strings.ToLower(sm.EnvelopeFrom), q) ||
		strings.Contains(strings.ToLower(sm.Snippet), q) ||
		strings.Contains(strings.ToLower(sm.MessageID), q) {
		return true
	}
	for _, addr := range sm.To {
		if strings.Contains(strings.ToLower(addr), q) {
			return true
		}
	}
	for _, addr := range sm.Cc {
		if strings.Contains(strings.ToLower(addr), q) {
			return true
		}
	}
	for _, addr := range sm.EnvelopeTo {
		if strings.Contains(strings.ToLower(addr), q) {
			return true
		}
	}
	for _, code := range sm.OTPCodes {
		if strings.Contains(code, q) {
			return true
		}
	}
	if rec.SearchBody != "" && strings.Contains(rec.SearchBody, q) {
		return true
	}
	return false
}

// Get returns the full parsed message and raw .eml content.
func (s *messageStore) Get(id string) (*MessageDetail, error) {
	if !validMessageID(id) {
		return nil, ErrNotFound
	}
	s.mu.RLock()
	rec, ok := s.byID[id]
	if !ok {
		s.mu.RUnlock()
		return nil, ErrNotFound
	}
	sm := cloneSummary(rec.Summary)
	var raw []byte
	var err error
	if s.persist {
		emlPath := filepath.Join(s.messagesDir, id+".eml")
		s.mu.RUnlock()
		raw, err = os.ReadFile(emlPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, ErrNotFound
			}
			return nil, fmt.Errorf("read eml %s: %w", id, err)
		}
	} else {
		mem := s.memRaw[id]
		raw = make([]byte, len(mem))
		copy(raw, mem)
		s.mu.RUnlock()
	}

	parsed, _ := ParseMIME(raw, sm.ReceivedAt, false)
	from := parsed.From
	if from == "" {
		from = sm.From
	}
	to := parsed.To
	if len(to) == 0 {
		to = sm.To
	}

	return &MessageDetail{
		ID:           sm.ID,
		EnvelopeFrom: sm.EnvelopeFrom,
		EnvelopeTo:   sm.EnvelopeTo,
		From:         from,
		To:           to,
		Cc:           parsed.Cc,
		Subject:      parsed.Subject,
		Date:         parsed.Date,
		ReceivedAt:   sm.ReceivedAt,
		MessageID:    parsed.MessageID,
		Size:         len(raw),
		Read:         sm.Read,
		RemoteAddr:   sm.RemoteAddr,
		Helo:         sm.Helo,
		Headers:      parsed.Headers,
		TextBody:     parsed.TextBody,
		HTMLBody:     parsed.HTMLBody,
		Attachments:  parsed.Attachments,
		OTPCodes:     parsed.OTPCodes,
		OTPCode:      parsed.OTPCode,
		Raw:          string(raw),
	}, nil
}

// GetAttachment extracts and returns the decoded attachment payload at index.
func (s *messageStore) GetAttachment(id string, index int) (*AttachmentData, error) {
	if !validMessageID(id) {
		return nil, ErrNotFound
	}
	s.mu.RLock()
	rec, ok := s.byID[id]
	if !ok {
		s.mu.RUnlock()
		return nil, ErrNotFound
	}
	receivedAt := rec.Summary.ReceivedAt
	var raw []byte
	var err error
	if s.persist {
		emlPath := filepath.Join(s.messagesDir, id+".eml")
		s.mu.RUnlock()
		raw, err = os.ReadFile(emlPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, ErrNotFound
			}
			return nil, fmt.Errorf("read eml %s: %w", id, err)
		}
	} else {
		mem := s.memRaw[id]
		raw = make([]byte, len(mem))
		copy(raw, mem)
		s.mu.RUnlock()
	}

	_, atts := ParseMIME(raw, receivedAt, true)
	if index < 0 || index >= len(atts) {
		return nil, ErrAttachmentNotFound
	}
	att := atts[index]
	return &att, nil
}

// MarkRead updates the read flag of a message.
func (s *messageStore) MarkRead(id string, read bool) error {
	if !validMessageID(id) {
		return ErrNotFound
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.byID[id]
	if !ok {
		return ErrNotFound
	}
	if rec.Summary.Read == read {
		return nil
	}
	rec.Summary.Read = read
	if s.persist {
		if err := s.appendJournalLocked(journalEntry{Op: "read", ID: id, Read: read}); err != nil {
			return err
		}
		s.deadOps++
		if s.deadOps >= compactThreshold {
			_ = s.compactLocked()
		}
	}
	return nil
}

// Delete removes a single message from index and disk.
func (s *messageStore) Delete(id string) (bool, error) {
	if !validMessageID(id) {
		return false, ErrNotFound
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.byID[id]
	if !ok {
		return false, ErrNotFound
	}
	delete(s.byID, id)
	for i, r := range s.records {
		if r.Summary.ID == id {
			s.records = append(s.records[:i], s.records[i+1:]...)
			break
		}
	}
	s.storageBytes -= int64(rec.Summary.Size)
	if s.storageBytes < 0 {
		s.storageBytes = 0
	}

	if s.persist {
		_ = os.Remove(filepath.Join(s.messagesDir, id+".eml"))
		if err := s.appendJournalLocked(journalEntry{Op: "delete", ID: id}); err != nil {
			return true, err
		}
		s.deadOps++
		if s.deadOps >= compactThreshold {
			_ = s.compactLocked()
		}
	} else {
		delete(s.memRaw, id)
	}
	return true, nil
}

// Clear deletes all caught messages and rewrites an empty index atomically.
func (s *messageStore) Clear() (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	count := len(s.records)
	if s.persist {
		for _, rec := range s.records {
			_ = os.Remove(filepath.Join(s.messagesDir, rec.Summary.ID+".eml"))
		}
		// Clean up any stray .eml files in messagesDir as well.
		if entries, err := os.ReadDir(s.messagesDir); err == nil {
			for _, e := range entries {
				if !e.IsDir() && strings.HasSuffix(e.Name(), ".eml") {
					_ = os.Remove(filepath.Join(s.messagesDir, e.Name()))
				}
			}
		}
	}
	s.records = nil
	s.byID = make(map[string]*indexRecord)
	s.memRaw = make(map[string][]byte)
	s.storageBytes = 0
	s.deadOps = 0

	if s.persist {
		if err := s.compactLocked(); err != nil {
			return count, err
		}
	}
	return count, nil
}

// Stats returns live counts and storage footprint.
func (s *messageStore) Stats() (total int, unread int, storageBytes int64) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	total = len(s.records)
	for _, rec := range s.records {
		if !rec.Summary.Read {
			unread++
		}
	}
	storageBytes = s.storageBytes
	if s.persist {
		if st, err := os.Stat(s.indexPath); err == nil {
			storageBytes += st.Size()
		}
	}
	return total, unread, storageBytes
}

// Close compacts pending dead operations before shutdown.
func (s *messageStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.persist && s.deadOps > 0 {
		return s.compactLocked()
	}
	return nil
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
	if len(validRecords) > s.maxMessages {
		excess := len(validRecords) - s.maxMessages
		for _, old := range validRecords[:excess] {
			_ = os.Remove(filepath.Join(s.messagesDir, old.Summary.ID+".eml"))
		}
		validRecords = validRecords[excess:]
		needsCompact = true
	}

	s.records = validRecords
	s.byID = make(map[string]*indexRecord, len(validRecords))
	s.storageBytes = 0
	for _, rec := range validRecords {
		s.byID[rec.Summary.ID] = rec
		s.storageBytes += int64(rec.Summary.Size)
	}

	if needsCompact {
		return s.compactLocked()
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

func (s *messageStore) compactLocked() error {
	var buf []byte
	for _, rec := range s.records {
		line, err := json.Marshal(journalEntry{Op: "add", Record: rec})
		if err != nil {
			return err
		}
		buf = append(buf, line...)
		buf = append(buf, '\n')
	}
	if err := writeFileAtomic(s.indexPath, buf, 0o644); err != nil {
		return err
	}
	s.deadOps = 0
	return nil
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

func cloneSummary(in MessageSummary) MessageSummary {
	out := in
	if in.EnvelopeTo != nil {
		out.EnvelopeTo = append([]string(nil), in.EnvelopeTo...)
	} else {
		out.EnvelopeTo = []string{}
	}
	if in.To != nil {
		out.To = append([]string(nil), in.To...)
	} else {
		out.To = []string{}
	}
	if in.Cc != nil {
		out.Cc = append([]string(nil), in.Cc...)
	}
	if in.Attachments != nil {
		out.Attachments = append([]AttachmentMeta(nil), in.Attachments...)
	} else {
		out.Attachments = []AttachmentMeta{}
	}
	if in.OTPCodes != nil {
		out.OTPCodes = append([]string(nil), in.OTPCodes...)
	} else {
		out.OTPCodes = []string{}
	}
	return out
}
