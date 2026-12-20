package smtp

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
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

type messageStore struct {
	mu           sync.RWMutex
	dataDir      string
	messagesDir  string
	indexPath    string
	persist      bool
	maxMessages  int
	logger       *core.ServiceLogger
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

func newMessageStore(dataDir string, maxMessages int, persist bool, logger *core.ServiceLogger) (*messageStore, error) {
	if maxMessages < 10 {
		maxMessages = 10
	}
	st := &messageStore{
		dataDir:     dataDir,
		persist:     persist && dataDir != "",
		maxMessages: maxMessages,
		logger:      logger,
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

// Add parses, persists, and indexes a newly caught email, evicting oldest entries past maxMessages.
func (s *messageStore) Add(envFrom string, envTo []string, remoteAddr, helo string, raw []byte) (MessageSummary, error) {
	now := time.Now().UTC()
	id := s.nextID(now)
	rawCopy := make([]byte, len(raw))
	copy(rawCopy, raw)

	rec := buildIndexRecord(id, envFrom, envTo, remoteAddr, helo, rawCopy, now)

	s.mu.Lock()

	if s.persist {
		emlPath := filepath.Join(s.messagesDir, id+".eml")
		if err := writeFileAtomic(emlPath, rawCopy, 0o644); err != nil {
			s.mu.Unlock()
			return MessageSummary{}, fmt.Errorf("write eml %s: %w", id, err)
		}
		if err := s.appendJournalLocked(journalEntry{Op: "add", Record: rec}); err != nil {
			_ = os.Remove(emlPath)
			s.mu.Unlock()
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
	retained := len(s.records)
	if evicted > 0 {
		s.deadOps += evicted
	}
	var compacted bool
	var compactMsgs int
	var compactBytes int64
	if s.persist && s.deadOps >= compactThreshold {
		if msgs, bytes, err := s.compactLocked(); err == nil {
			compacted = true
			compactMsgs = msgs
			compactBytes = bytes
		}
	}
	out := cloneSummary(rec.Summary)
	s.mu.Unlock()

	if evicted > 0 {
		s.logger.Info("store.evicted", fmt.Sprintf("SMTP store evicted %d oldest messages (%d retained)", evicted, retained), map[string]any{
			"evicted":  evicted,
			"retained": retained,
		})
	}
	if compacted {
		s.logger.Info("store.compacted", fmt.Sprintf("SMTP store index compacted (%d messages, %d bytes)", compactMsgs, compactBytes), map[string]any{
			"messages": compactMsgs,
			"bytes":    compactBytes,
		})
	}

	return out, nil
}

// MarkRead updates the read flag of a message.
func (s *messageStore) MarkRead(id string, read bool) error {
	if !validMessageID(id) {
		return ErrNotFound
	}
	s.mu.Lock()

	rec, ok := s.byID[id]
	if !ok {
		s.mu.Unlock()
		return ErrNotFound
	}
	if rec.Summary.Read == read {
		s.mu.Unlock()
		return nil
	}
	prevRead := rec.Summary.Read
	rec.Summary.Read = read
	var compacted bool
	var compactMsgs int
	var compactBytes int64
	if s.persist {
		if err := s.appendJournalLocked(journalEntry{Op: "read", ID: id, Read: read}); err != nil {
			rec.Summary.Read = prevRead
			s.mu.Unlock()
			return err
		}
		s.deadOps++
		if s.deadOps >= compactThreshold {
			if msgs, bytes, err := s.compactLocked(); err == nil {
				compacted = true
				compactMsgs = msgs
				compactBytes = bytes
			}
		}
	}
	s.mu.Unlock()

	if compacted {
		s.logger.Info("store.compacted", fmt.Sprintf("SMTP store index compacted (%d messages, %d bytes)", compactMsgs, compactBytes), map[string]any{
			"messages": compactMsgs,
			"bytes":    compactBytes,
		})
	}
	return nil
}

// Delete removes a single message from index and disk.
func (s *messageStore) Delete(id string) (bool, error) {
	if !validMessageID(id) {
		return false, ErrNotFound
	}
	s.mu.Lock()

	rec, ok := s.byID[id]
	if !ok {
		s.mu.Unlock()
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

	var compacted bool
	var compactMsgs int
	var compactBytes int64
	if s.persist {
		_ = os.Remove(filepath.Join(s.messagesDir, id+".eml"))
		if err := s.appendJournalLocked(journalEntry{Op: "delete", ID: id}); err != nil {
			s.mu.Unlock()
			return true, err
		}
		s.deadOps++
		if s.deadOps >= compactThreshold {
			if msgs, bytes, err := s.compactLocked(); err == nil {
				compacted = true
				compactMsgs = msgs
				compactBytes = bytes
			}
		}
	} else {
		delete(s.memRaw, id)
	}
	s.mu.Unlock()

	if compacted {
		s.logger.Info("store.compacted", fmt.Sprintf("SMTP store index compacted (%d messages, %d bytes)", compactMsgs, compactBytes), map[string]any{
			"messages": compactMsgs,
			"bytes":    compactBytes,
		})
	}
	return true, nil
}

// Clear deletes all caught messages and rewrites an empty index atomically.
func (s *messageStore) Clear() (int, error) {
	s.mu.Lock()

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

	var err error
	if s.persist {
		_, _, err = s.compactLocked()
	}
	s.mu.Unlock()
	if err != nil {
		return count, err
	}
	s.logger.Info("inbox.cleared", fmt.Sprintf("SMTP inbox cleared (%d messages deleted)", count), map[string]any{
		"deleted": count,
	})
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
	if s.persist && s.deadOps > 0 {
		msgs, bytes, err := s.compactLocked()
		s.mu.Unlock()
		if err == nil {
			s.logger.Info("store.compacted", fmt.Sprintf("SMTP store index compacted (%d messages, %d bytes)", msgs, bytes), map[string]any{
				"messages": msgs,
				"bytes":    bytes,
			})
		}
		return err
	}
	s.mu.Unlock()
	return nil
}
