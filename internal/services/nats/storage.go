package nats

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// HistoryMessage represents a published NATS message captured in the history ring buffer.
type HistoryMessage struct {
	Seq        uint64            `json:"seq"`
	Ts         string            `json:"ts"`
	Subject    string            `json:"subject"`
	ReplyTo    string            `json:"reply_to,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
	Status     string            `json:"status,omitempty"`
	Payload    string            `json:"payload"`
	PayloadB64 string            `json:"payload_b64"`
	Size       int               `json:"size"`
	IsBinary   bool              `json:"is_binary"`
	ClientID   uint64            `json:"client_id,omitempty"`
	ClientName string            `json:"client_name"`
}

// HistoryRing is a bounded, concurrency-safe ring buffer of recent NATS messages
// with optional atomic JSONL persistence to <DataDir>/history.jsonl.
type HistoryRing struct {
	mu        sync.RWMutex
	persistMu sync.Mutex

	buf   []HistoryMessage
	cap   int
	head  int
	count int
	seq   uint64

	path     string
	persist  bool
	dirty    atomic.Bool
	notifyCh chan struct{}
	fileSize atomic.Int64
}

func NewHistoryRing(capacity int, dataDir string, persist bool) *HistoryRing {
	if capacity < 50 {
		capacity = 50
	}
	if capacity > 50000 {
		capacity = 50000
	}
	var p string
	if dataDir != "" && persist {
		p = filepath.Join(dataDir, "history.jsonl")
	}
	return &HistoryRing{
		buf:      make([]HistoryMessage, capacity),
		cap:      capacity,
		path:     p,
		persist:  persist && p != "",
		notifyCh: make(chan struct{}, 1),
	}
}

func (r *HistoryRing) EnabledPersist() bool {
	return r.persist
}

func (r *HistoryRing) Path() string {
	return r.path
}

func (r *HistoryRing) FileSize() int64 {
	return r.fileSize.Load()
}

func (r *HistoryRing) NotifyCh() <-chan struct{} {
	return r.notifyCh
}

func (r *HistoryRing) markDirty() {
	if !r.persist {
		return
	}
	r.dirty.Store(true)
	select {
	case r.notifyCh <- struct{}{}:
	default:
	}
}

// Load restores persisted messages from history.jsonl if present.
func (r *HistoryRing) Load(tracker *SubjectTracker) error {
	if !r.persist {
		return nil
	}
	f, err := os.Open(r.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer f.Close()

	if info, err := f.Stat(); err == nil {
		r.fileSize.Store(info.Size())
	}

	br := bufio.NewReaderSize(f, 64*1024)
	var loaded []HistoryMessage
	for {
		line, err := br.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var msg HistoryMessage
			if uErr := json.Unmarshal(trimmed, &msg); uErr == nil && msg.Subject != "" {
				loaded = append(loaded, msg)
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
	}

	if len(loaded) > r.cap {
		loaded = loaded[len(loaded)-r.cap:]
	}

	r.mu.Lock()
	for _, msg := range loaded {
		if msg.Seq > r.seq {
			r.seq = msg.Seq
		} else {
			r.seq++
			msg.Seq = r.seq
		}
		r.buf[r.head] = msg
		r.head = (r.head + 1) % r.cap
		if r.count < r.cap {
			r.count++
		}
	}
	r.mu.Unlock()

	if tracker != nil {
		for _, msg := range loaded {
			ts, err := time.Parse(time.RFC3339Nano, msg.Ts)
			if err != nil {
				ts = time.Now().UTC()
			}
			tracker.Record(msg.Subject, msg.Size, ts)
		}
	}
	return nil
}

// Append adds a published message to the bounded ring buffer.
func (r *HistoryRing) Append(subject, replyTo string, rawHeaders, payload []byte, clientID uint64, clientName string) HistoryMessage {
	status, hdrs, _ := ParseHeaderBlock(rawHeaders)
	isBin := !utf8.Valid(payload)
	now := time.Now().UTC()

	r.mu.Lock()
	r.seq++
	msg := HistoryMessage{
		Seq:        r.seq,
		Ts:         now.Format(time.RFC3339Nano),
		Subject:    subject,
		ReplyTo:    replyTo,
		Headers:    hdrs,
		Status:     status,
		Payload:    string(payload),
		PayloadB64: base64.StdEncoding.EncodeToString(payload),
		Size:       len(payload),
		IsBinary:   isBin,
		ClientID:   clientID,
		ClientName: clientName,
	}
	r.buf[r.head] = msg
	r.head = (r.head + 1) % r.cap
	if r.count < r.cap {
		r.count++
	}
	r.mu.Unlock()

	r.markDirty()
	return msg
}

// Query filters messages in chronological order by sinceSeq, NATS subject wildcard pattern, and free-text query q.
func (r *HistoryRing) Query(sinceSeq uint64, subjectFilter, q string, limit int) ([]HistoryMessage, uint64, int) {
	if limit <= 0 {
		limit = 200
	}
	if limit > 5000 {
		limit = 5000
	}
	subjectFilter = strings.TrimSpace(subjectFilter)
	qLower := strings.ToLower(strings.TrimSpace(q))
	useWildcard := subjectFilter != "" && subjectFilter != ">" && ValidateSubscribeSubject(subjectFilter) == nil

	r.mu.RLock()
	defer r.mu.RUnlock()

	lastSeq := r.seq
	if r.count == 0 {
		return []HistoryMessage{}, lastSeq, 0
	}

	start := (r.head - r.count + r.cap) % r.cap
	matched := make([]HistoryMessage, 0, min(r.count, limit))
	for i := 0; i < r.count; i++ {
		m := r.buf[(start+i)%r.cap]
		if m.Seq <= sinceSeq {
			continue
		}
		if subjectFilter != "" && subjectFilter != ">" {
			if useWildcard {
				if !MatchSubject(subjectFilter, m.Subject) {
					continue
				}
			} else if !strings.Contains(strings.ToLower(m.Subject), strings.ToLower(subjectFilter)) {
				continue
			}
		}
		if qLower != "" && !matchesQuery(&m, qLower) {
			continue
		}
		matched = append(matched, m)
	}
	if len(matched) > limit {
		matched = matched[len(matched)-limit:]
	}
	return matched, lastSeq, r.count
}

func matchesQuery(m *HistoryMessage, qLower string) bool {
	if strings.Contains(strings.ToLower(m.Subject), qLower) ||
		strings.Contains(strings.ToLower(m.Payload), qLower) ||
		strings.Contains(strings.ToLower(m.ReplyTo), qLower) ||
		strings.Contains(strings.ToLower(m.ClientName), qLower) {
		return true
	}
	for k, v := range m.Headers {
		if strings.Contains(strings.ToLower(k), qLower) || strings.Contains(strings.ToLower(v), qLower) {
			return true
		}
	}
	return false
}

// Clear empties the ring buffer and persists the empty state when persistence is enabled.
func (r *HistoryRing) Clear() error {
	_, err := r.ClearAndCount()
	return err
}

// ClearAndCount empties the ring buffer, persists the empty state when enabled,
// and returns the number of cleared messages.
func (r *HistoryRing) ClearAndCount() (int, error) {
	r.mu.Lock()
	cleared := r.count
	for i := range r.buf {
		r.buf[i] = HistoryMessage{}
	}
	r.head = 0
	r.count = 0
	r.mu.Unlock()

	r.markDirty()
	return cleared, r.Flush(true)
}

// Len returns the number of messages currently buffered.
func (r *HistoryRing) Len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.count
}

func (r *HistoryRing) snapshot() []HistoryMessage {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.count == 0 {
		return nil
	}
	out := make([]HistoryMessage, r.count)
	start := (r.head - r.count + r.cap) % r.cap
	for i := 0; i < r.count; i++ {
		out[i] = r.buf[(start+i)%r.cap]
	}
	return out
}

// Flush atomically writes the ring buffer as JSONL to <DataDir>/history.jsonl.
func (r *HistoryRing) Flush(force bool) error {
	if !r.persist {
		return nil
	}
	r.persistMu.Lock()
	defer r.persistMu.Unlock()

	if !r.dirty.Swap(false) && !force {
		return nil
	}

	dir := filepath.Dir(r.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		r.dirty.Store(true)
		return err
	}

	items := r.snapshot()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	for i := range items {
		if err := enc.Encode(&items[i]); err != nil {
			r.dirty.Store(true)
			return err
		}
	}
	data := buf.Bytes()

	tmpFile, err := os.CreateTemp(dir, "history-*.jsonl.tmp")
	if err != nil {
		r.dirty.Store(true)
		return err
	}
	tmpPath := tmpFile.Name()
	if len(data) > 0 {
		if _, err := tmpFile.Write(data); err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			r.dirty.Store(true)
			return err
		}
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		r.dirty.Store(true)
		return err
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		r.dirty.Store(true)
		return err
	}
	if err := os.Rename(tmpPath, r.path); err != nil {
		_ = os.Remove(tmpPath)
		r.dirty.Store(true)
		return err
	}
	r.fileSize.Store(int64(len(data)))
	return nil
}

// SubjectSummary aggregates activity per concrete subject for the Live Stream left rail.
type SubjectSummary struct {
	Subject     string `json:"subject"`
	MsgCount    int64  `json:"msg_count"`
	LastTs      string `json:"last_ts"`
	LastSize    int    `json:"last_size"`
	Subscribers int    `json:"subscribers"`
}

type subjectStat struct {
	msgCount int64
	lastTs   time.Time
	lastSize int
}

type SubjectTracker struct {
	mu       sync.RWMutex
	subjects map[string]*subjectStat
}

func NewSubjectTracker() *SubjectTracker {
	return &SubjectTracker{
		subjects: make(map[string]*subjectStat),
	}
}

func (t *SubjectTracker) Record(subject string, size int, ts time.Time) {
	t.mu.Lock()
	st := t.subjects[subject]
	if st == nil {
		st = &subjectStat{}
		t.subjects[subject] = st
	}
	st.msgCount++
	st.lastTs = ts
	st.lastSize = size
	t.mu.Unlock()
}

func (t *SubjectTracker) Clear() {
	t.mu.Lock()
	t.subjects = make(map[string]*subjectStat)
	t.mu.Unlock()
}

func (t *SubjectTracker) Count() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.subjects)
}

func (t *SubjectTracker) Snapshot(router *SubjectRouter) []SubjectSummary {
	t.mu.RLock()
	out := make([]SubjectSummary, 0, len(t.subjects))
	for subj, st := range t.subjects {
		out = append(out, SubjectSummary{
			Subject:     subj,
			MsgCount:    st.msgCount,
			LastTs:      st.lastTs.UTC().Format(time.RFC3339Nano),
			LastSize:    st.lastSize,
			Subscribers: router.SubscriberCount(subj),
		})
	}
	t.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Subject < out[j].Subject })
	return out
}
