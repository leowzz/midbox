package mqtt

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// RetainedMessage represents a retained MQTT publication stored by topic.
type RetainedMessage struct {
	Topic          string         `json:"topic"`
	Payload        []byte         `json:"payload"`
	QoS            byte           `json:"qos"`
	ClientID       string         `json:"client_id"`
	UpdatedAt      time.Time      `json:"updated_at"`
	ContentType    string         `json:"content_type,omitempty"`
	ResponseTopic  string         `json:"response_topic,omitempty"`
	Correlation    []byte         `json:"correlation_data,omitempty"`
	UserProperties []UserProperty `json:"user_properties,omitempty"`
	ExpiresAt      *time.Time     `json:"expires_at,omitempty"`
}

func (m *RetainedMessage) isExpired(now time.Time) bool {
	return m.ExpiresAt != nil && now.After(*m.ExpiresAt)
}

// RetainedView is the JSON-friendly view returned to the Console UI.
type RetainedView struct {
	Topic       string `json:"topic"`
	Payload     string `json:"payload"`
	PayloadB64  string `json:"payload_b64"`
	Size        int    `json:"size"`
	IsBinary    bool   `json:"is_binary"`
	QoS         byte   `json:"qos"`
	ClientID    string `json:"client_id"`
	UpdatedAt   string `json:"updated_at"`
	ContentType string `json:"content_type,omitempty"`
}

func (m *RetainedMessage) ToView() RetainedView {
	isBin := !utf8.Valid(m.Payload)
	return RetainedView{
		Topic:       m.Topic,
		Payload:     string(m.Payload),
		PayloadB64:  base64.StdEncoding.EncodeToString(m.Payload),
		Size:        len(m.Payload),
		IsBinary:    isBin,
		QoS:         m.QoS,
		ClientID:    m.ClientID,
		UpdatedAt:   m.UpdatedAt.UTC().Format(time.RFC3339Nano),
		ContentType: m.ContentType,
	}
}

// RetainedStore manages retained messages with optional atomic JSON persistence.
type RetainedStore struct {
	mu        sync.RWMutex
	persistMu sync.Mutex
	path      string
	persist   bool
	messages  map[string]*RetainedMessage
	fileSize  atomic.Int64
}

func NewRetainedStore(dataDir string, persist bool) *RetainedStore {
	var p string
	if dataDir != "" && persist {
		p = filepath.Join(dataDir, "retained.json")
	}
	return &RetainedStore{
		path:     p,
		persist:  persist && p != "",
		messages: make(map[string]*RetainedMessage),
	}
}

func (s *RetainedStore) Load() error {
	if !s.persist {
		return nil
	}
	raw, err := os.ReadFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	s.fileSize.Store(int64(len(raw)))
	if len(raw) == 0 {
		return nil
	}
	var list []*RetainedMessage
	if err := json.Unmarshal(raw, &list); err != nil {
		return err
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, msg := range list {
		if msg == nil || msg.Topic == "" || msg.isExpired(now) {
			continue
		}
		s.messages[msg.Topic] = msg
	}
	return nil
}

func (s *RetainedStore) Set(msg *RetainedMessage) error {
	cp := *msg
	cp.Payload = append([]byte(nil), msg.Payload...)
	if len(msg.Correlation) > 0 {
		cp.Correlation = append([]byte(nil), msg.Correlation...)
	}
	if len(msg.UserProperties) > 0 {
		cp.UserProperties = append([]UserProperty(nil), msg.UserProperties...)
	}

	s.mu.Lock()
	s.messages[cp.Topic] = &cp
	s.mu.Unlock()
	return s.persistSnapshot()
}

func (s *RetainedStore) Delete(topic string) (bool, error) {
	s.mu.Lock()
	_, existed := s.messages[topic]
	if !existed {
		s.mu.Unlock()
		return false, nil
	}
	delete(s.messages, topic)
	s.mu.Unlock()
	return true, s.persistSnapshot()
}

func (s *RetainedStore) Has(topic string) bool {
	s.mu.RLock()
	msg, ok := s.messages[topic]
	s.mu.RUnlock()
	if !ok {
		return false
	}
	return !msg.isExpired(time.Now())
}

func (s *RetainedStore) Count() int {
	now := time.Now()
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	for _, msg := range s.messages {
		if !msg.isExpired(now) {
			n++
		}
	}
	return n
}

func (s *RetainedStore) FileSize() int64 {
	return s.fileSize.Load()
}

// Match returns all non-expired retained messages matching an MQTT topic filter.
func (s *RetainedStore) Match(filter string) []*RetainedMessage {
	now := time.Now()
	s.mu.RLock()
	var out []*RetainedMessage
	for topic, msg := range s.messages {
		if msg.isExpired(now) {
			continue
		}
		if MatchTopicFilter(filter, topic) {
			out = append(out, msg)
		}
	}
	s.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Topic < out[j].Topic })
	return out
}

// List returns retained messages filtered by optional MQTT wildcard filter or substring.
func (s *RetainedStore) List(filter string) []*RetainedMessage {
	filter = strings.TrimSpace(filter)
	now := time.Now()
	s.mu.RLock()
	var out []*RetainedMessage
	for topic, msg := range s.messages {
		if msg.isExpired(now) {
			continue
		}
		if filter != "" && filter != "#" {
			if strings.ContainsAny(filter, "+#") {
				if !MatchTopicFilter(filter, topic) {
					continue
				}
			} else if !strings.Contains(strings.ToLower(topic), strings.ToLower(filter)) {
				continue
			}
		}
		out = append(out, msg)
	}
	s.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Topic < out[j].Topic })
	return out
}

func (s *RetainedStore) persistSnapshot() error {
	if !s.persist {
		return nil
	}
	s.persistMu.Lock()
	defer s.persistMu.Unlock()

	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	now := time.Now()
	s.mu.RLock()
	list := make([]*RetainedMessage, 0, len(s.messages))
	for _, msg := range s.messages {
		if !msg.isExpired(now) {
			list = append(list, msg)
		}
	}
	s.mu.RUnlock()

	sort.Slice(list, func(i, j int) bool { return list[i].Topic < list[j].Topic })
	data, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}
	tmpFile, err := os.CreateTemp(dir, "retained-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmpFile.Name()
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	s.fileSize.Store(int64(len(data)))
	return nil
}

// StreamMessage represents a message captured in the live stream ring buffer.
type StreamMessage struct {
	Seq         uint64 `json:"seq"`
	Ts          string `json:"ts"`
	Topic       string `json:"topic"`
	QoS         byte   `json:"qos"`
	Retain      bool   `json:"retain"`
	ClientID    string `json:"client_id"`
	Payload     string `json:"payload"`
	PayloadB64  string `json:"payload_b64"`
	Size        int    `json:"size"`
	IsBinary    bool   `json:"is_binary"`
	ContentType string `json:"content_type,omitempty"`
}

// MessageRing is a fixed-capacity ring buffer of recent published messages for live console streaming.
type MessageRing struct {
	mu    sync.RWMutex
	buf   []StreamMessage
	cap   int
	head  int // index of next write
	count int
	seq   uint64
}

func NewMessageRing(capacity int) *MessageRing {
	if capacity <= 0 {
		capacity = 1000
	}
	return &MessageRing{
		buf: make([]StreamMessage, capacity),
		cap: capacity,
	}
}

func (r *MessageRing) Append(topic string, payload []byte, qos byte, retain bool, clientID, contentType string) StreamMessage {
	r.mu.Lock()
	r.seq++
	msg := StreamMessage{
		Seq:         r.seq,
		Ts:          time.Now().UTC().Format(time.RFC3339Nano),
		Topic:       topic,
		QoS:         qos,
		Retain:      retain,
		ClientID:    clientID,
		Payload:     string(payload),
		PayloadB64:  base64.StdEncoding.EncodeToString(payload),
		Size:        len(payload),
		IsBinary:    !utf8.Valid(payload),
		ContentType: contentType,
	}
	r.buf[r.head] = msg
	r.head = (r.head + 1) % r.cap
	if r.count < r.cap {
		r.count++
	}
	r.mu.Unlock()
	return msg
}

func (r *MessageRing) Query(sinceSeq uint64, topicFilter string, limit int) ([]StreamMessage, uint64, int) {
	if limit <= 0 {
		limit = 200
	}
	topicFilter = strings.TrimSpace(topicFilter)

	r.mu.RLock()
	defer r.mu.RUnlock()

	lastSeq := r.seq
	if r.count == 0 {
		return []StreamMessage{}, lastSeq, 0
	}

	start := (r.head - r.count + r.cap) % r.cap
	matched := make([]StreamMessage, 0, min(r.count, limit))
	for i := 0; i < r.count; i++ {
		m := r.buf[(start+i)%r.cap]
		if m.Seq <= sinceSeq {
			continue
		}
		if topicFilter != "" && topicFilter != "#" {
			if !MatchTopicFilter(topicFilter, m.Topic) {
				continue
			}
		}
		matched = append(matched, m)
	}
	if len(matched) > limit {
		matched = matched[len(matched)-limit:]
	}
	return matched, lastSeq, r.count
}

func (r *MessageRing) Len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.count
}

// TopicSummary aggregates activity metrics per topic for the console topic tree.
type TopicSummary struct {
	Topic       string `json:"topic"`
	MsgCount    int64  `json:"msg_count"`
	LastTs      string `json:"last_ts"`
	LastQoS     byte   `json:"last_qos"`
	LastSize    int    `json:"last_size"`
	Retained    bool   `json:"retained"`
	Subscribers int    `json:"subscribers"`
}

type topicStat struct {
	msgCount int64
	lastTs   time.Time
	lastQoS  byte
	lastSize int
}

type TopicTracker struct {
	mu     sync.RWMutex
	topics map[string]*topicStat
}

func NewTopicTracker() *TopicTracker {
	return &TopicTracker{topics: make(map[string]*topicStat)}
}

func (t *TopicTracker) Record(topic string, qos byte, size int, ts time.Time) {
	t.mu.Lock()
	st := t.topics[topic]
	if st == nil {
		st = &topicStat{}
		t.topics[topic] = st
	}
	st.msgCount++
	st.lastTs = ts
	st.lastQoS = qos
	st.lastSize = size
	t.mu.Unlock()
}

func (t *TopicTracker) Count() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.topics)
}

func (t *TopicTracker) Snapshot(retained *RetainedStore, router *TopicRouter) []TopicSummary {
	seen := make(map[string]TopicSummary)

	t.mu.RLock()
	for topic, st := range t.topics {
		seen[topic] = TopicSummary{
			Topic:       topic,
			MsgCount:    st.msgCount,
			LastTs:      st.lastTs.UTC().Format(time.RFC3339Nano),
			LastQoS:     st.lastQoS,
			LastSize:    st.lastSize,
			Retained:    retained.Has(topic),
			Subscribers: router.SubscriberCount(topic),
		}
	}
	t.mu.RUnlock()

	for _, rm := range retained.List("") {
		if existing, ok := seen[rm.Topic]; ok {
			existing.Retained = true
			seen[rm.Topic] = existing
		} else {
			seen[rm.Topic] = TopicSummary{
				Topic:       rm.Topic,
				MsgCount:    0,
				LastTs:      rm.UpdatedAt.UTC().Format(time.RFC3339Nano),
				LastQoS:     rm.QoS,
				LastSize:    len(rm.Payload),
				Retained:    true,
				Subscribers: router.SubscriberCount(rm.Topic),
			}
		}
	}

	out := make([]TopicSummary, 0, len(seen))
	for _, s := range seen {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Topic < out[j].Topic })
	return out
}
