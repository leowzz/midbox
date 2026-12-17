package rabbitmq

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
)

const (
	walCompactMaxOps   = 2000
	walCompactMaxBytes = 4 * 1024 * 1024
)

// PersistedExchange is serialized to topology.json.
type PersistedExchange struct {
	Name       string     `json:"name"`
	Type       string     `json:"type"`
	Durable    bool       `json:"durable"`
	AutoDelete bool       `json:"auto_delete"`
	Internal   bool       `json:"internal"`
	Arguments  FieldTable `json:"arguments,omitempty"`
}

// PersistedQueue is serialized to topology.json.
type PersistedQueue struct {
	Name       string     `json:"name"`
	Durable    bool       `json:"durable"`
	AutoDelete bool       `json:"auto_delete"`
	Arguments  FieldTable `json:"arguments,omitempty"`
}

// PersistedBinding is serialized to topology.json.
type PersistedBinding struct {
	Exchange   string     `json:"exchange"`
	Queue      string     `json:"queue"`
	RoutingKey string     `json:"routing_key"`
	Arguments  FieldTable `json:"arguments,omitempty"`
}

// TopologySnapshot is atomically written to topology.json.
type TopologySnapshot struct {
	Exchanges []PersistedExchange `json:"exchanges"`
	Queues    []PersistedQueue    `json:"queues"`
	Bindings  []PersistedBinding  `json:"bindings"`
}

// PersistedMessage is stored in messages.wal and messages.snap.
type PersistedMessage struct {
	ID          uint64          `json:"id"`
	Exchange    string          `json:"exchange"`
	RoutingKey  string          `json:"routing_key"`
	Body        []byte          `json:"body"`
	Properties  BasicProperties `json:"properties"`
	Redelivered bool            `json:"redelivered,omitempty"`
	EnqueuedAt  int64           `json:"enqueued_at"`
	ExpiresAt   int64           `json:"expires_at,omitempty"`
	DeathCount  int             `json:"death_count,omitempty"`
}

type walEntry struct {
	Op    string            `json:"op"` // enq | ack | purge | delq
	Queue string            `json:"q"`
	ID    uint64            `json:"id,omitempty"`
	Msg   *PersistedMessage `json:"msg,omitempty"`
}

type messageSnapshot struct {
	NextMsgID uint64                        `json:"next_msg_id"`
	Queues    map[string][]PersistedMessage `json:"queues"`
}

// Store manages durable topology (topology.json) and durable queue messages
// via JSONL WAL (messages.wal) + atomic snapshot/compaction (messages.snap).
type Store struct {
	mu           sync.Mutex
	dir          string
	topologyPath string
	snapPath     string
	walPath      string
	fsync        string

	walFile  *os.File
	walOps   int
	walBytes int64
	walDirty atomic.Bool

	topoSize atomic.Int64
	snapSize atomic.Int64
	walSize  atomic.Int64
}

func newStore(dataDir, fsync string) (*Store, error) {
	if dataDir == "" {
		return &Store{fsync: fsync}, nil
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{
		dir:          dataDir,
		topologyPath: filepath.Join(dataDir, "topology.json"),
		snapPath:     filepath.Join(dataDir, "messages.snap"),
		walPath:      filepath.Join(dataDir, "messages.wal"),
		fsync:        fsync,
	}
	return s, nil
}

func (s *Store) Enabled() bool {
	return s != nil && s.dir != ""
}

func (s *Store) StorageBytes() int64 {
	if s == nil {
		return 0
	}
	return s.topoSize.Load() + s.snapSize.Load() + s.walSize.Load()
}

// LoadTopology reads topology.json if present.
func (s *Store) LoadTopology() (TopologySnapshot, error) {
	if !s.Enabled() {
		return TopologySnapshot{}, nil
	}
	raw, err := os.ReadFile(s.topologyPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return TopologySnapshot{}, nil
		}
		return TopologySnapshot{}, err
	}
	s.topoSize.Store(int64(len(raw)))
	if len(raw) == 0 {
		return TopologySnapshot{}, nil
	}
	var snap TopologySnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return TopologySnapshot{}, err
	}
	return snap, nil
}

// SaveTopology atomically writes topology.json.
func (s *Store) SaveTopology(snap TopologySnapshot) error {
	if !s.Enabled() {
		return nil
	}
	sort.Slice(snap.Exchanges, func(i, j int) bool { return snap.Exchanges[i].Name < snap.Exchanges[j].Name })
	sort.Slice(snap.Queues, func(i, j int) bool { return snap.Queues[i].Name < snap.Queues[j].Name })
	sort.Slice(snap.Bindings, func(i, j int) bool {
		if snap.Bindings[i].Exchange != snap.Bindings[j].Exchange {
			return snap.Bindings[i].Exchange < snap.Bindings[j].Exchange
		}
		if snap.Bindings[i].Queue != snap.Bindings[j].Queue {
			return snap.Bindings[i].Queue < snap.Bindings[j].Queue
		}
		return snap.Bindings[i].RoutingKey < snap.Bindings[j].RoutingKey
	})

	data, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := atomicWriteFile(s.dir, s.topologyPath, "topology-*.tmp", data); err != nil {
		return err
	}
	s.topoSize.Store(int64(len(data)))
	return nil
}

// LoadMessages replays messages.snap and messages.wal, returning recovered durable
// queue messages and the highest observed message ID, and opens messages.wal for appending.
func (s *Store) LoadMessages() (map[string][]PersistedMessage, uint64, error) {
	queues := make(map[string][]PersistedMessage)
	var maxID uint64
	if !s.Enabled() {
		return queues, maxID, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// 1. Load messages.snap if present.
	if raw, err := os.ReadFile(s.snapPath); err == nil {
		s.snapSize.Store(int64(len(raw)))
		if len(raw) > 0 {
			var snap messageSnapshot
			if err := json.Unmarshal(raw, &snap); err != nil {
				return nil, 0, err
			}
			maxID = snap.NextMsgID
			for qName, list := range snap.Queues {
				cp := make([]PersistedMessage, len(list))
				copy(cp, list)
				for _, m := range cp {
					if m.ID > maxID {
						maxID = m.ID
					}
				}
				queues[qName] = cp
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, 0, err
	}

	// 2. Replay messages.wal if present.
	// Use bufio.Reader.ReadBytes('\n') instead of bufio.Scanner so durable messages
	// up to the 64 MiB body limit (~86 MiB base64 JSONL) replay without ErrTooLong.
	if f, err := os.Open(s.walPath); err == nil {
		if st, err := f.Stat(); err == nil {
			s.walBytes = st.Size()
			s.walSize.Store(st.Size())
		}
		br := bufio.NewReaderSize(f, 64*1024)
		for {
			line, readErr := br.ReadBytes('\n')
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				var entry walEntry
				if err := json.Unmarshal(trimmed, &entry); err != nil {
					// Ignore truncated tail line only when hitting EOF from unclean shutdown.
					if !errors.Is(readErr, io.EOF) {
						_ = f.Close()
						return nil, 0, err
					}
					break
				}
				s.walOps++
				switch entry.Op {
				case "enq":
					if entry.Msg != nil {
						if entry.Msg.ID > maxID {
							maxID = entry.Msg.ID
						}
						queues[entry.Queue] = append(queues[entry.Queue], *entry.Msg)
					}
				case "ack":
					list := queues[entry.Queue]
					for i := range list {
						if list[i].ID == entry.ID {
							queues[entry.Queue] = append(list[:i], list[i+1:]...)
							break
						}
					}
				case "purge":
					queues[entry.Queue] = nil
				case "delq":
					delete(queues, entry.Queue)
				}
			}
			if readErr != nil {
				if errors.Is(readErr, io.EOF) {
					break
				}
				_ = f.Close()
				return nil, 0, readErr
			}
		}
		_ = f.Close()
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, 0, err
	}

	// 3. Open WAL for appending.
	wf, err := os.OpenFile(s.walPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, 0, err
	}
	s.walFile = wf
	return queues, maxID, nil
}

func (s *Store) appendWAL(entry walEntry) (needCompact bool, err error) {
	if !s.Enabled() {
		return false, nil
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return false, err
	}
	raw = append(raw, '\n')

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.walFile == nil {
		wf, err := os.OpenFile(s.walPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return false, err
		}
		s.walFile = wf
	}
	n, err := s.walFile.Write(raw)
	if err != nil {
		return false, err
	}
	s.walOps++
	s.walBytes += int64(n)
	s.walSize.Store(s.walBytes)

	if s.fsync == "always" {
		if err := s.walFile.Sync(); err != nil {
			return false, err
		}
		s.walDirty.Store(false)
	} else {
		s.walDirty.Store(true)
	}

	return s.walOps >= walCompactMaxOps || s.walBytes >= walCompactMaxBytes, nil
}

func (s *Store) AppendEnqueue(queue string, msg PersistedMessage) (bool, error) {
	return s.appendWAL(walEntry{Op: "enq", Queue: queue, Msg: &msg})
}

func (s *Store) AppendAck(queue string, id uint64) (bool, error) {
	return s.appendWAL(walEntry{Op: "ack", Queue: queue, ID: id})
}

func (s *Store) AppendPurge(queue string) (bool, error) {
	return s.appendWAL(walEntry{Op: "purge", Queue: queue})
}

func (s *Store) AppendDeleteQueue(queue string) (bool, error) {
	return s.appendWAL(walEntry{Op: "delq", Queue: queue})
}

// SyncWAL flushes dirty WAL bytes to disk (used by everysec ticker).
func (s *Store) SyncWAL() error {
	if !s.Enabled() || !s.walDirty.Swap(false) {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.walFile != nil {
		return s.walFile.Sync()
	}
	return nil
}

// Compact atomically writes messages.snap and resets messages.wal.
func (s *Store) Compact(nextMsgID uint64, queues map[string][]PersistedMessage) error {
	if !s.Enabled() {
		return nil
	}
	snap := messageSnapshot{
		NextMsgID: nextMsgID,
		Queues:    queues,
	}
	data, err := json.Marshal(snap)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := atomicWriteFile(s.dir, s.snapPath, "messages-*.tmp", data); err != nil {
		return err
	}
	s.snapSize.Store(int64(len(data)))

	if s.walFile != nil {
		_ = s.walFile.Close()
		s.walFile = nil
	}
	wf, err := os.OpenFile(s.walPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if err := wf.Sync(); err != nil {
		_ = wf.Close()
		return err
	}
	s.walFile = wf
	s.walOps = 0
	s.walBytes = 0
	s.walSize.Store(0)
	s.walDirty.Store(false)
	return nil
}

// Close flushes and closes the WAL file handle.
func (s *Store) Close() error {
	if !s.Enabled() {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.walFile != nil {
		_ = s.walFile.Sync()
		err := s.walFile.Close()
		s.walFile = nil
		return err
	}
	return nil
}

func atomicWriteFile(dir, targetPath, pattern string, data []byte) error {
	tmpFile, err := os.CreateTemp(dir, pattern)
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
	if err := os.Rename(tmpPath, targetPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}
