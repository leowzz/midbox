package es

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// walRecord is a single append-only mutation record stored in wal.jsonl.
type walRecord struct {
	Op       string              `json:"op"` // create_index | delete_index | put_mapping | put_settings | index_doc | delete_doc | set_aliases
	Index    string              `json:"index,omitempty"`
	UUID     string              `json:"uuid,omitempty"`
	DocID    string              `json:"doc_id,omitempty"`
	Version  int64               `json:"version,omitempty"`
	SeqNo    int64               `json:"seq_no,omitempty"`
	Source   json.RawMessage     `json:"source,omitempty"`
	Settings map[string]any      `json:"settings,omitempty"`
	Mapping  *IndexMapping       `json:"mapping,omitempty"`
	Aliases  map[string][]string `json:"aliases,omitempty"`
	Created  int64               `json:"created,omitempty"`
}

// clusterSnapshot is the atomic point-in-time snapshot written to snapshot.json.
type clusterSnapshot struct {
	Version int                 `json:"version"`
	SavedAt int64               `json:"saved_at"`
	Aliases map[string][]string `json:"aliases,omitempty"`
	Indices []indexSnapshot     `json:"indices"`
}

type indexSnapshot struct {
	Name      string         `json:"name"`
	UUID      string         `json:"uuid"`
	CreatedAt int64          `json:"created_at"`
	SeqNo     int64          `json:"seq_no"`
	Settings  map[string]any `json:"settings,omitempty"`
	Mapping   *IndexMapping  `json:"mapping,omitempty"`
	Docs      []docSnapshot  `json:"docs"`
}

type docSnapshot struct {
	ID      string          `json:"id"`
	Version int64           `json:"version"`
	SeqNo   int64           `json:"seq_no"`
	Source  json.RawMessage `json:"source"`
}

// walStorage manages snapshot.json + wal.jsonl under DataDir with configurable fsync.
type walStorage struct {
	mu           sync.Mutex
	dir          string
	walPath      string
	snapshotPath string
	fsync        string // everysec | always | no

	file     *os.File
	buf      *bufio.Writer
	dirty    bool
	closed   bool
	walSize  int64
	snapSize int64
	walOps   int64

	stopCh chan struct{}
	doneCh chan struct{}
}

func openWAL(dir string, fsync string) (*walStorage, error) {
	if fsync != "always" && fsync != "no" {
		fsync = "everysec"
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create es data dir: %w", err)
	}
	walPath := filepath.Join(dir, "wal.jsonl")
	snapPath := filepath.Join(dir, "snapshot.json")

	var snapSize int64
	if info, err := os.Stat(snapPath); err == nil {
		snapSize = info.Size()
	}

	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open wal %s: %w", walPath, err)
	}
	var walSize int64
	if info, err := f.Stat(); err == nil {
		walSize = info.Size()
	}

	w := &walStorage{
		dir:          dir,
		walPath:      walPath,
		snapshotPath: snapPath,
		fsync:        fsync,
		file:         f,
		buf:          bufio.NewWriterSize(f, 64*1024),
		walSize:      walSize,
		snapSize:     snapSize,
		stopCh:       make(chan struct{}),
		doneCh:       make(chan struct{}),
	}
	go w.syncLoop()
	return w, nil
}

func (w *walStorage) syncLoop() {
	defer close(w.doneCh)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			w.mu.Lock()
			if !w.closed && w.dirty && w.file != nil && w.buf != nil {
				_ = w.buf.Flush()
				if w.fsync == "everysec" {
					_ = w.file.Sync()
				}
				w.dirty = false
			}
			w.mu.Unlock()
		case <-w.stopCh:
			return
		}
	}
}

func (w *walStorage) LoadSnapshot() (*clusterSnapshot, error) {
	raw, err := os.ReadFile(w.snapshotPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read snapshot: %w", err)
	}
	if len(raw) == 0 {
		return nil, nil
	}
	var snap clusterSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, fmt.Errorf("decode snapshot: %w", err)
	}
	return &snap, nil
}

func (w *walStorage) ReplayWAL(fn func(rec walRecord)) error {
	f, err := os.Open(w.walPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer f.Close()

	reader := bufio.NewReaderSize(f, 64*1024)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			var rec walRecord
			if jerr := json.Unmarshal(line, &rec); jerr == nil && rec.Op != "" {
				fn(rec)
			} else if errors.Is(err, io.EOF) {
				// Gracefully ignore truncated tail record on abrupt crash.
				return nil
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("replay wal: %w", err)
		}
	}
}

func (w *walStorage) Append(rec walRecord) error {
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.file == nil || w.buf == nil {
		return nil
	}
	n, err := w.buf.Write(raw)
	if err != nil {
		return err
	}
	w.walSize += int64(n)
	w.walOps++
	w.dirty = true

	if w.fsync == "always" {
		if err := w.buf.Flush(); err != nil {
			return err
		}
		if err := w.file.Sync(); err != nil {
			return err
		}
		w.dirty = false
	}
	return nil
}

// Compact atomically writes a fresh snapshot.json and truncates wal.jsonl.
func (w *walStorage) Compact(snap *clusterSnapshot) error {
	raw, err := json.Marshal(snap)
	if err != nil {
		return fmt.Errorf("marshal snapshot: %w", err)
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.file == nil || w.buf == nil {
		return nil
	}

	tmpPath := w.snapshotPath + ".tmp"
	tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("create snapshot temp: %w", err)
	}
	if _, err := tmpFile.Write(raw); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if w.fsync != "no" {
		if err := tmpFile.Sync(); err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			return err
		}
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, w.snapshotPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("replace snapshot: %w", err)
	}

	// Truncate and reopen WAL cleanly.
	if w.buf != nil {
		_ = w.buf.Flush()
	}
	if w.file != nil {
		_ = w.file.Close()
	}
	w.file = nil
	w.buf = nil

	f, err := os.OpenFile(w.walPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("reopen wal after compact: %w", err)
	}
	if w.fsync != "no" {
		_ = f.Sync()
	}
	w.file = f
	w.buf = bufio.NewWriterSize(f, 64*1024)
	w.dirty = false
	w.snapSize = int64(len(raw))
	w.walSize = 0
	w.walOps = 0
	return nil
}

func (w *walStorage) NeedsCompact() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.walSize >= 4*1024*1024 || w.walOps >= 5000
}

func (w *walStorage) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.snapSize + w.walSize
}

func (w *walStorage) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	close(w.stopCh)
	w.mu.Unlock()

	<-w.doneCh

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.buf != nil {
		_ = w.buf.Flush()
	}
	if w.file != nil {
		if w.fsync != "no" {
			_ = w.file.Sync()
		}
		err := w.file.Close()
		w.file = nil
		w.buf = nil
		return err
	}
	return nil
}
