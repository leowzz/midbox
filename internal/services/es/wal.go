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

	"github.com/leo/midbox/internal/fsutil"
)

const (
	esCompactWALBytes = 16 * 1024 * 1024 // 16 MiB
	esCompactWALOps   = 20000
)

// walRecord is a single append-only mutation record stored in wal.jsonl.
type walRecord struct {
	WALSeq   int64               `json:"wal_seq,omitempty"`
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
	WALSeq  int64               `json:"wal_seq,omitempty"`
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
	lastSeq  int64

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
	_ = os.Remove(snapPath + ".tmp")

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
				if err := w.buf.Flush(); err == nil {
					if w.fsync != "everysec" || w.file.Sync() == nil {
						w.dirty = false
					}
				}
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

func (w *walStorage) LastSeq() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lastSeq
}

func (w *walStorage) AdvanceSeq(seq int64) {
	if seq <= 0 {
		return
	}
	w.mu.Lock()
	if seq > w.lastSeq {
		w.lastSeq = seq
	}
	w.mu.Unlock()
}

func (w *walStorage) ReplayWAL(fn func(rec walRecord)) error {
	f, err := os.Open(w.walPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	fi, statErr := f.Stat()
	var origSize int64
	if statErr == nil {
		origSize = fi.Size()
	}

	reader := bufio.NewReaderSize(f, 64*1024)
	var validOffset int64
	tornTail := false
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			var rec walRecord
			if jerr := json.Unmarshal(line, &rec); jerr == nil && rec.Op != "" {
				fn(rec)
				validOffset += int64(len(line))
			} else if errors.Is(err, io.EOF) {
				// Truncated tail record on abrupt crash — truncate so future appends stay valid JSONL.
				tornTail = true
				break
			} else {
				validOffset += int64(len(line))
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			_ = f.Close()
			return fmt.Errorf("replay wal: %w", err)
		}
	}
	_ = f.Close()

	if tornTail && validOffset < origSize {
		w.mu.Lock()
		if !w.closed && w.file != nil {
			_ = w.buf.Flush()
			if err := w.file.Truncate(validOffset); err == nil {
				_, _ = w.file.Seek(validOffset, io.SeekStart)
				if w.fsync != "no" {
					_ = w.file.Sync()
				}
				w.walSize = validOffset
			}
		}
		w.mu.Unlock()
	}
	return nil
}

func (w *walStorage) Append(rec walRecord) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errors.New("es wal is closed")
	}
	if w.file == nil || w.buf == nil {
		return errors.New("es wal file is unavailable")
	}
	w.lastSeq++
	rec.WALSeq = w.lastSeq
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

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
	if w.fsync != "no" {
		_ = fsutil.SyncDir(w.dir)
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
	return w.walSize >= esCompactWALBytes || w.walOps >= esCompactWALOps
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
