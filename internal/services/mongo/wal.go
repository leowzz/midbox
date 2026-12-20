package mongo

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/fsutil"
)

const (
	walOpCreateColl  byte = 1
	walOpDropColl    byte = 2
	walOpDropDB      byte = 3
	walOpInsert      byte = 4
	walOpReplace     byte = 5
	walOpDelete      byte = 6
	walOpCreateIndex byte = 7
	walOpDropIndex   byte = 8
	walOpRenameColl  byte = 9

	snapMagic   = "MBMG"
	snapVersion = uint32(1)

	walAutoCompactBytes = 16 * 1024 * 1024 // 16 MiB
	walAutoCompactOps   = 10000
)

// WAL manages an append-only binary write-ahead log and atomic snapshots in DataDir.
type WAL struct {
	mu       sync.Mutex
	dir      string
	walPath  string
	snapPath string
	fsync    string

	file   *os.File
	writer *bufio.Writer
	dirty  bool
	closed bool

	lastSeq  atomic.Int64
	walOps   atomic.Int64
	walSize  atomic.Int64
	snapSize atomic.Int64

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// openWAL opens or creates mongo.wal in dir with the given fsync policy ("everysec"|"always"|"no").
func openWAL(dir, fsync string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create mongo data dir: %w", err)
	}
	if fsync != "always" && fsync != "no" {
		fsync = "everysec"
	}

	walPath := filepath.Join(dir, "mongo.wal")
	snapPath := filepath.Join(dir, "mongo.snap")
	_ = os.Remove(snapPath + ".tmp")

	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open mongo wal: %w", err)
	}

	w := &WAL{
		dir:      dir,
		walPath:  walPath,
		snapPath: snapPath,
		fsync:    fsync,
		file:     f,
		writer:   bufio.NewWriterSize(f, 64*1024),
		stopCh:   make(chan struct{}),
	}

	if fi, err := f.Stat(); err == nil {
		w.walSize.Store(fi.Size())
	}
	if fi, err := os.Stat(snapPath); err == nil {
		w.snapSize.Store(fi.Size())
	}

	if fsync == "everysec" {
		w.wg.Add(1)
		go w.syncLoop()
	}

	return w, nil
}

func (w *WAL) syncLoop() {
	defer w.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			w.mu.Lock()
			if !w.closed && w.dirty {
				if err := w.writer.Flush(); err == nil {
					if err := w.file.Sync(); err == nil {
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

// LastSeq returns the highest monotonic WAL sequence number assigned so far.
func (w *WAL) LastSeq() int64 {
	if w == nil {
		return 0
	}
	return w.lastSeq.Load()
}

// AdvanceSeq ensures the monotonic sequence generator is at least seq.
func (w *WAL) AdvanceSeq(seq int64) {
	if w == nil || seq <= 0 {
		return
	}
	for {
		cur := w.lastSeq.Load()
		if cur >= seq {
			return
		}
		if w.lastSeq.CompareAndSwap(cur, seq) {
			return
		}
	}
}

// ShouldCompact reports whether mongo.wal has grown past automatic compaction thresholds.
func (w *WAL) ShouldCompact() bool {
	if w == nil {
		return false
	}
	return w.walSize.Load() >= walAutoCompactBytes || w.walOps.Load() >= walAutoCompactOps
}

// Append writes a single BSON WAL record framed with opType, length, and CRC32.
func (w *WAL) Append(op byte, payload Doc) error {
	if w == nil {
		return nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errors.New("wal is closed")
	}

	seq := w.lastSeq.Add(1)
	framed := make(Doc, len(payload)+1)
	copy(framed, payload)
	framed[len(payload)] = Elem{Key: "_seq", Value: seq}

	raw, err := MarshalBSON(framed)
	if err != nil {
		return err
	}

	var hdr [9]byte
	hdr[0] = op
	binary.LittleEndian.PutUint32(hdr[1:5], uint32(len(raw)))
	h := crc32.NewIEEE()
	_, _ = h.Write(hdr[0:1])
	_, _ = h.Write(raw)
	binary.LittleEndian.PutUint32(hdr[5:9], h.Sum32())

	if _, err := w.writer.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.writer.Write(raw); err != nil {
		return err
	}
	if err := w.writer.Flush(); err != nil {
		return err
	}
	w.walSize.Add(int64(len(hdr) + len(raw)))
	w.walOps.Add(1)
	w.dirty = true

	if w.fsync == "always" {
		if err := w.file.Sync(); err != nil {
			return err
		}
		w.dirty = false
	}
	return nil
}

// LoadSnapshot reads mongo.snap if it exists and returns the decoded snapshot Doc.
func (w *WAL) LoadSnapshot() (Doc, bool, error) {
	if w == nil {
		return nil, false, nil
	}
	raw, err := os.ReadFile(w.snapPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read mongo snapshot: %w", err)
	}
	if len(raw) < 16 {
		return nil, false, errors.New("corrupted mongo snapshot: too short")
	}
	if string(raw[0:4]) != snapMagic {
		return nil, false, errors.New("corrupted mongo snapshot: bad magic")
	}
	ver := binary.LittleEndian.Uint32(raw[4:8])
	if ver != snapVersion {
		return nil, false, fmt.Errorf("unsupported mongo snapshot version %d", ver)
	}
	wantCRC := binary.LittleEndian.Uint32(raw[8:12])
	length := binary.LittleEndian.Uint32(raw[12:16])
	if int(16+length) > len(raw) {
		return nil, false, errors.New("corrupted mongo snapshot: truncated payload")
	}
	payload := raw[16 : 16+length]
	if crc32.ChecksumIEEE(payload) != wantCRC {
		return nil, false, errors.New("corrupted mongo snapshot: checksum mismatch")
	}
	doc, err := UnmarshalBSON(payload)
	if err != nil {
		return nil, false, fmt.Errorf("decode mongo snapshot: %w", err)
	}
	return doc, true, nil
}

// Replay streams all valid records from mongo.wal, truncating any torn/corrupt tail
// so future O_APPEND writes never land behind corrupt bytes.
func (w *WAL) Replay(fn func(op byte, payload Doc) error) error {
	if w == nil {
		return nil
	}
	f, err := os.Open(w.walPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	origSize := fi.Size()

	r := bufio.NewReaderSize(f, 64*1024)
	var hdr [9]byte
	var validOffset int64
	tornTail := false

	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				tornTail = true
				break
			}
			_ = f.Close()
			return err
		}
		op := hdr[0]
		length := binary.LittleEndian.Uint32(hdr[1:5])
		wantCRC := binary.LittleEndian.Uint32(hdr[5:9])
		if length < 5 || length > 64*1024*1024 {
			tornTail = true
			break
		}
		buf := make([]byte, length)
		if _, err := io.ReadFull(r, buf); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				tornTail = true
				break
			}
			_ = f.Close()
			return err
		}
		h := crc32.NewIEEE()
		_, _ = h.Write(hdr[0:1])
		_, _ = h.Write(buf)
		if h.Sum32() != wantCRC {
			tornTail = true
			break
		}
		doc, err := UnmarshalBSON(buf)
		if err != nil {
			tornTail = true
			break
		}
		if err := fn(op, doc); err != nil {
			_ = f.Close()
			return err
		}
		validOffset += 9 + int64(length)
	}
	_ = f.Close()

	if tornTail && validOffset < origSize {
		w.mu.Lock()
		if !w.closed && w.file != nil {
			_ = w.writer.Flush()
			if err := w.file.Truncate(validOffset); err == nil {
				_, _ = w.file.Seek(validOffset, io.SeekStart)
				_ = w.file.Sync()
				w.walSize.Store(validOffset)
			}
		}
		w.mu.Unlock()
	}
	return nil
}

// Compact atomically writes a full snapshot and truncates mongo.wal.
func (w *WAL) Compact(snapshot Doc) error {
	if w == nil {
		return nil
	}
	payload, err := MarshalBSON(snapshot)
	if err != nil {
		return err
	}

	var hdr [16]byte
	copy(hdr[0:4], snapMagic)
	binary.LittleEndian.PutUint32(hdr[4:8], snapVersion)
	binary.LittleEndian.PutUint32(hdr[8:12], crc32.ChecksumIEEE(payload))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(len(payload)))

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errors.New("wal is closed")
	}

	tmpPath := w.snapPath + ".tmp"
	tf, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("create temp snapshot: %w", err)
	}
	if _, err := tf.Write(hdr[:]); err != nil {
		_ = tf.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if _, err := tf.Write(payload); err != nil {
		_ = tf.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tf.Sync(); err != nil {
		_ = tf.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tf.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, w.snapPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename snapshot: %w", err)
	}
	_ = fsutil.SyncDir(w.dir)
	w.snapSize.Store(int64(len(hdr) + len(payload)))

	// Truncate and reopen WAL cleanly; clear fd/mark closed if reopen fails so no caller touches a closed fd.
	_ = w.writer.Flush()
	_ = w.file.Close()
	w.file = nil
	w.writer = nil
	w.closed = true

	nf, err := os.OpenFile(w.walPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("reopen truncated wal: %w", err)
	}
	_ = nf.Sync()
	w.file = nf
	w.writer = bufio.NewWriterSize(nf, 64*1024)
	w.closed = false
	w.walSize.Store(0)
	w.walOps.Store(0)
	w.dirty = false
	return nil
}

// Size returns total on-disk bytes across snapshot + WAL.
func (w *WAL) Size() int64 {
	if w == nil {
		return 0
	}
	return w.snapSize.Load() + w.walSize.Load()
}

// Close flushes, syncs, and closes the WAL cleanly.
func (w *WAL) Close() error {
	if w == nil {
		return nil
	}
	close(w.stopCh)
	w.wg.Wait()

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	_ = w.writer.Flush()
	_ = w.file.Sync()
	return w.file.Close()
}
