package redis

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

const (
	aofDeltaConvergeThreshold = 64
	aofDeltaMaxPasses         = 16
)

var (
	errAOFRewriteInProgress = errors.New("Background append only file rewriting already in progress")
	errAOFClosed            = errors.New("AOF is closed")
	errAOFUnavailable       = errors.New("AOF file is unavailable")
)

type aofDeltaEntry struct {
	db   int
	args []string
}

type aofStats struct {
	FileSize      int64
	BaseSize      int64
	Rewriting     bool
	RewriteCount  int64
	LastRewriteAt time.Time
}

type rewriteWaiter struct {
	done chan struct{}
	err  error
}

// aofWriter manages append-only sequential persistence using native RESP2 command frames
// and non-blocking Snapshot + Delta background rewriting.
//
// Lock ordering: Store.execMu -> Store.mu -> aofWriter.mu.
// aofWriter NEVER acquires Store locks or waits on rewriteWG while holding a.mu.
type aofWriter struct {
	mu       sync.Mutex
	path     string
	fsync    string // always | everysec | no
	file     *os.File
	buf      *bufio.Writer
	dirty    bool
	lastDB   int
	closed   bool
	stopCh   chan struct{}
	doneCh   chan struct{}
	fileSize int64

	baseSize      int64
	rewriting     bool
	rewriteBuf    []aofDeltaEntry
	rewriteCount  int64
	lastRewriteAt time.Time
	rewriteWait   *rewriteWaiter
	rewriteWG     sync.WaitGroup
}

func openAOF(path string, fsync string) (*aofWriter, error) {
	if fsync != "always" && fsync != "no" {
		fsync = "everysec"
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create aof dir: %w", err)
	}
	// Clean up any stale temp file left behind by an abrupt crash mid-rewrite.
	_ = os.Remove(path + ".rewrite.tmp")

	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open aof %s: %w", path, err)
	}
	info, err := f.Stat()
	var size int64
	if err == nil {
		size = info.Size()
	}

	w := &aofWriter{
		path:     path,
		fsync:    fsync,
		file:     f,
		buf:      bufio.NewWriterSize(f, 64*1024),
		lastDB:   -1,
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
		fileSize: size,
		baseSize: size,
	}
	go w.syncLoop()
	return w, nil
}

func (a *aofWriter) syncLoop() {
	defer close(a.doneCh)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			a.mu.Lock()
			if !a.closed && a.file != nil && a.dirty {
				_ = a.buf.Flush()
				if a.fsync == "everysec" {
					_ = a.file.Sync()
				}
				a.dirty = false
			}
			a.mu.Unlock()
		case <-a.stopCh:
			return
		}
	}
}

func (a *aofWriter) Append(db int, args []string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || a.file == nil {
		return nil
	}
	if db != a.lastDB {
		sel := EncodeCommand([]string{"SELECT", strconv.Itoa(db)})
		n, err := a.buf.Write(sel)
		if err != nil {
			return err
		}
		a.fileSize += int64(n)
		a.lastDB = db
	}
	raw := EncodeCommand(args)
	n, err := a.buf.Write(raw)
	if err != nil {
		return err
	}
	a.fileSize += int64(n)
	a.dirty = true

	if a.rewriting {
		cp := make([]string, len(args))
		copy(cp, args)
		a.rewriteBuf = append(a.rewriteBuf, aofDeltaEntry{db: db, args: cp})
	}

	if a.fsync == "always" {
		if err := a.buf.Flush(); err != nil {
			return err
		}
		if err := a.file.Sync(); err != nil {
			return err
		}
		a.dirty = false
	}
	return nil
}

// Replay reads existing commands from the AOF file and invokes fn for each command.
func (a *aofWriter) Replay(fn func(args []string)) error {
	f, err := os.Open(a.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer f.Close()

	reader := bufio.NewReaderSize(f, 64*1024)
	for {
		args, err := ReadCommand(reader)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			// Gracefully stop on a truncated tail caused by an abrupt power loss.
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return nil
			}
			return fmt.Errorf("replay aof: %w", err)
		}
		if len(args) > 0 {
			fn(args)
		}
	}
}

// ShouldAutoRewrite reports whether the live AOF has met both the minimum size
// and percentage growth threshold over baseSize to trigger an automatic background rewrite.
func (a *aofWriter) ShouldAutoRewrite(minBytes int64, pct int) bool {
	if minBytes <= 0 || pct <= 0 {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || a.rewriting || a.file == nil {
		return false
	}
	if a.fileSize < minBytes {
		return false
	}
	if a.baseSize <= 0 {
		return true
	}
	growth := a.fileSize - a.baseSize
	return growth > 0 && growth*100 >= a.baseSize*int64(pct)
}

// BeginRewrite atomically transitions the writer into delta-capturing rewrite mode and
// registers the rewrite with rewriteWG so Close() waits for clean cleanup.
// Intended to be invoked inside Store.SnapshotForRewrite while Store.mu.RLock() is held.
func (a *aofWriter) BeginRewrite() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return errAOFClosed
	}
	if a.rewriting {
		return errAOFRewriteInProgress
	}
	if a.file == nil {
		return errAOFUnavailable
	}
	a.rewriting = true
	a.rewriteBuf = nil
	a.rewriteWait = &rewriteWaiter{done: make(chan struct{})}
	a.rewriteWG.Add(1)
	return nil
}

func (a *aofWriter) currentRewriteWaiter() (*rewriteWaiter, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil, errAOFClosed
	}
	if a.rewriteWait != nil {
		return a.rewriteWait, nil
	}
	if a.file == nil {
		return nil, errAOFUnavailable
	}
	return nil, nil
}

// finishRewrite writes snapshot commands and concurrent deltas to a temp file outside locks,
// then atomically drains the final delta, syncs, swaps the live AOF file, and reopens it.
// Must only be called after BeginRewrite() returned true.
func (a *aofWriter) finishRewrite(cmds [][]string) error {
	_, _, err := a.finishRewriteWithStats(cmds)
	return err
}

func (a *aofWriter) finishRewriteWithStats(cmds [][]string) (int64, bool, error) {
	defer a.rewriteWG.Done()

	tmpPath := a.path + ".rewrite.tmp"
	var tmpFile *os.File

	cleanupFail := func(err error) (int64, bool, error) {
		if tmpFile != nil {
			_ = tmpFile.Close()
			tmpFile = nil
		}
		_ = os.Remove(tmpPath)

		a.mu.Lock()
		a.rewriting = false
		a.rewriteBuf = nil
		waiter := a.rewriteWait
		a.rewriteWait = nil
		a.mu.Unlock()
		if waiter != nil {
			waiter.err = err
			close(waiter.done)
		}
		return 0, false, err
	}

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return cleanupFail(nil)
	}
	a.mu.Unlock()

	var err error
	tmpFile, err = os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return cleanupFail(fmt.Errorf("create rewrite temp file: %w", err))
	}
	bw := bufio.NewWriterSize(tmpFile, 64*1024)

	var written int64
	rewriteLastDB := -1

	writeRawCmd := func(cmd []string) error {
		n, werr := bw.Write(EncodeCommand(cmd))
		if werr != nil {
			return werr
		}
		written += int64(n)
		return nil
	}

	writeDeltaEntries := func(entries []aofDeltaEntry) error {
		for _, entry := range entries {
			if entry.db != rewriteLastDB {
				if werr := writeRawCmd([]string{"SELECT", strconv.Itoa(entry.db)}); werr != nil {
					return werr
				}
				rewriteLastDB = entry.db
			}
			if werr := writeRawCmd(entry.args); werr != nil {
				return werr
			}
		}
		return nil
	}

	// Phase 1: Write snapshot commands unlocked (zero blocking for live Redis commands).
	for i, cmd := range cmds {
		if len(cmd) == 2 && cmd[0] == "SELECT" {
			if idx, perr := strconv.Atoi(cmd[1]); perr == nil {
				rewriteLastDB = idx
			}
		}
		if err := writeRawCmd(cmd); err != nil {
			return cleanupFail(err)
		}
		if i&255 == 255 {
			a.mu.Lock()
			closed := a.closed
			a.mu.Unlock()
			if closed {
				return cleanupFail(nil)
			}
		}
	}

	// Phase 2: Converge concurrent delta writes while unlocked.
	for pass := 0; pass < aofDeltaMaxPasses; pass++ {
		a.mu.Lock()
		if a.closed {
			a.mu.Unlock()
			return cleanupFail(nil)
		}
		if len(a.rewriteBuf) <= aofDeltaConvergeThreshold {
			a.mu.Unlock()
			break
		}
		delta := a.rewriteBuf
		a.rewriteBuf = nil
		a.mu.Unlock()

		if err := writeDeltaEntries(delta); err != nil {
			return cleanupFail(err)
		}
	}

	// Flush and pre-sync snapshot + converged delta outside a.mu so Phase 3 is minimal.
	if err := bw.Flush(); err != nil {
		return cleanupFail(err)
	}
	if err := tmpFile.Sync(); err != nil {
		return cleanupFail(err)
	}

	// Phase 3: Critical section — drain final delta, sync, close old file, rename, reopen.
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return cleanupFail(nil)
	}

	if len(a.rewriteBuf) > 0 {
		if err := writeDeltaEntries(a.rewriteBuf); err != nil {
			a.mu.Unlock()
			return cleanupFail(err)
		}
		a.rewriteBuf = nil
	}
	if err := bw.Flush(); err != nil {
		a.mu.Unlock()
		return cleanupFail(err)
	}
	if err := tmpFile.Sync(); err != nil {
		a.mu.Unlock()
		return cleanupFail(err)
	}
	if err := tmpFile.Close(); err != nil {
		tmpFile = nil
		a.mu.Unlock()
		return cleanupFail(err)
	}
	tmpFile = nil

	// Flush and close live file before rename (Windows-safe).
	if a.file != nil {
		_ = a.buf.Flush()
		_ = a.file.Close()
		a.file = nil
	}

	if err := os.Rename(tmpPath, a.path); err != nil {
		if f, oerr := os.OpenFile(a.path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644); oerr == nil {
			a.file = f
			a.buf = bufio.NewWriterSize(f, 64*1024)
			a.lastDB = -1
		}
		a.mu.Unlock()
		return cleanupFail(fmt.Errorf("replace aof file: %w", err))
	}

	f, err := os.OpenFile(a.path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		a.rewriting = false
		a.rewriteBuf = nil
		waiter := a.rewriteWait
		a.rewriteWait = nil
		a.mu.Unlock()
		reopenErr := fmt.Errorf("reopen aof after rewrite: %w", err)
		if waiter != nil {
			waiter.err = reopenErr
			close(waiter.done)
		}
		return 0, false, reopenErr
	}

	a.file = f
	a.buf = bufio.NewWriterSize(f, 64*1024)
	a.lastDB = rewriteLastDB
	a.dirty = false
	a.fileSize = written
	a.baseSize = written
	a.rewriting = false
	a.rewriteBuf = nil
	a.rewriteCount++
	a.lastRewriteAt = time.Now()
	waiter := a.rewriteWait
	a.rewriteWait = nil
	a.mu.Unlock()
	if waiter != nil {
		waiter.err = nil
		close(waiter.done)
	}
	return written, true, nil
}

func (a *aofWriter) Size() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.fileSize
}

func (a *aofWriter) IsRewriting() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.rewriting
}

func (a *aofWriter) Stats() aofStats {
	a.mu.Lock()
	defer a.mu.Unlock()
	return aofStats{
		FileSize:      a.fileSize,
		BaseSize:      a.baseSize,
		Rewriting:     a.rewriting,
		RewriteCount:  a.rewriteCount,
		LastRewriteAt: a.lastRewriteAt,
	}
}

func (a *aofWriter) Close() error {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil
	}
	a.closed = true
	a.mu.Unlock()

	// Wait for any in-flight background rewrite to abort cleanly and unlink .rewrite.tmp.
	a.rewriteWG.Wait()

	close(a.stopCh)
	<-a.doneCh

	a.mu.Lock()
	defer a.mu.Unlock()
	if a.file == nil {
		return nil
	}
	_ = a.buf.Flush()
	if a.fsync != "no" {
		_ = a.file.Sync()
	}
	err := a.file.Close()
	a.file = nil
	return err
}
