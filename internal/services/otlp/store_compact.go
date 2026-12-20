package otlp

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/leo/midbox/internal/fsutil"
)

// walCompactor encapsulates format-specific WAL serialization and post-swap commit
// hooks so generic Snapshot + Delta compaction works uniformly for flat JSONL streams
// (traces, logs) and stateful dictionary-encoded streams (metrics).
type walCompactor[T any] struct {
	writeSnapshot  func(bw *bufio.Writer, snapshot []T) (lines int, nbytes int64, err error)
	writeDelta     func(bw *bufio.Writer, delta []T) (lines int, nbytes int64, err error)
	onCommitLocked func()
}

func jsonWALCompactor[T any]() walCompactor[T] {
	writeBatch := func(bw *bufio.Writer, recs []T) (int, int64, error) {
		lines := 0
		var totalBytes int64
		for _, rec := range recs {
			b, err := json.Marshal(rec)
			if err != nil {
				continue
			}
			b = append(b, '\n')
			n, err := bw.Write(b)
			if err != nil {
				return lines, totalBytes, err
			}
			totalBytes += int64(n)
			lines++
		}
		return lines, totalBytes, nil
	}
	return walCompactor[T]{
		writeSnapshot: writeBatch,
		writeDelta:    writeBatch,
	}
}

// --- Lock-Minimized Snapshot + Delta WAL Compaction ---

func startAsyncCompactionLocked[T any](s *Store, w *walStream[T], snapshot []T, comp walCompactor[T]) bool {
	if !s.persist || s.dataDir == "" || s.closed || w.compacting {
		return false
	}
	w.compacting = true
	w.delta = nil
	done := make(chan struct{})
	w.compactDone = done
	gen := w.compactGen
	s.compactWG.Add(1)
	go runAsyncCompaction(s, w, snapshot, comp, gen, done)
	return true
}

func runAsyncCompaction[T any](s *Store, w *walStream[T], snapshot []T, comp walCompactor[T], gen uint64, done chan struct{}) {
	defer s.compactWG.Done()
	defer close(done)

	path := filepath.Join(s.dataDir, w.fileName)
	tmp := path + ".tmp"

	clearCompacting := func() {
		s.mu.Lock()
		w.compacting = false
		w.delta = nil
		s.mu.Unlock()
	}

	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		clearCompacting()
		return
	}
	bw := bufio.NewWriterSize(f, 64*1024)
	totalLines := 0
	var totalBytes int64

	// Phase 1 (unlocked): serialize full ring snapshot to temp file.
	l, n, err := comp.writeSnapshot(bw, snapshot)
	totalLines += l
	totalBytes += n
	if err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		clearCompacting()
		return
	}

	// Phase 2: converge on concurrent delta writes with unlocked passes when large.
	const maxUnlockedRounds = 4
	const smallDeltaThreshold = 64
	for round := 0; round < maxUnlockedRounds; round++ {
		s.mu.Lock()
		if s.closed || w.compactGen != gen {
			s.mu.Unlock()
			_ = f.Close()
			_ = os.Remove(tmp)
			clearCompacting()
			return
		}
		if len(w.delta) <= smallDeltaThreshold {
			ok := finalizeCompactionLocked(w, path, tmp, f, bw, &totalLines, &totalBytes, comp)
			lines, nbytes := w.lines, w.bytes
			s.mu.Unlock()
			if ok {
				s.notifyWALCompacted(w.signal, lines, nbytes)
			}
			return
		}
		batch := w.delta
		w.delta = nil
		s.mu.Unlock()

		dl, dn, derr := comp.writeDelta(bw, batch)
		totalLines += dl
		totalBytes += dn
		if derr != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			clearCompacting()
			return
		}
	}

	// Final convergence pass under lock to guarantee termination and zero lost writes.
	s.mu.Lock()
	if s.closed || w.compactGen != gen {
		s.mu.Unlock()
		_ = f.Close()
		_ = os.Remove(tmp)
		clearCompacting()
		return
	}
	ok := finalizeCompactionLocked(w, path, tmp, f, bw, &totalLines, &totalBytes, comp)
	lines, nbytes := w.lines, w.bytes
	s.mu.Unlock()
	if ok {
		s.notifyWALCompacted(w.signal, lines, nbytes)
	}
}

func finalizeCompactionLocked[T any](
	w *walStream[T],
	path, tmp string,
	f *os.File,
	bw *bufio.Writer,
	totalLines *int,
	totalBytes *int64,
	comp walCompactor[T],
) bool {
	delta := w.delta
	w.delta = nil
	if len(delta) > 0 {
		dl, dn, err := comp.writeDelta(bw, delta)
		*totalLines += dl
		*totalBytes += dn
		if err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			w.compacting = false
			return false
		}
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		w.compacting = false
		return false
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		w.compacting = false
		return false
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		w.compacting = false
		return false
	}
	if w.file != nil {
		_ = w.file.Close()
		w.file = nil
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		if nf, sz, rerr := openAppendFile(path); rerr == nil {
			w.file = nf
			w.bytes = sz
		}
		w.compacting = false
		return false
	}
	_ = fsutil.SyncDir(filepath.Dir(path))
	if comp.onCommitLocked != nil {
		comp.onCommitLocked()
	}
	if nf, sz, err := openAppendFile(path); err == nil {
		w.file = nf
		w.bytes = sz
		w.lines = *totalLines
	} else {
		w.bytes = *totalBytes
		w.lines = *totalLines
	}
	w.compacting = false
	return true
}

// waitCompactionLocked releases s.mu while waiting for an in-flight compaction on w
// to complete, then re-acquires s.mu. When abort is true, it bumps compactGen on every
// iteration so any newly launched compaction aborts immediately. Returns false if the
// store was closed while waiting.
func waitCompactionLocked[T any](s *Store, w *walStream[T], abort bool) bool {
	for w.compacting {
		if abort {
			w.compactGen++
		}
		done := w.compactDone
		s.mu.Unlock()
		if done != nil {
			<-done
		}
		s.mu.Lock()
		if s.closed {
			return false
		}
	}
	return true
}

func compactStreamSyncLocked[T any](s *Store, w *walStream[T], snapshot []T, comp walCompactor[T]) error {
	if !s.persist || s.dataDir == "" {
		return nil
	}
	path := filepath.Join(s.dataDir, w.fileName)
	hadOpenFile := w.file != nil
	if w.file != nil {
		_ = w.file.Close()
		w.file = nil
	}
	lines, bytesWritten, err := writeAtomicWAL(path, snapshot, comp)
	if err != nil {
		if hadOpenFile {
			if nf, sz, rerr := openAppendFile(path); rerr == nil {
				w.file = nf
				w.bytes = sz
			}
		}
		return err
	}
	if comp.onCommitLocked != nil {
		comp.onCommitLocked()
	}
	w.lines = lines
	w.bytes = bytesWritten
	f, sz, err := openAppendFile(path)
	if err == nil {
		w.file = f
		w.bytes = sz
	}
	return err
}

func writeAtomicWAL[T any](path string, snapshot []T, comp walCompactor[T]) (int, int64, error) {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return 0, 0, err
	}
	bw := bufio.NewWriterSize(f, 64*1024)
	lines, totalBytes, err := comp.writeSnapshot(bw, snapshot)
	if err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return 0, 0, err
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return 0, 0, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return 0, 0, err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return 0, 0, err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return 0, 0, err
	}
	_ = fsutil.SyncDir(filepath.Dir(path))
	return lines, totalBytes, nil
}
