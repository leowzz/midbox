package otlp

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
)

// --- Lock-Minimized Snapshot + Delta WAL Compaction ---

func startAsyncCompactionLocked[T any](s *Store, w *walStream[T], snapshot []T) bool {
	if !s.persist || s.dataDir == "" || s.closed || w.compacting {
		return false
	}
	w.compacting = true
	w.delta = nil
	done := make(chan struct{})
	w.compactDone = done
	gen := w.compactGen
	s.compactWG.Add(1)
	go runAsyncCompaction(s, w, snapshot, gen, done)
	return true
}

func runAsyncCompaction[T any](s *Store, w *walStream[T], snapshot []T, gen uint64, done chan struct{}) {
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

	writeBatch := func(recs []T) error {
		for _, rec := range recs {
			b, err := json.Marshal(rec)
			if err != nil {
				continue
			}
			b = append(b, '\n')
			n, err := bw.Write(b)
			if err != nil {
				return err
			}
			totalBytes += int64(n)
			totalLines++
		}
		return nil
	}

	// Phase 1 (unlocked): serialize full ring snapshot to temp file.
	if err := writeBatch(snapshot); err != nil {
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
			ok := finalizeCompactionLocked(w, path, tmp, f, bw, &totalLines, &totalBytes, writeBatch)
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

		if err := writeBatch(batch); err != nil {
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
	ok := finalizeCompactionLocked(w, path, tmp, f, bw, &totalLines, &totalBytes, writeBatch)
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
	writeBatch func([]T) error,
) bool {
	delta := w.delta
	w.delta = nil
	if len(delta) > 0 {
		if err := writeBatch(delta); err != nil {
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

func compactStreamSyncLocked[T any](s *Store, w *walStream[T], snapshot []T) error {
	if !s.persist || s.dataDir == "" {
		return nil
	}
	path := filepath.Join(s.dataDir, w.fileName)
	hadOpenFile := w.file != nil
	if w.file != nil {
		_ = w.file.Close()
		w.file = nil
	}
	lines, bytesWritten, err := writeAtomicJSONL(path, len(snapshot), func(i int) any { return snapshot[i] })
	if err != nil {
		if hadOpenFile {
			if nf, sz, rerr := openAppendFile(path); rerr == nil {
				w.file = nf
				w.bytes = sz
			}
		}
		return err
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

func writeAtomicJSONL(path string, count int, at func(int) any) (int, int64, error) {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return 0, 0, err
	}
	bw := bufio.NewWriterSize(f, 64*1024)
	lines := 0
	var totalBytes int64
	for i := 0; i < count; i++ {
		b, err := json.Marshal(at(i))
		if err != nil {
			continue
		}
		b = append(b, '\n')
		n, err := bw.Write(b)
		if err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return 0, 0, err
		}
		totalBytes += int64(n)
		lines++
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
	return lines, totalBytes, nil
}
