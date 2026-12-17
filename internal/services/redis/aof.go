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

// aofWriter manages append-only sequential persistence using native RESP2 command frames.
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
}

func openAOF(path string, fsync string) (*aofWriter, error) {
	if fsync != "always" && fsync != "no" {
		fsync = "everysec"
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create aof dir: %w", err)
	}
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
			if !a.closed && a.dirty {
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
	if a.closed {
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

// Rewrite compacts the AOF by atomically replacing it with a minimal snapshot of live commands.
func (a *aofWriter) Rewrite(commands [][]string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil
	}

	tmpPath := a.path + ".rewrite.tmp"
	tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("create rewrite temp file: %w", err)
	}
	bw := bufio.NewWriterSize(tmpFile, 64*1024)
	var written int64
	for _, cmd := range commands {
		n, err := bw.Write(EncodeCommand(cmd))
		if err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			return err
		}
		written += int64(n)
	}
	if err := bw.Flush(); err != nil {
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

	_ = a.buf.Flush()
	_ = a.file.Close()
	if err := os.Rename(tmpPath, a.path); err != nil {
		return fmt.Errorf("replace aof file: %w", err)
	}
	f, err := os.OpenFile(a.path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("reopen aof after rewrite: %w", err)
	}
	a.file = f
	a.buf = bufio.NewWriterSize(f, 64*1024)
	a.lastDB = -1
	a.dirty = false
	a.fileSize = written
	return nil
}

func (a *aofWriter) Size() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.fileSize
}

func (a *aofWriter) Close() error {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil
	}
	a.closed = true
	close(a.stopCh)
	a.mu.Unlock()

	<-a.doneCh

	a.mu.Lock()
	defer a.mu.Unlock()
	_ = a.buf.Flush()
	if a.fsync != "no" {
		_ = a.file.Sync()
	}
	return a.file.Close()
}
