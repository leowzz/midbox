package home

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"runtime"
	"sync"
	"time"
)

// The accept limit also covers connections that have sent no HTTP headers.
// Read and ingest use independent budgets so a stalled sender cannot starve
// the observer. Saturated connections are closed before HTTP processing.
type limitedListener struct {
	net.Listener
	slots    chan struct{}
	overflow func()
}
type limitedConn struct {
	net.Conn
	once    sync.Once
	release func()
}

func (c *limitedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}
func (l *limitedListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		select {
		case l.slots <- struct{}{}:
			return &limitedConn{Conn: c, release: func() { <-l.slots }}, nil
		default:
			if l.overflow != nil {
				l.overflow()
			}
			_ = c.Close()
		}
	}
}

func endpoint(handler http.HandlerFunc) *http.Server {
	srv := &http.Server{
		Handler: handler, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 8 * time.Second,
		MaxHeaderBytes: 4096, ErrorLog: log.New(io.Discard, "", 0),
	}
	srv.SetKeepAlivesEnabled(false)
	return srv
}

func privateState(dir string) bool {
	info, err := os.Lstat(dir)
	return err == nil && info.IsDir() && (runtime.GOOS == "windows" || info.Mode().Perm() == 0700)
}

// Serve owns no development workspace and performs no service discovery.
// Only the foreground process accesses the write credential and state.
func Serve(ctx context.Context, c Config) error {
	if _, err := PlanFor(c); err != nil {
		return err
	}
	if !privateState(c.StateDir) {
		return errors.New("expected a private state directory")
	}
	write, err := token(c.WriteTokenFile)
	if err != nil {
		return err
	}
	read, err := token(c.ReadTokenFile)
	if err != nil {
		return err
	}
	if read == write {
		return errors.New("read and write credentials must differ")
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	db, err := openStore(c, time.Now())
	if err != nil {
		return errors.New("cannot open exclusive state or validate checkpoint")
	}
	defer db.close()
	in, err := net.Listen("tcp4", c.IngestAddr)
	if err != nil {
		return errors.New("cannot bind ingest endpoint")
	}
	defer in.Close()
	out, err := net.Listen("tcp4", c.ReadAddr)
	if err != nil {
		return errors.New("cannot bind read endpoint")
	}
	defer out.Close()

	r := newReceiver(c, db, write, read)
	writer, reader := endpoint(r.write), endpoint(r.read)
	done := make(chan struct{}, 2)
	run := func(s *http.Server, l *limitedListener) {
		_ = s.Serve(l)
		done <- struct{}{}
	}
	go run(writer, &limitedListener{in, make(chan struct{}, c.MaxInflight+4), func() { r.rejected["busy"].Add(1) }})
	go run(reader, &limitedListener{out, make(chan struct{}, 6), nil})
	ticker := time.NewTicker(time.Duration(c.CheckpointSeconds) * time.Second)
	defer ticker.Stop()
	var result error
running:
	for {
		select {
		case <-ctx.Done():
			break running
		case <-done:
			result = errors.New("home listener stopped")
			break running
		case <-ticker.C:
			// On failure preserve the last checkpoint and keep accepting disposable
			// telemetry. The next tick retries, including when all producers stop.
			_ = db.flush(time.Now())
		}
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	for _, s := range []*http.Server{writer, reader} {
		if s.Shutdown(shutdown) != nil {
			_ = s.Close()
			result = errors.New("home receiver shutdown timed out")
		}
	}
	if db.flush(time.Now()) != nil {
		return errors.New("home final checkpoint failed")
	}
	return result
}
