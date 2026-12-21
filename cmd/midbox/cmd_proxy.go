package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/leo/midbox/internal/replay"
)

func cmdProxy(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("proxy", flag.ContinueOnError)
	addrFlag := fs.String("addr", "127.0.0.1:20490", "Listen address for the record/replay proxy")
	upstreamFlag := fs.String("upstream", "", "Upstream base URL (required in auto/record modes)")
	dirFlag := fs.String("dir", "", "Cassette storage directory (required)")
	modeFlag := fs.String("mode", replay.ModeAuto, "Proxy mode: auto | record | replay")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox proxy --dir <cassette-dir> [--upstream <url>] [--addr 127.0.0.1:20490] [--mode auto|record|replay]

Run a deterministic HTTP/LLM record-and-replay proxy for offline Agent eval regressions.
Sensitive headers (Authorization, X-Api-Key, Cookie) are redacted before writing cassettes.

Diagnostics endpoints:
  GET /_midbox_proxy/stats
  GET /_midbox_proxy/entries
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}
	if strings.TrimSpace(*dirFlag) == "" {
		return usageError("missing required --dir <cassette-dir> flag")
	}

	handler, err := replay.NewServer(replay.Config{
		UpstreamURL: *upstreamFlag,
		CassetteDir: *dirFlag,
		Mode:        *modeFlag,
	})
	if err != nil {
		return usageError("%v", err)
	}

	srv := &http.Server{
		Addr:              *addrFlag,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		_, _ = fmt.Fprintf(streams.out, "midbox replay proxy listening on http://%s (mode=%s, dir=%s)\n", *addrFlag, *modeFlag, *dirFlag)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	case err := <-errCh:
		return runtimeError("proxy server failed: %v", err)
	}
}
