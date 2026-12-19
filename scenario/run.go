package scenario

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/services/redis"
	"github.com/leo/midbox/internal/services/smtp"
)

// Options contains trusted, process-local inputs. Never deserialize these
// fields from a scenario or an HTTP request.
type Options struct {
	// Strategy is "dedupe" (the default) or "always" for the reference handler.
	Strategy string
	// RedisBinary opts into a trusted local redis-server, never an existing DB.
	RedisBinary string
	// Handler is called once per fresh check. Deploy the returned handler only
	// in this test. It must finish its side effects before returning a 2xx.
	// Caller-supplied Go code is trusted and is not sandboxed.
	Handler func(Dependencies) http.Handler
}

// ErrUnverified means a required native engine could not be verified.
// A run never silently switches back to an embedded substitute.
var ErrUnverified = errors.New("native Redis verification unavailable")

// Run delivers two synthetic webhook cases in independent environments.
// Application assertions are reported in the result. A non-nil error means
// there is no complete result (invalid input, cancellation or setup failure).
func Run(ctx context.Context, spec Spec, opts Options) (Report, error) {
	if err := Validate(spec); err != nil {
		return Report{}, err
	}
	ttl, err := time.ParseDuration(spec.Limits.TTL)
	if err != nil || ttl <= 0 || ttl > 20*time.Minute {
		return Report{}, errors.New("invalid scenario lifetime")
	}
	ctx, cancel := context.WithTimeout(ctx, ttl)
	defer cancel()

	source, strategy := "reference", opts.Strategy
	if opts.Handler != nil {
		if strategy != "" {
			return Report{}, errors.New("custom handler cannot select a reference strategy")
		}
		source, strategy = "application", "custom"
	} else {
		if strategy == "" {
			strategy = "dedupe"
		}
		if strategy != "always" && strategy != "dedupe" {
			return Report{}, errors.New("invalid reference strategy")
		}
		opts.Handler = reference(strategy)
	}
	engine, version := "embedded", Version
	if opts.RedisBinary != "" {
		engine, version = "redis", ""
	}
	report := NewReport(spec, source, strategy, engine, version)
	for _, c := range []Check{
		{Name: "retry", Expected: spec.Expect},
		{Name: "control", Expected: Counts{CallbackAttempts: 2, CompletedJobs: 2, CapturedEmails: 2}},
	} {
		if err := ctx.Err(); err != nil {
			return Report{}, err
		}
		engineVersion, err := runCheck(ctx, opts, report.ID, &c)
		if ctx.Err() != nil {
			return Report{}, ctx.Err()
		}
		if err != nil {
			return Report{}, err
		}
		if report.EngineVersion != "" && report.EngineVersion != engineVersion {
			return Report{}, errors.Join(ErrUnverified, errors.New("engine changed between checks"))
		}
		report.EngineVersion = engineVersion
		report.Checks = append(report.Checks, c)
	}
	report.DurationMS = time.Since(report.StartedAt).Milliseconds()
	report.Passed = report.Checks[0].Passed && report.Checks[1].Passed
	return report, nil
}

func runCheck(ctx context.Context, opts Options, runID string, check *Check) (version string, err error) {
	var d Dependencies
	if opts.RedisBinary == "" {
		kv := redis.New().(*redis.Service)
		if err := kv.Start(ctx, core.StartOptions{
			Host: "127.0.0.1", Options: map[string]any{"aof": false, "databases": 1},
		}); err != nil {
			return "", errors.New("cannot start temporary Redis")
		}
		defer func() { err = errors.Join(err, stopService(kv)) }()
		d.RedisNetwork, d.RedisAddr, version = "tcp", kv.Addr(), Version
	} else {
		addr, ver, stop, startErr := startRedis(ctx, opts.RedisBinary)
		if startErr != nil {
			return "", errors.Join(ErrUnverified, startErr)
		}
		defer func() { err = errors.Join(err, stop()) }()
		d.RedisNetwork, d.RedisAddr, version = "unix", addr, ver
	}
	box := smtp.New().(*smtp.Service)
	if err := box.Start(ctx, core.StartOptions{
		Host: "127.0.0.1", Options: map[string]any{"persist": false, "max_messages": 10, "max_size_mb": 1},
	}); err != nil {
		return "", errors.New("cannot start temporary SMTP")
	}
	defer func() { err = errors.Join(err, stopService(box)) }()
	d.SMTPAddr = box.Addr()
	app := opts.Handler(d)
	if app == nil {
		return "", errors.New("application returned a nil handler")
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return "", errors.New("cannot start temporary callback")
	}
	srv := &http.Server{
		BaseContext: func(net.Listener) context.Context { return ctx },
		ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second,
		MaxHeaderBytes: 4096, ErrorLog: log.New(io.Discard, "", 0),
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Scenario-Run") != runID || r.Method != http.MethodPost || r.URL.Path != "/export/complete" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			app.ServeHTTP(w, r)
		}),
	}
	go srv.Serve(ln)
	defer srv.Close()
	defer ln.Close()
	endpoint := "http://" + ln.Addr().String() + "/export/complete"
	return version, exercise(ctx, check, runID, endpoint, d, box)
}

func stopService(s core.Service) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.Stop(ctx); err != nil {
		return err
	}
	return ctx.Err()
}

func reference(strategy string) func(Dependencies) http.Handler {
	return func(d Dependencies) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := r.Header.Get("X-Event-ID")
			inserted, err := d.Complete(r.Context(), id)
			if err == nil && (inserted || strategy == "always") {
				err = d.Notify(r.Context(), id)
			}
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
	}
}

// Inject the fault after RoundTrip successfully received the handler's 2xx,
// before the sender sees an acknowledgment. Never treat ordinary network
// failures, unexpected redirects or a failed handler as a successful replay.
var errLostResponse = errors.New("discarded callback acknowledgment")

type loseAck struct{ next http.RoundTripper }

func (t loseAck) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(r)
	if err == nil && resp.StatusCode/100 == 2 {
		resp.Body.Close()
		return nil, errLostResponse
	}
	return resp, err
}

func deliver(ctx context.Context, runID, url, id string, lose bool) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader("{\"id\":\""+id+"\"}"))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Event-ID", id)
	req.Header.Set("X-Scenario-Run", runID)
	var transport http.RoundTripper = &http.Transport{DisableKeepAlives: true}
	if lose {
		transport = loseAck{transport}
	}
	client := &http.Client{
		Transport: transport, Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if resp != nil {
		resp.Body.Close()
	}
	if lose && errors.Is(err, errLostResponse) || !lose && err == nil && resp.StatusCode/100 == 2 {
		return nil
	}
	return errors.New("callback failed before successful acknowledgment")
}
