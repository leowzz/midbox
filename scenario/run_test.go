package scenario

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestProtocolReplay(t *testing.T) {
	for _, tc := range []struct {
		strategy string
		passed   bool
		emails   int
	}{
		{"always", false, 2},
		{"dedupe", true, 1},
		{"", true, 1},
	} {
		t.Run("strategy-"+tc.strategy, func(t *testing.T) {
			report, err := Run(t.Context(), Default(), Options{Strategy: tc.strategy})
			if err != nil {
				t.Fatal(err)
			}
			if err := ValidateReport(report); err != nil {
				t.Fatal(err)
			}
			if report.Source != "reference" || report.Engine != "embedded" || report.Passed != tc.passed {
				t.Fatalf("unexpected report: %+v", report)
			}
			retry, control := report.Checks[0], report.Checks[1]
			if retry.Actual != (Counts{2, 1, tc.emails}) || retry.Passed != tc.passed ||
				retry.Events[3] != (Event{"E17", "response_lost", 1}) ||
				control.Actual != (Counts{2, 2, 2}) || !control.Passed {
				t.Fatalf("unexpected evidence: %+v", report.Checks)
			}
			raw, _ := json.Marshal(report)
			for _, marker := range []string{"@scenario.invalid", "127.0.0.1", "Subject:", "local.sock"} {
				if strings.Contains(string(raw), marker) {
					t.Fatalf("report contains private data: %q", marker)
				}
			}
		})
	}
}

func TestApplicationAssertions(t *testing.T) {
	for _, tc := range []struct {
		name    string
		retryOK bool
		control Counts
	}{
		{"silent", false, Counts{2, 2, 0}},
		{"wrong-recipient", true, Counts{2, 2, 2}},
		{"wrong-record", true, Counts{2, 2, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			report, err := Run(t.Context(), Default(), Options{Handler: func(d Dependencies) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					id := r.Header.Get("X-Event-ID")
					var body struct{ ID string }
					if r.Method != "POST" || r.URL.Path != "/export/complete" ||
						json.NewDecoder(r.Body).Decode(&body) != nil || body.ID != id {
						w.WriteHeader(400)
						return
					}
					recipient := id
					if tc.name == "wrong-recipient" {
						recipient = "E17"
					}
					var inserted bool
					var err error
					if tc.name == "wrong-record" && id == "E18" {
						_, err = d.integer(r.Context(), "SETNX completed:OTHER 1")
						inserted = true
					} else {
						inserted, err = d.Complete(r.Context(), id)
					}
					if err == nil && tc.name != "silent" && inserted {
						err = d.Notify(r.Context(), recipient)
					}
					if err != nil {
						w.WriteHeader(500)
					}
				})
			}})
			if err != nil {
				t.Fatal(err)
			}
			if report.Source != "application" || report.Strategy != "custom" || report.Passed ||
				report.Checks[0].Passed != tc.retryOK || report.Checks[1].Passed || report.Checks[1].Actual != tc.control {
				t.Fatalf("unexpected verdict: %+v", report)
			}
			if err := ValidateReport(report); err != nil {
				t.Fatal(err)
			}
			if tc.retryOK {
				last := report.Checks[1].Ownership[2]
				if last.ID != "E18" || (last.Completed && last.Emails == 1) {
					t.Fatal("missing ownership failure", last)
				}
				report.Passed = true
				report.Checks[1].Passed = true
				if ValidateReport(report) == nil {
					t.Fatal("accepted a passing verdict with incorrect event ownership")
				}
			}
		})
	}
}

func TestPrematureControlNotification(t *testing.T) {
	check := 0
	r, err := Run(t.Context(), Default(), Options{Handler: func(d Dependencies) http.Handler {
		check++
		control := check == 2
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := r.Header.Get("X-Event-ID")
			inserted, err := d.Complete(r.Context(), id)
			if err == nil && inserted && id == "E17" {
				err = d.Notify(r.Context(), id)
				if err == nil && control {
					err = d.Notify(r.Context(), "E18")
				}
			}
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
	}})
	if err != nil {
		t.Fatal(err)
	}
	c := r.Checks[1]
	if r.Passed || !r.Checks[0].Passed || c.Passed || c.Actual != c.Expected || c.Events[2].Count != 2 {
		t.Fatal("expected early delivery to fail despite correct final totals", r)
	}
	if err := ValidateReport(r); err != nil {
		t.Fatal(err)
	}
	r.Passed, r.Checks[1].Passed = true, true
	if ValidateReport(r) == nil {
		t.Fatal("accepted an invalid timeline as passing")
	}
}

func TestIndependentRunsAndCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ready := make(chan Dependencies, 2)
	start := make(chan struct{})
	results := make(chan Report, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			var once sync.Once
			r, err := Run(ctx, Default(), Options{Handler: func(d Dependencies) http.Handler {
				once.Do(func() {
					ready <- d
					select {
					case <-start:
					case <-ctx.Done():
					}
				})
				return reference("dedupe")(d)
			}})
			if err != nil {
				t.Error(err)
			}
			results <- r
		})
	}
	addrs := map[string]bool{}
	for range 2 {
		select {
		case d := <-ready:
			for _, addr := range []string{d.RedisAddr, d.SMTPAddr} {
				if !strings.HasPrefix(addr, "127.0.0.1:") || addrs[addr] {
					t.Fatalf("non-local or shared endpoint: %q", addr)
				}
				addrs[addr] = true
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(start)
	wg.Wait()
	a, b := <-results, <-results
	if !a.Passed || !b.Passed || a.ID == b.ID || a.Fingerprint != b.Fingerprint {
		t.Fatalf("independent results: %+v %+v", a, b)
	}
	for addr := range addrs {
		if c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
			c.Close()
			t.Fatalf("listener survived run: %q", addr)
		}
	}
}

func TestCancelDuringCallback(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	exited := make(chan struct{})
	_, err := Run(ctx, Default(), Options{Handler: func(Dependencies) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cancel()
			<-r.Context().Done()
			close(exited)
		})
	}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel error %v", err)
	}
	select {
	case <-exited:
	case <-time.After(time.Second):
		t.Fatal("handler not cancelled")
	}
}

func TestFailureIsNotAnAcknowledgment(t *testing.T) {
	var calls atomic.Int32
	_, err := Run(t.Context(), Default(), Options{Handler: func(Dependencies) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("Location", "https://redirect.invalid")
			w.WriteHeader(http.StatusTemporaryRedirect)
		})
	}})
	if err == nil || calls.Load() != 1 {
		t.Fatalf("unexpected retry: calls=%d err=%v", calls.Load(), err)
	}
}

func TestRequiresExplicitNativeEngine(t *testing.T) {
	for _, binary := range []string{"redis-server", filepath.Join(t.TempDir(), "absent")} {
		_, err := Run(t.Context(), Default(), Options{RedisBinary: binary})
		if !errors.Is(err, ErrUnverified) {
			t.Fatalf("unexpected verification: %v", err)
		}
	}
	spec := Default()
	spec.Limits.TTL = "1ns"
	if _, err := Run(t.Context(), spec, Options{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected deadline: %v", err)
	}
}

func TestIsolatedNativeRedis(t *testing.T) {
	binary := os.Getenv("MIDBOX_TEST_REDIS_SERVER")
	if binary == "" {
		t.Skip("set MIDBOX_TEST_REDIS_SERVER to the absolute path of a trusted redis-server")
	}
	var sockets []string
	report, err := Run(t.Context(), Default(), Options{RedisBinary: binary, Handler: func(d Dependencies) http.Handler {
		if d.RedisNetwork != "unix" {
			t.Fatalf("unexpected native endpoint %q", d.RedisNetwork)
		}
		sockets = append(sockets, d.RedisAddr)
		return reference("dedupe")(d)
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateReport(report); err != nil {
		t.Fatal(err)
	}
	if !report.Passed || report.Engine != "redis" || report.EngineVersion == "" || len(sockets) != 2 || sockets[0] == sockets[1] {
		t.Fatalf("unexpected native report: %+v", report)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err = Run(ctx, Default(), Options{RedisBinary: binary, Handler: func(d Dependencies) http.Handler {
		sockets = append(sockets, d.RedisAddr)
		cancel()
		return reference("dedupe")(d)
	}})
	if !errors.Is(err, context.Canceled) || len(sockets) != 3 {
		t.Fatalf("native cancellation: %v", err)
	}
	for _, s := range sockets {
		if _, err := os.Stat(filepath.Dir(s)); !os.IsNotExist(err) {
			t.Fatalf("runtime was not cleaned up: %v", err)
		}
	}
}
