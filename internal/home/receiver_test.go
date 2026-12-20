package home

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

const sample = `{"resourceMetrics":[{"resource":{"attributes":[{"key":"token","value":{"stringValue":"private-attribute"}}]},"scopeMetrics":[{"metrics":[{"name":"host.load1","description":"private-description","unit":"1","gauge":{"dataPoints":[{"asDouble":1.75,"timeUnixNano":"9"},{"asInt":"2"}]}}]}]}]}`

func runtimeFixture(t *testing.T) Config {
	t.Helper()
	c, err := LoadConfig("../../docs/home.example.json")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	c.StateDir = filepath.Join(dir, "state")
	if err := os.Mkdir(c.StateDir, 0700); err != nil {
		t.Fatal(err)
	}
	c.WriteTokenFile, c.ReadTokenFile = filepath.Join(dir, "write"), filepath.Join(dir, "read")
	for i, path := range []string{c.WriteTokenFile, c.ReadTokenFile} {
		if err := os.WriteFile(path, []byte(strings.Repeat(string("ab"[i]), 64)+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

func TestHomePolicy(t *testing.T) {
	c := runtimeFixture(t)
	p, err := PlanFor(c)
	if err != nil || p.MaxBuckets != 120 || p.MaxStateBytes != 2<<20 {
		t.Fatal(p, err)
	}
	raw, _ := json.Marshal(p)
	if strings.Contains(string(raw), "TokenFile") || strings.Contains(string(raw), c.StateDir) {
		t.Fatal("plan includes secrets or paths")
	}
	for _, mutate := range []func(*Config){
		func(a *Config) { a.ReadAddr = "0.0.0.0:8000" },
		func(a *Config) { a.IngestAddr = "localhost:9999" },
		func(a *Config) { a.IngestAddr = a.ReadAddr },
		func(a *Config) { a.ReadTokenFile = a.WriteTokenFile },
		func(a *Config) { a.RetentionMinutes = 241 },
		func(a *Config) { a.MaxInflight = 0 },
		func(a *Config) { a.MaxBatchPoints = 999999 },
		func(a *Config) { a.Metrics = append(a.Metrics, a.Metrics[0]) },
		func(a *Config) { a.Source = "secret:\nexample" },
		func(a *Config) { a.WriteTokenFile = filepath.Join(a.StateDir, stagingFile) },
	} {
		copy := c
		mutate(&copy)
		if _, err := PlanFor(copy); err == nil {
			t.Fatal("unsafe policy allowed")
		}
	}
	if _, err := LoadObserver("../../docs/home.example.json"); err == nil {
		t.Fatal("observer accepted a write configuration")
	}
	if _, err := LoadObserver("../../docs/home-observer.example.json"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.WriteTokenFile, []byte(strings.Repeat("b", 64)), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if Serve(ctx, c) == nil {
		t.Fatal("same read and write credential")
	}
	if runtime.GOOS != "windows" {
		if err = os.Chmod(c.ReadTokenFile, 0640); err != nil {
			t.Fatal(err)
		}
		if _, err := token(c.ReadTokenFile); err == nil {
			t.Fatal("group-readable token")
		}
	}
}

func TestGaugeContract(t *testing.T) {
	units := map[string]string{"host.load1": "1"}
	pts, reason := decodePoints([]byte(sample), units, 2)
	if reason != "" || len(pts) != 2 || pts[0].Value != 1.75 || pts[1].Value != 2 {
		t.Fatal(pts, reason)
	}
	for _, bad := range []string{
		sample + "{}", `{"resourceMetrics":[]}`, `{"resourceMetrics":[null]}`,
		strings.Replace(sample, "host.load1", "untrusted", 1), strings.Replace(sample, "gauge", "sum", 1),
		strings.Replace(sample, `"unit":"1"`, `"unit":"s"`, 1),
		strings.Replace(sample, `"asInt":"2"`, `"asInt":"2","asInt":"3"`, 1),
		strings.Replace(sample, `"asInt":"2"`, `"asInt":"2","asDouble":2`, 1),
		strings.Replace(sample, `"asInt":"2"`, `"asInt":"2","flags":1`, 1),
		strings.Replace(sample, `"asInt":"2"`, `"asInt":null`, 1),
		strings.Replace(sample, "1.75", "1e500", 1), strings.Replace(sample, "1.75", "null", 1),
		strings.Replace(sample, "1.75", "1.5e15", 1), strings.Replace(sample, "1.75", `"NaN"`, 1),
	} {
		if got, why := decodePoints([]byte(bad), units, 2); why == "" || len(got) != 0 {
			t.Fatalf("partial batch accepted: %s", bad)
		}
	}
	if _, why := decodePoints([]byte(sample), units, 1); why != "batch" {
		t.Fatal(why)
	}
}

func TestPrivateReceiver(t *testing.T) {
	c := runtimeFixture(t)
	c.MaxBodyBytes = 1024
	c.RequestsPerSecond = 100
	db, err := openStore(c, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	defer db.close()
	s := newReceiver(c, db, "send", "read")
	invoke := func(write bool, method, path, cred, body, enc string, want int) string {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+cred)
		req.Header.Set("Content-Type", "application/json")
		if enc != "" {
			req.Header.Set("Content-Encoding", enc)
		}
		res := httptest.NewRecorder()
		if write {
			s.write(res, req)
		} else {
			s.read(res, req)
		}
		if res.Code != want {
			t.Fatalf("%s %s: %d %s", method, path, res.Code, res.Body)
		}
		return res.Body.String()
	}
	for _, key := range []string{"", "read", "unknown"} {
		invoke(true, "POST", "/v1/metrics", key, sample, "", 401)
	}
	invoke(false, "GET", "/v1/status", "send", "", "", 401)
	invoke(false, "POST", "/v1/metrics", "read", sample, "", 400)
	invoke(true, "POST", "/v1/metrics?url=secret", "send", sample, "", 400)
	invoke(true, "POST", "/v1/metrics", "send", sample, "gzip", 415)
	invoke(true, "POST", "/v1/metrics", "send", strings.Repeat(" ", 1025), "", 413)
	invoke(true, "POST", "/v1/metrics", "send", strings.Replace(sample, "1.75", "null", 1), "", 400)
	for range cap(s.ingest) {
		s.ingest <- struct{}{}
	}
	invoke(true, "POST", "/v1/metrics", "send", sample, "", 503)
	for range cap(s.ingest) {
		<-s.ingest
	}
	invoke(true, "POST", "/v1/metrics", "send", sample, "", 200)
	s.config.RequestsPerSecond = 1
	s.window = time.Now()
	s.requests = 1
	invoke(true, "POST", "/v1/metrics", "send", sample, "", 429)
	if err := db.flush(time.Now()); err != nil {
		t.Fatal(err)
	}
	got := invoke(false, "GET", "/v1/status", "read", "", "", 200)
	var out Status
	if json.Unmarshal([]byte(got), &out) != nil || !validStatus(out, c.Target, time.Now().Unix()) || out.AcceptedRequests != 1 || out.AcceptedPoints != 2 ||
		out.RejectedRequests["auth"] != 3 || out.RejectedRequests["rate"] != 1 || out.RejectedRequests["busy"] != 1 ||
		out.Series[0].Buckets[0].Mean != 1.875 || out.Series[1].LastAcceptedAt != 0 {
		t.Fatal(got)
	}
	chk, err := os.ReadFile(filepath.Join(c.StateDir, "checkpoint.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(got+string(chk), "private-") {
		t.Fatal("retained redacted metadata")
	}
}

func TestHomeEndpoints(t *testing.T) {
	c := runtimeFixture(t)
	for _, addr := range []*string{&c.IngestAddr, &c.ReadAddr} {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		*addr = l.Addr().String()
		_ = l.Close()
	}
	observer := ObserverConfig{1, c.Target, c.ReadAddr, c.ReadTokenFile}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, c) }()
	until := time.Now().Add(6 * time.Second)
	for {
		select {
		case err := <-done:
			t.Fatal("listener exited", err)
		default:
		}
		_, err := Observe(ctx, observer)
		if err == nil {
			break
		}
		if time.Now().After(until) {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	req, _ := http.NewRequestWithContext(ctx, "POST", "http://"+c.IngestAddr+"/v1/metrics", strings.NewReader(sample))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 64))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || string(data) != "{}" {
		t.Fatal(resp.StatusCode, string(data))
	}
	s, err := Observe(ctx, observer)
	if err != nil || s.AcceptedPoints != 2 {
		t.Fatal(s, err)
	}
	observer.Target = "other"
	if _, err := Observe(ctx, observer); err == nil {
		t.Fatal("observer followed wrong target")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("did not stop")
	}
}

func TestObserverNeverFollowsRedirect(t *testing.T) {
	c := runtimeFixture(t)
	trap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("redirect reached another server") }))
	defer trap.Close()
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, trap.URL, 302) }))
	defer src.Close()
	_, err := Observe(t.Context(), ObserverConfig{1, c.Target, src.Listener.Addr().String(), c.ReadTokenFile})
	if err == nil || strings.Contains(fmt.Sprint(err), trap.URL) {
		t.Fatal("untrusted redirect")
	}
}
