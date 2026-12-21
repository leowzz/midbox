package replay

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestReplayProxyRecordReplayAndRedaction(t *testing.T) {
	var upstreamCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Set-Cookie", "sid=supersecret")
		_, _ = w.Write([]byte(`{"ok":true,"echo":` + string(body) + `}`))
	}))
	defer upstream.Close()

	cassetteDir := t.TempDir()
	recSrv, err := NewServer(Config{UpstreamURL: upstream.URL, CassetteDir: cassetteDir, Mode: ModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewServer(recSrv)
	defer proxy.Close()

	send := func(body string) (*http.Response, string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, proxy.URL+"/v1/chat?b=2&a=1", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer top-secret-token")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, string(b)
	}

	// First call misses and hits upstream; second call with differently formatted JSON hits cassette!
	r1, b1 := send(`{"msg": "hello", "n": 1}`)
	r2, b2 := send(`{"n":1,"msg":"hello"}`)
	if r1.StatusCode != 200 || r2.StatusCode != 200 || b1 != b2 {
		t.Fatalf("unexpected responses: (%d %s) vs (%d %s)", r1.StatusCode, b1, r2.StatusCode, b2)
	}
	if upstreamCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 upstream call, got %d", upstreamCalls.Load())
	}

	// Verify Authorization and Set-Cookie were redacted on disk.
	entries, _ := os.ReadDir(cassetteDir)
	if len(entries) != 1 {
		t.Fatalf("expected 1 cassette file, got %d", len(entries))
	}
	raw, _ := os.ReadFile(filepath.Join(cassetteDir, entries[0].Name()))
	if strings.Contains(string(raw), "top-secret-token") || strings.Contains(string(raw), "supersecret") {
		t.Fatalf("expected secrets redacted in cassette: %s", string(raw))
	}

	// Pure replay mode serves hit offline and returns 502 on miss.
	repSrv, err := NewServer(Config{CassetteDir: cassetteDir, Mode: ModeReplay})
	if err != nil {
		t.Fatal(err)
	}
	repHTTP := httptest.NewServer(repSrv)
	defer repHTTP.Close()
	missResp, err := http.Post(repHTTP.URL+"/v1/unknown", "application/json", bytes.NewBufferString(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = missResp.Body.Close()
	if missResp.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 on replay miss, got %d", missResp.StatusCode)
	}

	// Check diagnostics endpoint.
	statsResp, err := http.Get(proxy.URL + "/_midbox_proxy/stats")
	if err != nil {
		t.Fatal(err)
	}
	var stats map[string]any
	_ = json.NewDecoder(statsResp.Body).Decode(&stats)
	_ = statsResp.Body.Close()
	if stats["hits"] != float64(1) || stats["recorded"] != float64(1) {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}
