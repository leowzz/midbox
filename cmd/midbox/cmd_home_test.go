package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leo/midbox/internal/home"
)

func invokeHomeCLI(t *testing.T, code int, input string, args ...string) string {
	t.Helper()
	var out, stderr bytes.Buffer
	got := runCLI(args, ioStreams{in: strings.NewReader(input), out: &out, err: &stderr})
	if got != code || (got == 0 && stderr.Len() != 0) || (got != 0 && (stderr.Len() == 0 || out.Len() != 0)) {
		t.Fatalf("unexpected code %d (want %d), stdout=%s stderr=%s", got, code, out.String(), stderr.String())
	}
	for _, s := range []string{"private-path", strings.Repeat("b", 64), "never-echo-this"} {
		if strings.Contains(out.String()+stderr.String(), s) {
			t.Fatal("a path, credential or caller argument escaped into output")
		}
	}
	if got != 0 {
		return stderr.String()
	}
	return out.String()
}

func writeHomeDocument(t *testing.T, file string, v any) {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestHomePlanOfflineAndIsolated(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "private-path.json")
	c := home.Config{
		Version: 1, Target: "telemetry", Owner: "operator", Source: "sample-host",
		IngestAddr: "127.0.0.1:18001", ReadAddr: "127.0.0.1:18002",
		WriteTokenFile: "private-path-write", ReadTokenFile: "private-path-read", StateDir: "private-path-state",
		RetentionMinutes: 20, MaxBodyBytes: 4096, MaxBatchPoints: 8, MaxInflight: 2,
		RequestsPerSecond: 2, CheckpointSeconds: 15,
		Metrics: []home.Metric{{Name: "host.load", Unit: "1"}},
	}
	writeHomeDocument(t, file, c)
	raw := invokeHomeCLI(t, 0, "", "home", "plan", "--json", "--config", file)
	var p home.Plan
	if json.Unmarshal([]byte(raw), &p) != nil || p.Target != c.Target || p.MaxBuckets == 0 || len(p.ExternalChecks) == 0 || p.Recovery == "" || p.DataLoss == "" {
		t.Fatalf("incomplete plan: %s", raw)
	}
	if text := invokeHomeCLI(t, 0, "", "home", "plan", "--config", file); !strings.Contains(text, "Offline plan only") || !strings.Contains(text, "host.load") {
		t.Fatal(text)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
		t.Fatalf("offline planning created state: %v %v", entries, err)
	}
	// Missing credentials prevent the foreground server from launching.
	invokeHomeCLI(t, 1, "", "home", "serve", "--config", file)
	for _, args := range [][]string{
		{"home"}, {"home", "plan"}, {"home", "status", "--observer", file, "--json"},
		{"home", "serve", "--config", file, "--json"}, {"home", "plan", "--config", file, "--config", file},
		{"home", "serve", "--config", file, "--addr", "0.0.0.0:1234"},
		{"home", "status", "--config", file}, {"home", "plan", "--config", file, "--pid", "1"},
		{"123", "home", "plan", "--config", file}, {"mcp", "--home-observer", file},
		{"mcp", "--home-observer="}, {"mcp", "--home-observer", file, "--home-observer", file},
	} {
		invokeHomeCLI(t, 2, "", args...)
	}
	if isMidboxServerArgs([]string{"home", "serve", "--config", file}) {
		t.Fatal("development instance discovery matched the standalone receiver")
	}
	for _, args := range [][]string{{"home", "--help"}, {"help", "home"}, {"home", "serve", "--help"}, {"describe", "home"}, {"describe", "home", "--json"}} {
		text := invokeHomeCLI(t, 0, "", args...)
		if !strings.Contains(text, "midbox home plan") || !strings.Contains(text, "midbox_home_status") {
			t.Fatalf("missing discovery metadata: %s", text)
		}
	}
	if text := invokeHomeCLI(t, 0, "", "describe", "--json"); !strings.Contains(text, "midbox describe home") {
		t.Fatal("home is missing from top-level command discovery")
	}
}

func TestHomeObserverCLIAndMCP(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "private-path.json")
	token := strings.Repeat("b", 64)
	if err := os.WriteFile(filepath.Join(dir, "private-path-token"), []byte(token+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodGet || r.URL.RequestURI() != "/v1/status" || r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("unexpected read request")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		now := time.Now().Unix()
		minute := now / 60 * 60
		st := home.Status{
			Version: 1, Target: "telemetry", Owner: "operator", Source: "sample-host",
			StartedAt: now - 120, SampledAt: now, LastAcceptedAt: now,
			RetentionMinutes: 20, MaxBodyBytes: 4096, MaxBatchPoints: 8, MaxInflight: 2,
			RequestsPerSecond: 2, CheckpointSeconds: 15, CheckpointMaxBytes: 1 << 20,
			StorageHealthy: false, CheckpointFailures: 1, AcceptedRequests: 2, AcceptedPoints: 2,
			RejectedRequests: map[string]uint64{"auth": 1, "busy": 0, "rate": 0, "body": 0, "format": 0, "policy": 0, "batch": 0},
			Series: []home.Series{
				{Name: "host.load", Unit: "1", LastAcceptedAt: now, Buckets: []home.Bucket{
					{Minute: minute - 60, Count: 1, Min: 2, Max: 2, Last: 2, Mean: 2},
					{Minute: minute, Count: 1, Min: 3, Max: 3, Last: 3, Mean: 3},
				}},
				{Name: "host.available", Unit: "By", Buckets: []home.Bucket{}},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(st); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	cfg := home.ObserverConfig{Version: 1, Target: "telemetry", ReadAddr: server.Listener.Addr().String(), ReadTokenFile: "private-path-token"}
	writeHomeDocument(t, file, cfg)
	text := invokeHomeCLI(t, 0, "", "home", "status", "--observer", file)
	if !strings.Contains(text, "Storage ready: false") || !strings.Contains(text, "host.available [By] last accepted none") {
		t.Fatalf("misleading health status: %s", text)
	}
	raw := invokeHomeCLI(t, 0, "", "home", "status", "--observer", file, "--json")
	var st home.Status
	if json.Unmarshal([]byte(raw), &st) != nil || len(st.Series) != 2 || len(st.Series[0].Buckets) != 2 || st.StorageHealthy {
		t.Fatalf("missing full status: %s", raw)
	}

	const list = `{"jsonrpc":"2.0","id":2,"method":"tools/list"}
`
	const read = `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"midbox_home_status","arguments":{}}}
`
	for _, args := range [][]string{{"mcp"}, {"mcp", "--allow-run"}} {
		reply := invokeHomeCLI(t, 0, mcpHandshake+list+read, args...)
		if strings.Contains(reply, "midbox_home_status") || !strings.Contains(reply, "-32602") {
			t.Fatalf("unbound session exposed telemetry: %s", reply)
		}
	}
	const denied = `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"midbox_home_status","arguments":{"target":"never-echo-this"}}}
{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"midbox_home_status","arguments":{"strategy":"always"}}}
{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"midbox_run","arguments":{}}}
`
	reply := invokeHomeCLI(t, 0, mcpHandshake+list+read+denied, "mcp", "--home-observer", file)
	lines := strings.Split(strings.TrimSpace(reply), "\n")
	if len(lines) != 6 || strings.Count(reply, "-32602") != 3 || calls.Load() != 3 {
		t.Fatalf("unexpected MCP requests (%d) or replies: %s", calls.Load(), reply)
	}
	var tools, result testMCPReply
	if json.Unmarshal([]byte(lines[1]), &tools) != nil || len(tools.Result.Tools) != 2 || tools.Result.Tools[1].Name != "midbox_home_status" || !tools.Result.Tools[1].Annotations["readOnlyHint"] {
		t.Fatalf("unexpected tools: %s", lines[1])
	}
	if json.Unmarshal([]byte(lines[2]), &result) != nil || result.Result.IsError || json.Unmarshal(result.Result.Data, &st) != nil || len(st.Series) != 2 || len(st.Series[0].Buckets) != 1 || st.Series[0].Buckets[0].Last != 3 || len(st.Series[1].Buckets) != 0 {
		t.Fatalf("unexpected MCP projection: %s", lines[2])
	}

	cfg.Target = "wrong"
	writeHomeDocument(t, file, cfg)
	errJSON := invokeHomeCLI(t, 1, "", "home", "status", "--observer", file, "--json")
	if !json.Valid([]byte(errJSON)) || strings.Contains(errJSON, "host.load") {
		t.Fatal("status failure was not a safe JSON error")
	}
	if out := invokeHomeCLI(t, 0, mcpHandshake+read, "mcp", "--home-observer", file); !strings.Contains(out, `"isError":true`) || strings.Contains(out, "host.load") {
		t.Fatalf("cross-target status leak: %s", out)
	}
}
