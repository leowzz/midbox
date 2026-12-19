package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

var (
	midboxTestBinDir  string
	midboxTestBinOnce sync.Once
	midboxTestBinPath string
	midboxTestBinErr  error
)

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "midbox-cli-test-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create cli test temp dir: %v\n", err)
		os.Exit(1)
	}
	midboxTestBinDir = dir
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func buildMidboxTestBin(t *testing.T) string {
	t.Helper()
	midboxTestBinOnce.Do(func() {
		binName := "midbox"
		if runtime.GOOS == "windows" {
			binName = "midbox.exe"
		}
		binPath := filepath.Join(midboxTestBinDir, binName)
		buildCmd := exec.Command("go", "build", "-o", binPath, ".")
		if out, err := buildCmd.CombinedOutput(); err != nil {
			midboxTestBinErr = fmt.Errorf("go build midbox failed: %v\n%s", err, string(out))
			return
		}
		midboxTestBinPath = binPath
	})
	if midboxTestBinErr != nil {
		t.Fatal(midboxTestBinErr)
	}
	return midboxTestBinPath
}

func TestParseInterspersedFlags(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	ns := fs.String("ns", "", "")
	jsonOut := fs.Bool("json", false, "")
	var sets stringSliceFlag
	fs.Var(&sets, "set", "")

	pos, err := parseInterspersedFlags(fs, []string{"redis", "--ns", "dev", "smtp", "--json", "--set", "a=1", "--set=b=2", "--", "--literal"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if *ns != "dev" {
		t.Fatalf("expected ns=dev, got %q", *ns)
	}
	if !*jsonOut {
		t.Fatalf("expected json=true")
	}
	if len(sets) != 2 || sets[0] != "a=1" || sets[1] != "b=2" {
		t.Fatalf("unexpected sets: %#v", sets)
	}
	wantPos := []string{"redis", "smtp", "--literal"}
	if strings.Join(pos, ",") != strings.Join(wantPos, ",") {
		t.Fatalf("expected pos=%v, got %v", wantPos, pos)
	}
}

func TestResolveConsoleAddrAndNS(t *testing.T) {
	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "midbox.json")
	if err := os.WriteFile(cfgPath, []byte(`{"console_addr":"127.0.0.1:9091","data_dir":"./data"}`), 0o644); err != nil {
		t.Fatal(err)
	}

	t.Setenv("MIDBOX_ADDR", "")
	t.Setenv("MIDBOX_CONFIG", "")
	t.Setenv("MIDBOX_NS", "")

	// 1. Flag takes highest priority.
	base, disp := resolveConsoleAddr("http://0.0.0.0:18080/", cfgPath)
	if base != "http://127.0.0.1:18080" || disp != "127.0.0.1:18080" {
		t.Fatalf("flag priority mismatch: base=%q disp=%q", base, disp)
	}

	// 2. MIDBOX_ADDR env beats config file.
	t.Setenv("MIDBOX_ADDR", ":19090")
	base, disp = resolveConsoleAddr("", cfgPath)
	if base != "http://127.0.0.1:19090" || disp != "127.0.0.1:19090" {
		t.Fatalf("env priority mismatch: base=%q disp=%q", base, disp)
	}

	// 3. Config file console_addr beats default.
	t.Setenv("MIDBOX_ADDR", "")
	base, disp = resolveConsoleAddr("", cfgPath)
	if base != "http://127.0.0.1:9091" || disp != "127.0.0.1:9091" {
		t.Fatalf("config priority mismatch: base=%q disp=%q", base, disp)
	}

	// 4. Default when config missing.
	base, disp = resolveConsoleAddr("", filepath.Join(tmp, "missing.json"))
	if base != "http://127.0.0.1:20480" || disp != "127.0.0.1:20480" {
		t.Fatalf("default mismatch: base=%q disp=%q", base, disp)
	}

	// Namespace resolution: --ns > --project > MIDBOX_NS.
	t.Setenv("MIDBOX_NS", "from-env")
	cf := commonClientFlags{}
	if got := cf.resolveNS(); got != "from-env" {
		t.Fatalf("expected from-env, got %q", got)
	}
	cf.project = "from-project"
	if got := cf.resolveNS(); got != "from-project" {
		t.Fatalf("expected from-project, got %q", got)
	}
	cf.ns = "from-ns"
	if got := cf.resolveNS(); got != "from-ns" {
		t.Fatalf("expected from-ns, got %q", got)
	}
}

func TestParseParamAndCoerceOptions(t *testing.T) {
	cases := []struct {
		raw  string
		want any
	}{
		{"true", true},
		{"false", false},
		{"null", nil},
		{"42", int64(42)},
		{"3.5", float64(3.5)},
		{"007123", "007123"}, // leading zero preserved as string (e.g. OTP)
		{`"123"`, "123"},     // explicitly quoted string
		{"hello", "hello"},
	}
	for _, tc := range cases {
		got := parseParamValue(tc.raw)
		if got != tc.want {
			t.Fatalf("parseParamValue(%q) = %#v (%T), want %#v (%T)", tc.raw, got, got, tc.want, tc.want)
		}
	}

	if obj, ok := parseParamValue(`{"a":1}`).(map[string]any); !ok || obj["a"] != float64(1) {
		t.Fatalf("expected JSON object, got %#v", parseParamValue(`{"a":1}`))
	}

	specs := map[string]core.OptionSpec{
		"aof":       {Key: "aof", Type: "bool"},
		"databases": {Key: "databases", Type: "int"},
		"fsync":     {Key: "fsync", Type: "select", Choices: []string{"everysec", "always", "no"}},
		"password":  {Key: "password", Type: "string"},
	}
	if v, err := coerceOptionValue("aof", "false", specs); err != nil || v != false {
		t.Fatalf("coerce bool failed: %v %v", v, err)
	}
	if v, err := coerceOptionValue("databases", "32", specs); err != nil || v != 32 {
		t.Fatalf("coerce int failed: %v %v", v, err)
	}
	if _, err := coerceOptionValue("databases", "notint", specs); err == nil {
		t.Fatalf("expected error for invalid int")
	}
	if _, err := coerceOptionValue("fsync", "invalid", specs); err == nil {
		t.Fatalf("expected error for invalid select choice")
	}
	if v, err := coerceOptionValue("password", "12345", specs); err != nil || v != "12345" {
		t.Fatalf("string option must stay string: %#v %v", v, err)
	}
}

func TestEnvFormattingAndAllServices(t *testing.T) {
	services := []core.ServiceSnapshot{
		{Meta: core.ServiceMeta{Type: "redis", DefaultPort: 6379}, Host: "0.0.0.0", Port: 6379, State: core.StateRunning, Options: map[string]any{"password": "p'a$s"}},
		{Meta: core.ServiceMeta{Type: "s3", DefaultPort: 9000}, Host: "127.0.0.1", Port: 9000, State: core.StateRunning, Options: map[string]any{"access_key": "ak", "secret_key": "sk", "region": "ap-east-1"}},
		{Meta: core.ServiceMeta{Type: "kafka", DefaultPort: 9092}, Host: "127.0.0.1", Port: 9092, State: core.StateRunning},
		{Meta: core.ServiceMeta{Type: "es", DefaultPort: 9200}, Host: "127.0.0.1", Port: 9200, State: core.StateRunning},
		{Meta: core.ServiceMeta{Type: "mongo", DefaultPort: 27017}, Host: "127.0.0.1", Port: 27017, State: core.StateRunning, Options: map[string]any{"default_db": "app"}},
		{Meta: core.ServiceMeta{Type: "mqtt", DefaultPort: 1883}, Host: "127.0.0.1", Port: 1883, State: core.StateRunning, Options: map[string]any{"username": "u", "password": "p"}},
		{Meta: core.ServiceMeta{Type: "smtp", DefaultPort: 1025}, Host: "127.0.0.1", Port: 1025, State: core.StateRunning},
		{Meta: core.ServiceMeta{Type: "webhook", DefaultPort: 9789}, Host: "127.0.0.1", Port: 9789, State: core.StateRunning},
		{Meta: core.ServiceMeta{Type: "rabbitmq", DefaultPort: 5672}, Host: "127.0.0.1", Port: 5672, State: core.StateRunning, Options: map[string]any{"username": "guest", "password": "guest", "vhost": "/"}},
		{Meta: core.ServiceMeta{Type: "nats", DefaultPort: 4222}, Host: "127.0.0.1", Port: 4222, State: core.StateRunning, Options: map[string]any{"auth_token": "tok123"}},
		{Meta: core.ServiceMeta{Type: "otlp", DefaultPort: 4318}, Host: "127.0.0.1", Port: 4318, State: core.StateRunning},
	}

	entries := buildEnvEntries("http://127.0.0.1:8080", services, nil, false)
	kv := make(map[string]string, len(entries))
	for _, e := range entries {
		kv[e.Key] = e.Value
	}

	checks := map[string]string{
		"MIDBOX_CONSOLE_URL":          "http://127.0.0.1:8080",
		"REDIS_URL":                   "redis://127.0.0.1:6379/0",
		"REDIS_HOST":                  "127.0.0.1",
		"REDIS_PORT":                  "6379",
		"S3_ENDPOINT":                 "http://127.0.0.1:9000",
		"AWS_ENDPOINT_URL":            "http://127.0.0.1:9000",
		"AWS_ACCESS_KEY_ID":           "ak",
		"AWS_SECRET_ACCESS_KEY":       "sk",
		"AWS_REGION":                  "ap-east-1",
		"KAFKA_BROKERS":               "127.0.0.1:9092",
		"ELASTICSEARCH_URL":           "http://127.0.0.1:9200",
		"MONGODB_URI":                 "mongodb://127.0.0.1:27017/app",
		"MQTT_URL":                    "mqtt://127.0.0.1:1883",
		"MQTT_WS_URL":                 "ws://127.0.0.1:1883/mqtt",
		"SMTP_HOST":                   "127.0.0.1",
		"SMTP_PORT":                   "1025",
		"SMTP_URL":                    "smtp://127.0.0.1:1025",
		"WEBHOOK_HOST":                "127.0.0.1",
		"WEBHOOK_PORT":                "9789",
		"WEBHOOK_URL":                 "http://127.0.0.1:9789",
		"AMQP_URL":                    "amqp://127.0.0.1:5672/",
		"RABBITMQ_URL":                "amqp://127.0.0.1:5672/",
		"NATS_URL":                    "nats://127.0.0.1:4222",
		"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:4318",
		"OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
	}
	for k, want := range checks {
		if kv[k] != want {
			t.Fatalf("env %s = %q, want %q", k, kv[k], want)
		}
	}

	// Shell single-quote escaping test (including single quotes, $, backticks, newlines).
	quoted := shellSingleQuote("a'b$c`d\ne")
	if quoted != "'a'\\''b$c`d\ne'" {
		t.Fatalf("shellSingleQuote got %q", quoted)
	}

	// RabbitMQ vhost escaping (no credentials embedded in dev mode).
	vhostCases := []struct {
		vhost string
		want  string
	}{
		{"/", "amqp://127.0.0.1:5672/"},
		{"app", "amqp://127.0.0.1:5672/app"},
		{"/app", "amqp://127.0.0.1:5672/%2Fapp"},
		{"team/app", "amqp://127.0.0.1:5672/team%2Fapp"},
	}
	for _, tc := range vhostCases {
		vars := buildServiceEnvVars(core.ServiceSnapshot{
			Meta:  core.ServiceMeta{Type: "rabbitmq", DefaultPort: 5672},
			Host:  "127.0.0.1",
			Port:  5672,
			State: core.StateRunning,
			Options: map[string]any{
				"vhost": tc.vhost,
			},
		})
		if len(vars) != 2 || vars[0].Value != tc.want || vars[1].Value != tc.want {
			t.Fatalf("rabbitmq vhost=%q got %+v, want %q", tc.vhost, vars, tc.want)
		}
	}
}

func TestWantsJSONAndDescribeParams(t *testing.T) {
	if !wantsJSON("env", []string{"--format=JSON"}) {
		t.Fatalf("expected --format=JSON to enable JSON error output")
	}
	if wantsJSON("redis", []string{"SET", "k", "--json"}) {
		t.Fatalf("redis positional arg --json must not enable CLI JSON mode")
	}
	if !wantsJSON("redis", []string{"--db", "1", "--json", "GET", "k"}) {
		t.Fatalf("leading --json on redis must enable CLI JSON mode")
	}

	desc := buildFullDescription()
	findAction := func(svc, act string) []string {
		for _, s := range desc.Services {
			if s.Type != svc {
				continue
			}
			for _, a := range s.InspectActions {
				if a.Action == act {
					return a.Params
				}
			}
		}
		return nil
	}
	checks := map[[2]string]string{
		{"s3", "put_object"}:             "body",
		{"s3", "presign"}:                "expires_seconds",
		{"kafka", "group_offsets"}:       "group_id",
		{"kafka", "reset_offset"}:        "mode",
		{"mongo", "insert_doc"}:          "document",
		{"mqtt", "messages"}:             "topic_filter",
		{"mqtt", "retained"}:             "filter",
		{"rabbitmq", "declare_exchange"}: "type",
		{"rabbitmq", "peek"}:             "limit",
	}
	for k, wantParam := range checks {
		params := findAction(k[0], k[1])
		found := false
		for _, p := range params {
			if p == wantParam {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("describe %s.%s params=%v missing %q", k[0], k[1], params, wantParam)
		}
	}
}

func TestDownRefusesToKillUnrelatedRecycledPID(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses POSIX sleep binary")
	}
	sleepCmd := exec.Command("sleep", "30")
	if err := sleepCmd.Start(); err != nil {
		t.Fatalf("start sleep: %v", err)
	}
	t.Cleanup(func() {
		_ = sleepCmd.Process.Kill()
		_ = sleepCmd.Wait()
	})

	pidFile := filepath.Join(t.TempDir(), "midbox.pid")
	if err := writePIDFileAtomic(pidFile, pidMetadata{
		PID:       sleepCmd.Process.Pid,
		Addr:      "127.0.0.1:8080",
		Exe:       "/nonexistent/path/to/midbox",
		StartedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	var out, errBuf bytes.Buffer
	code := runCLI([]string{"down", "--pid-file", pidFile, "--json"}, ioStreams{
		in:  strings.NewReader(""),
		out: &out,
		err: &errBuf,
	})
	if code != exitOK {
		t.Fatalf("expected exit 0 for stale recycled PID, got %d err=%s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), `"stale_pid_removed": true`) || !strings.Contains(out.String(), `"stopped": false`) {
		t.Fatalf("unexpected down output: %s", out.String())
	}
	if !processAlive(sleepCmd.Process.Pid) {
		t.Fatalf("down must NOT kill unrelated recycled PID %d", sleepCmd.Process.Pid)
	}
	if _, err := os.Stat(pidFile); !os.IsNotExist(err) {
		t.Fatalf("expected stale pid file to be removed")
	}
}

func TestOfflineCommandsAndErrors(t *testing.T) {
	run := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		code := runCLI(args, ioStreams{in: strings.NewReader(""), out: &out, err: &errBuf})
		return code, out.String(), errBuf.String()
	}

	// bare invocation prints Docker-style root help and exits 0 (does not start server)
	code, out, errOut := run()
	if code != exitOK || errOut != "" || !strings.Contains(out, "Common Commands:") || !strings.Contains(out, "midbox serve") {
		t.Fatalf("bare invocation failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// help <subcommand> prints subcommand help
	code, out, errOut = run("help", "serve")
	if code != exitOK || errOut != "" || !strings.Contains(out, "Usage: midbox serve") {
		t.Fatalf("help serve failed: code=%d out=%q err=%q", code, out, errOut)
	}
	code, _, _ = run("help", "nonexistent-cmd")
	if code != exitUsage {
		t.Fatalf("expected exit 2 for help unknown command, got %d", code)
	}

	// version
	code, out, _ = run("version")
	if code != exitOK || !strings.Contains(out, "midbox v") {
		t.Fatalf("version failed: code=%d out=%q", code, out)
	}
	code, out, _ = run("-v")
	if code != exitOK || !strings.Contains(out, "midbox v") {
		t.Fatalf("-v failed: code=%d out=%q", code, out)
	}

	// list --json
	code, out, errOut = run("list", "--json")
	if code != exitOK {
		t.Fatalf("list --json failed: code=%d err=%q", code, errOut)
	}
	var metas []core.ServiceMeta
	if err := json.Unmarshal([]byte(out), &metas); err != nil || len(metas) < 10 {
		t.Fatalf("invalid list --json: err=%v len=%d", err, len(metas))
	}

	// describe --json
	code, out, errOut = run("describe", "--json")
	if code != exitOK {
		t.Fatalf("describe --json failed: code=%d err=%q", code, errOut)
	}
	var desc fullDescription
	if err := json.Unmarshal([]byte(out), &desc); err != nil {
		t.Fatalf("decode describe --json: %v", err)
	}
	if len(desc.Commands) < 15 || len(desc.Services) < 10 {
		t.Fatalf("describe incomplete: commands=%d services=%d", len(desc.Commands), len(desc.Services))
	}

	// describe smtp --json
	code, out, errOut = run("describe", "smtp", "--json")
	if code != exitOK || !strings.Contains(out, `"send_test"`) {
		t.Fatalf("describe smtp --json failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// describe webhook --json
	code, out, errOut = run("describe", "webhook", "--json")
	if code != exitOK || !strings.Contains(out, `"verify_signature"`) || !strings.Contains(out, `"WEBHOOK_URL"`) {
		t.Fatalf("describe webhook --json failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// Usage error with --json emits JSON to stderr and exits 2.
	code, out, errOut = run("describe", "nonexistent", "--json")
	if code != exitUsage || out != "" {
		t.Fatalf("expected exit 2 and empty stdout, got code=%d out=%q err=%q", code, out, errOut)
	}
	var errJSON map[string]string
	if err := json.Unmarshal([]byte(errOut), &errJSON); err != nil || errJSON["error"] == "" {
		t.Fatalf("expected JSON error on stderr, got %q", errOut)
	}

	// Unknown top-level command exits 2.
	code, _, _ = run("definitely-not-a-command")
	if code != exitUsage {
		t.Fatalf("expected exit 2 for unknown command, got %d", code)
	}
}

func TestFormatRedisInline(t *testing.T) {
	got := formatRedisInline([]string{"SET", "my:key", "hello world", "EX", "60"})
	want := `SET my:key "hello world" EX 60`
	if got != want {
		t.Fatalf("formatRedisInline = %q, want %q", got, want)
	}
	got = formatRedisInline([]string{"ZRANGE", "lb", "0", "-1"})
	if got != "ZRANGE lb 0 -1" {
		t.Fatalf("formatRedisInline negative arg = %q", got)
	}
}

func allocFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("alloc free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func TestEndToEndCLIDaemonWorkflow(t *testing.T) {
	tmp := t.TempDir()
	binPath := buildMidboxTestBin(t)

	consolePort := allocFreePort(t)
	redisPort1 := allocFreePort(t)
	redisPort2 := allocFreePort(t)
	smtpPort := allocFreePort(t)
	otlpPort := allocFreePort(t)

	consoleAddr := net.JoinHostPort("127.0.0.1", itoa(consolePort))
	cfgPath := filepath.Join(tmp, "midbox.json")
	dataDir := filepath.Join(tmp, "data")
	nsDir := filepath.Join(tmp, "namespaces")
	pidFile := filepath.Join(dataDir, "midbox.pid")
	logFile := filepath.Join(dataDir, "midbox.log")

	if err := os.MkdirAll(nsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	rootJSON := map[string]any{
		"console_addr":   consoleAddr,
		"data_dir":       dataDir,
		"namespaces_dir": nsDir,
		"active_project": "default",
	}
	rawRoot, _ := json.MarshalIndent(rootJSON, "", "  ")
	if err := os.WriteFile(cfgPath, rawRoot, 0o644); err != nil {
		t.Fatal(err)
	}

	// Pre-assign ephemeral ports in default namespace so E2E never touches standard ports.
	defaultNS := map[string]any{
		"name":        "default",
		"description": "E2E test namespace",
		"services": map[string]any{
			"redis": map[string]any{"enabled": false, "host": "127.0.0.1", "port": redisPort1, "options": map[string]any{"aof": true, "fsync": "no", "databases": 16, "password": ""}},
			"smtp":  map[string]any{"enabled": false, "host": "127.0.0.1", "port": smtpPort, "options": map[string]any{"persist": true}},
			"otlp":  map[string]any{"enabled": false, "host": "127.0.0.1", "port": otlpPort, "options": map[string]any{"self_monitor": false, "persist": false}},
		},
	}
	rawNS, _ := json.MarshalIndent(defaultNS, "", "  ")
	if err := os.WriteFile(filepath.Join(nsDir, "default.json"), rawNS, 0o644); err != nil {
		t.Fatal(err)
	}

	runBin := func(stdin string, args ...string) (int, string, string) {
		cmd := exec.Command(binPath, args...)
		cmd.Env = append(os.Environ(),
			"MIDBOX_ADDR="+consoleAddr,
			"MIDBOX_CONFIG="+cfgPath,
			"MIDBOX_REGISTRY_DIR="+filepath.Join(tmp, "registry"),
		)
		if stdin != "" {
			cmd.Stdin = strings.NewReader(stdin)
		}
		var outBuf, errBuf bytes.Buffer
		cmd.Stdout = &outBuf
		cmd.Stderr = &errBuf
		err := cmd.Run()
		code := 0
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				code = ee.ExitCode()
			} else {
				t.Fatalf("exec failed: %v", err)
			}
		}
		return code, outBuf.String(), errBuf.String()
	}

	mustRun := func(args ...string) string {
		t.Helper()
		code, out, errOut := runBin("", args...)
		if code != 0 {
			t.Fatalf("command %v exited %d\nstdout:\n%s\nstderr:\n%s", args, code, out, errOut)
		}
		return out
	}

	// Ensure daemon is always cleaned up even if an assertion fails mid-test.
	t.Cleanup(func() {
		_, _, _ = runBin("", "down", "--pid-file", pidFile, "--timeout", "5s", "--force")
		if meta, err := readPIDFile(pidFile); err == nil && processAlive(meta.PID) {
			_ = signalForceKill(meta.PID)
		}
	})

	// 1. Start background daemon (`midbox up --no-autostart --json`).
	upOut := mustRun("up", "--config", cfgPath, "--data", dataDir, "--addr", consoleAddr, "--no-autostart", "--wait", "10s", "--log-file", logFile, "--pid-file", pidFile, "--json")
	var upRes upResult
	if err := json.Unmarshal([]byte(upOut), &upRes); err != nil {
		t.Fatalf("decode up json: %v\n%s", err, upOut)
	}
	if upRes.AlreadyRunning || upRes.PID <= 0 || upRes.ActiveProject != "default" {
		t.Fatalf("unexpected up result: %+v", upRes)
	}

	// 2. Idempotent `up` when already running + `--enable redis`.
	upAgainOut := mustRun("up", "--config", cfgPath, "--data", dataDir, "--addr", consoleAddr, "--enable", "redis", "--pid-file", pidFile, "--json")
	var upAgain upResult
	if err := json.Unmarshal([]byte(upAgainOut), &upAgain); err != nil {
		t.Fatalf("decode second up json: %v\n%s", err, upAgainOut)
	}
	if !upAgain.AlreadyRunning {
		t.Fatalf("expected already_running=true on second up")
	}

	// 3. Health check (`--wait` + `--services`).
	healthOut := mustRun("health", "--wait", "5s", "--services", "redis", "--json")
	if !strings.Contains(healthOut, `"status": "ok"`) || !strings.Contains(healthOut, `"redis": "running"`) {
		t.Fatalf("unexpected health output: %s", healthOut)
	}
	// Health fails with exit 1 when requesting stopped service.
	code, _, errOut := runBin("", "health", "--services", "smtp", "--json")
	if code != exitErr || !strings.Contains(errOut, `"error"`) {
		t.Fatalf("expected exit 1 JSON error for stopped smtp, got code=%d err=%q", code, errOut)
	}

	// 4. Status & alias ps.
	statusOut := mustRun("status", "--json")
	if !strings.Contains(statusOut, `"overview"`) || !strings.Contains(statusOut, `"services"`) {
		t.Fatalf("unexpected status json: %s", statusOut)
	}
	psOut := mustRun("ps")
	if !strings.Contains(psOut, "SERVICE") || !strings.Contains(psOut, "redis") {
		t.Fatalf("unexpected ps table: %s", psOut)
	}

	// 5. Namespace create / list / use / delete.
	mustRun("ns", "create", "agent-e2e", "--desc", "Agent E2E", "--json")
	nsListOut := mustRun("ns", "list", "--json")
	if !strings.Contains(nsListOut, `"agent-e2e"`) {
		t.Fatalf("agent-e2e missing from ns list: %s", nsListOut)
	}
	mustRun("ns", "use", "agent-e2e", "--json")
	mustRun("ns", "use", "default", "--json")
	mustRun("ns", "delete", "agent-e2e", "--purge", "--json")

	// 6. Config get & config set (port + databases option).
	cfgGetOut := mustRun("config", "get", "redis", "--json")
	if !strings.Contains(cfgGetOut, `"option_specs"`) {
		t.Fatalf("unexpected config get output: %s", cfgGetOut)
	}
	cfgSetOut := mustRun("config", "set", "redis", "--port", itoa(redisPort2), "--set", "databases=8", "--json")
	if !strings.Contains(cfgSetOut, itoa(redisPort2)) || !strings.Contains(cfgSetOut, `"state": "running"`) {
		t.Fatalf("unexpected config set output: %s", cfgSetOut)
	}

	// 7. Start smtp & otlp, restart all, stop & re-start otlp.
	mustRun("start", "smtp", "otlp", "--json")
	mustRun("restart", "all", "--json")
	mustRun("stop", "otlp", "--json")
	mustRun("start", "otlp", "--json")

	// 8. Seed redis (maps -> demo), smtp & otlp (map -> seed_demo).
	seedOut := mustRun("seed", "redis", "smtp", "otlp", "--json")
	if !strings.Contains(seedOut, `"redis"`) || !strings.Contains(seedOut, `"smtp"`) || !strings.Contains(seedOut, `"otlp"`) {
		t.Fatalf("unexpected seed output: %s", seedOut)
	}

	// 9. Env export / dotenv / json.
	envExport := mustRun("env", "--format", "export")
	if !strings.Contains(envExport, "export MIDBOX_CONSOLE_URL='http://"+consoleAddr+"'") {
		t.Fatalf("missing MIDBOX_CONSOLE_URL in export:\n%s", envExport)
	}
	if !strings.Contains(envExport, "export REDIS_URL='redis://127.0.0.1:"+itoa(redisPort2)+"/0'") {
		t.Fatalf("unexpected REDIS_URL in export:\n%s", envExport)
	}
	if !strings.Contains(envExport, "export SMTP_PORT='"+itoa(smtpPort)+"'") {
		t.Fatalf("missing SMTP_PORT in export:\n%s", envExport)
	}
	if !strings.Contains(envExport, "export OTEL_EXPORTER_OTLP_PROTOCOL='http/protobuf'") {
		t.Fatalf("missing OTLP protocol in export:\n%s", envExport)
	}
	envJSON := mustRun("env", "--format", "json", "--services", "smtp,otlp")
	var envMap map[string]string
	if err := json.Unmarshal([]byte(envJSON), &envMap); err != nil || envMap["SMTP_HOST"] != "127.0.0.1" || envMap["REDIS_HOST"] != "" {
		t.Fatalf("unexpected filtered env json: err=%v map=%v", err, envMap)
	}

	// 10. Universal inspect (with --param and --data - via stdin).
	inspOut := mustRun("inspect", "redis", "keys", "--param", "pattern=app:*")
	if !strings.Contains(inspOut, "app:version") {
		t.Fatalf("expected seeded app:version key in inspect output:\n%s", inspOut)
	}
	code, stdinOut, stdinErr := runBin(`{"limit":2}`, "inspect", "smtp", "messages", "--data", "-")
	if code != 0 || !strings.Contains(stdinOut, `"messages"`) {
		t.Fatalf("inspect --data - failed: code=%d out=%s err=%s", code, stdinOut, stdinErr)
	}

	// 11. Redis shortcut (including spaces and negative index `-1`).
	mustRun("redis", "SET", "cli:hello", "world 123")
	getOut := strings.TrimSpace(mustRun("redis", "GET", "cli:hello"))
	if getOut != "world 123" {
		t.Fatalf("redis GET = %q, want %q", getOut, "world 123")
	}
	zrangeOut := mustRun("redis", "ZRANGE", "leaderboard:latency", "0", "-1")
	if !strings.Contains(zrangeOut, "redis") || !strings.Contains(zrangeOut, "bleve") {
		t.Fatalf("redis ZRANGE 0 -1 failed: %s", zrangeOut)
	}
	// Redis RESP error under --json must exit 1 with {"error":"..."} on stderr and empty stdout.
	code, redisErrOut, redisErrStderr := runBin("", "redis", "--json", "INCR", "cli:hello")
	if code != exitErr || redisErrOut != "" || !strings.Contains(redisErrStderr, `"error"`) {
		t.Fatalf("expected exit 1 JSON error on redis RESP error, got code=%d out=%q stderr=%q", code, redisErrOut, redisErrStderr)
	}

	// Verify spawning a second daemon on a different addr with the same pid-file does NOT clobber Daemon A's PID file.
	consolePort2 := allocFreePort(t)
	consoleAddr2 := net.JoinHostPort("127.0.0.1", itoa(consolePort2))
	cfgPath2 := filepath.Join(tmp, "midbox2.json")
	dataDir2 := filepath.Join(tmp, "data2")
	up2Out := mustRun("up", "--config", cfgPath2, "--data", dataDir2, "--addr", consoleAddr2, "--no-autostart", "--wait", "10s", "--pid-file", pidFile, "--json")
	var up2Res upResult
	if err := json.Unmarshal([]byte(up2Out), &up2Res); err != nil {
		t.Fatalf("decode second daemon up json: %v\n%s", err, up2Out)
	}
	t.Cleanup(func() {
		if up2Res.PID > 0 && processAlive(up2Res.PID) {
			_ = signalStop(up2Res.PID)
			time.Sleep(150 * time.Millisecond)
			if processAlive(up2Res.PID) {
				_ = signalForceKill(up2Res.PID)
			}
		}
	})
	if up2Res.PIDFile != "" {
		t.Fatalf("expected second daemon not to claim existing live pid_file, got %q", up2Res.PIDFile)
	}
	pidAfter2, err := readPIDFile(pidFile)
	if err != nil || pidAfter2.PID != upRes.PID {
		t.Fatalf("Daemon A's pid file was clobbered: got %+v (err=%v), want PID %d", pidAfter2, err, upRes.PID)
	}
	// Also verify alreadyHealthy on consoleAddr2 does NOT adopt Daemon A's PID/log file.
	up2AgainOut := mustRun("up", "--config", cfgPath2, "--data", dataDir2, "--addr", consoleAddr2, "--pid-file", pidFile, "--json")
	var up2Again upResult
	if err := json.Unmarshal([]byte(up2AgainOut), &up2Again); err != nil {
		t.Fatalf("decode up2Again: %v", err)
	}
	if !up2Again.AlreadyRunning || up2Again.PID != 0 || up2Again.PIDFile != "" {
		t.Fatalf("alreadyHealthy on different addr must not adopt Daemon A's PID metadata: %+v", up2Again)
	}
	// Stop Daemon B cleanly right away.
	_ = signalStop(up2Res.PID)

	// 12. Mail shortcut: clear -> send -> otp -> otp --json -> list -> get.
	mustRun("mail", "clear", "--json")
	mustRun("mail", "send", "--from", "auth@midbox.local", "--to", "agent@acme.dev", "--subject", "Sign-in Code", "--text", "Your verification code is 739102")
	otpCode := strings.TrimSpace(mustRun("mail", "otp"))
	if otpCode != "739102" {
		t.Fatalf("mail otp = %q, want 739102", otpCode)
	}
	otpJSONOut := mustRun("mail", "otp", "--to", "agent@acme.dev", "--json")
	var otpObj struct {
		OTP       string `json:"otp"`
		MessageID string `json:"message_id"`
	}
	if err := json.Unmarshal([]byte(otpJSONOut), &otpObj); err != nil || otpObj.OTP != "739102" || otpObj.MessageID == "" {
		t.Fatalf("unexpected mail otp --json: %s", otpJSONOut)
	}
	mailGetOut := mustRun("mail", "get", otpObj.MessageID)
	if !strings.Contains(mailGetOut, "739102") {
		t.Fatalf("mail get missing body: %s", mailGetOut)
	}

	// 13. OTLP shortcut: summary -> traces -> trace <id> -> metrics -> logs -> clear.
	otlpSum := mustRun("otlp", "summary", "--json")
	if !strings.Contains(otlpSum, `"traces"`) {
		t.Fatalf("unexpected otlp summary: %s", otlpSum)
	}
	tracesOut := mustRun("otlp", "traces", "--json")
	var tracesResp struct {
		Traces []struct {
			TraceID string `json:"trace_id"`
		} `json:"traces"`
	}
	if err := json.Unmarshal([]byte(tracesOut), &tracesResp); err != nil || len(tracesResp.Traces) == 0 {
		t.Fatalf("expected seeded traces: err=%v out=%s", err, tracesOut)
	}
	traceDetailOut := mustRun("otlp", "trace", tracesResp.Traces[0].TraceID)
	if !strings.Contains(traceDetailOut, tracesResp.Traces[0].TraceID) {
		t.Fatalf("unexpected otlp trace output: %s", traceDetailOut)
	}
	metricsOut := mustRun("otlp", "metrics", "--json")
	if !strings.Contains(metricsOut, `"http.server.request.rate"`) {
		t.Fatalf("unexpected otlp metrics: %s", metricsOut)
	}
	logsOut := mustRun("otlp", "logs", "--severity", "ERROR", "--json")
	if !strings.Contains(logsOut, `"ERROR"`) {
		t.Fatalf("unexpected otlp logs: %s", logsOut)
	}
	mustRun("otlp", "clear", "--signal", "logs", "--json")

	// 14. Graceful shutdown via `midbox down --json`.
	downOut := mustRun("down", "--pid-file", pidFile, "--timeout", "10s", "--json")
	var downRes map[string]any
	if err := json.Unmarshal([]byte(downOut), &downRes); err != nil || downRes["stopped"] != true {
		t.Fatalf("unexpected down output: %s", downOut)
	}
	if _, err := os.Stat(pidFile); !os.IsNotExist(err) {
		t.Fatalf("expected pid file removed after down")
	}

	// Wait briefly to confirm daemon process exited cleanly.
	deadline := time.Now().Add(3 * time.Second)
	for processAlive(upRes.PID) && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if processAlive(upRes.PID) {
		t.Fatalf("daemon pid %d still alive after down", upRes.PID)
	}

	// 15. Second `midbox down --json` is idempotent and exits 0.
	downAgain := mustRun("down", "--pid-file", pidFile, "--json")
	if !strings.Contains(downAgain, `"status": "not_running"`) {
		t.Fatalf("expected idempotent not_running on second down: %s", downAgain)
	}
}

func TestInstanceRegistryReadWriteAndPrune(t *testing.T) {
	regDir := t.TempDir()
	t.Setenv("MIDBOX_REGISTRY_DIR", regDir)
	t.Setenv("MIDBOX_DISCOVERY_SCOPE", "registry")

	// 1. Write a dead PID record.
	deadPath := filepath.Join(regDir, "99999999.json")
	if err := writeInstanceRecordAtomic(deadPath, instanceRecord{
		PID:       99999999,
		Addr:      "127.0.0.1:19999",
		WorkDir:   t.TempDir(),
		Exe:       "/nonexistent/midbox",
		StartedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("write dead record: %v", err)
	}

	// 2. Write a recycled non-MidBox PID record (POSIX sleep).
	var sleepCmd *exec.Cmd
	var recycledPath string
	if runtime.GOOS != "windows" {
		sleepCmd = exec.Command("sleep", "30")
		if err := sleepCmd.Start(); err != nil {
			t.Fatalf("start sleep: %v", err)
		}
		t.Cleanup(func() {
			_ = sleepCmd.Process.Kill()
			_ = sleepCmd.Wait()
		})
		recycledPath = instanceRecordPath(sleepCmd.Process.Pid)
		if err := writeInstanceRecordAtomic(recycledPath, instanceRecord{
			PID:       sleepCmd.Process.Pid,
			Addr:      "127.0.0.1:19998",
			WorkDir:   t.TempDir(),
			Exe:       "/nonexistent/midbox",
			StartedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatalf("write recycled record: %v", err)
		}
	}

	// 3. Discovery auto-prunes both stale entries and leaves unrelated sleep alive.
	instances := discoverGlobalInstances(context.Background())
	if len(instances) != 0 {
		t.Fatalf("expected 0 live instances, got %+v", instances)
	}
	if _, err := os.Stat(deadPath); !os.IsNotExist(err) {
		t.Fatalf("expected dead registry record to be pruned")
	}
	if sleepCmd != nil {
		if _, err := os.Stat(recycledPath); !os.IsNotExist(err) {
			t.Fatalf("expected recycled PID registry record to be pruned")
		}
		if !processAlive(sleepCmd.Process.Pid) {
			t.Fatalf("discovery must never kill unrelated process")
		}
	}

	// 4. `ps -a` and `ps -a --json` exit 0 cleanly when 0 instances are running.
	var out, errBuf bytes.Buffer
	code := runCLI([]string{"ps", "-a"}, ioStreams{in: strings.NewReader(""), out: &out, err: &errBuf})
	if code != exitOK || !strings.Contains(out.String(), "No running MidBox instances found.") {
		t.Fatalf("ps -a empty failed: code=%d out=%q err=%q", code, out.String(), errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"ps", "-a", "--json"}, ioStreams{in: strings.NewReader(""), out: &out, err: &errBuf})
	if code != exitOK {
		t.Fatalf("ps -a --json empty failed: code=%d err=%q", code, errBuf.String())
	}
	var payload struct {
		Count     int                  `json:"count"`
		Instances []discoveredInstance `json:"instances"`
	}
	if err := json.Unmarshal(out.Bytes(), &payload); err != nil || payload.Count != 0 || payload.Instances == nil || len(payload.Instances) != 0 {
		t.Fatalf("unexpected empty ps -a --json: err=%v out=%s", err, out.String())
	}
}

func TestInstanceSelectorMatching(t *testing.T) {
	base := t.TempDir()
	dirAlpha := filepath.Join(base, "svc-alpha")
	dirBeta := filepath.Join(base, "svc-beta")
	dirBilling := filepath.Join(base, "billing-api")
	for _, d := range []string{dirAlpha, dirBeta, dirBilling} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	instances := []discoveredInstance{
		{PID: 1001, Status: "running", Healthy: true, Addr: "127.0.0.1:8080", ConsoleURL: "http://127.0.0.1:8080", WorkDir: dirAlpha},
		{PID: 1002, Status: "running", Healthy: true, Addr: "127.0.0.1:8081", ConsoleURL: "http://127.0.0.1:8081", WorkDir: dirBeta},
		{PID: 1003, Status: "running", Healthy: true, Addr: "127.0.0.1:8082", ConsoleURL: "http://127.0.0.1:8082", WorkDir: dirBilling},
	}

	// By explicit --pid.
	got, matched, err := matchInstanceSelector(instances, "", 1002, true)
	if err != nil || !matched || got.PID != 1002 {
		t.Fatalf("--pid 1002 failed: got=%+v matched=%v err=%v", got, matched, err)
	}

	// By pure integer --instance.
	got, matched, err = matchInstanceSelector(instances, "1001", 0, false)
	if err != nil || !matched || got.PID != 1001 {
		t.Fatalf("-i 1001 failed: got=%+v matched=%v err=%v", got, matched, err)
	}

	// Unknown PID error.
	if _, _, err := matchInstanceSelector(instances, "", 9999, true); err == nil || !strings.Contains(err.Error(), "9999") {
		t.Fatalf("expected error for unknown PID 9999, got %v", err)
	}

	// By addr variants.
	for _, sel := range []string{"127.0.0.1:8081", "http://127.0.0.1:8081/", ":8081"} {
		got, matched, err = matchInstanceSelector(instances, sel, 0, false)
		if err != nil || !matched || got.PID != 1002 {
			t.Fatalf("addr selector %q failed: got=%+v matched=%v err=%v", sel, got, matched, err)
		}
	}

	// Unknown addr with allowDirectAddr=true vs false.
	got, matched, err = matchInstanceSelector(instances, "127.0.0.1:9999", 0, true)
	if err != nil || matched || got.Addr != "127.0.0.1:9999" || got.ConsoleURL != "http://127.0.0.1:9999" {
		t.Fatalf("direct addr fallback failed: got=%+v matched=%v err=%v", got, matched, err)
	}
	if _, _, err := matchInstanceSelector(instances, "127.0.0.1:9999", 0, false); err == nil {
		t.Fatalf("expected error for unknown addr when allowDirectAddr=false")
	}

	// By exact workdir path.
	got, matched, err = matchInstanceSelector(instances, dirAlpha, 0, false)
	if err != nil || !matched || got.PID != 1001 {
		t.Fatalf("exact workdir failed: got=%+v matched=%v err=%v", got, matched, err)
	}

	// By unique basename (exact and case-insensitive).
	got, matched, err = matchInstanceSelector(instances, "svc-beta", 0, false)
	if err != nil || !matched || got.PID != 1002 {
		t.Fatalf("basename failed: got=%+v matched=%v err=%v", got, matched, err)
	}
	got, matched, err = matchInstanceSelector(instances, "SVC-BETA", 0, false)
	if err != nil || !matched || got.PID != 1002 {
		t.Fatalf("case-insensitive basename failed: got=%+v matched=%v err=%v", got, matched, err)
	}

	// By unique substring.
	got, matched, err = matchInstanceSelector(instances, "billing", 0, false)
	if err != nil || !matched || got.PID != 1003 {
		t.Fatalf("unique substring failed: got=%+v matched=%v err=%v", got, matched, err)
	}

	// Ambiguous substring returns error listing both candidate PIDs + addrs + workdirs.
	_, _, err = matchInstanceSelector(instances, "svc-", 0, false)
	if err == nil {
		t.Fatalf("expected ambiguous match error for 'svc-'")
	}
	if !strings.Contains(err.Error(), "1001") || !strings.Contains(err.Error(), "1002") || !strings.Contains(err.Error(), "127.0.0.1:8080") {
		t.Fatalf("ambiguous error should list candidates, got: %v", err)
	}

	// Pure-digit non-positive selectors ("0", "00") must fail as invalid PID, never substring-match a WorkDir containing '0'.
	instancesWithZeroDir := append([]discoveredInstance(nil), instances...)
	instancesWithZeroDir[0].WorkDir = filepath.Join(base, "app-2020")
	for _, badPID := range []string{"0", "00"} {
		if _, _, err := matchInstanceSelector(instancesWithZeroDir, badPID, 0, true); err == nil || !strings.Contains(err.Error(), "invalid PID") {
			t.Fatalf("expected invalid PID error for %q, got %v", badPID, err)
		}
	}
}

func TestInvalidInstanceAndPIDFlagsRejectWithoutFallback(t *testing.T) {
	t.Setenv("MIDBOX_REGISTRY_DIR", t.TempDir())
	t.Setenv("MIDBOX_DISCOVERY_SCOPE", "registry")
	t.Setenv("MIDBOX_ADDR", "")
	t.Setenv("MIDBOX_INSTANCE", "")

	run := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		code := runCLI(args, ioStreams{in: strings.NewReader(""), out: &out, err: &errBuf})
		return code, out.String(), errBuf.String()
	}

	// Explicit --pid 0, --pid -1, -i "" must exit 2 (usage error) on client commands, ps -a, and down.
	usageCases := [][]string{
		{"status", "--pid", "0"},
		{"status", "--pid", "-1"},
		{"status", "-i", ""},
		{"ps", "-a", "--pid", "-1"},
		{"ps", "-a", "--pid", "0"},
		{"ps", "-a", "-i", ""},
		{"ps", "-a", "--addr", "127.0.0.1:8080"},
		{"down", "--pid", "0"},
		{"down", "--pid", "-1"},
		{"down", "-i", ""},
		{"down", "--all", "--pid", "0"},
		{"down", "--all", "-i", ""},
		{"env", "--pid", "0"},
		{"redis", "-i", "", "PING"},
	}
	for _, tc := range usageCases {
		code, out, errOut := run(tc...)
		if code != exitUsage {
			t.Fatalf("cmd %v: expected exitUsage (%d), got %d (out=%q err=%q)", tc, exitUsage, code, out, errOut)
		}
	}

	// `-i 0` must fail (never fall through to substring matching or local daemon).
	for _, tc := range [][]string{
		{"status", "-i", "0"},
		{"down", "-i", "0"},
	} {
		code, _, errOut := run(tc...)
		if code == exitOK || !strings.Contains(errOut, "invalid PID") {
			t.Fatalf("cmd %v: expected non-zero invalid PID error, got code=%d err=%q", tc, code, errOut)
		}
	}
}

func TestProcessScanHelpersAndWantsJSON(t *testing.T) {
	// parseLsofCWDOutput
	lsofRaw := "p1234\nfcwd\nn/Users/leo/work/app-a\nf0\nn/dev/null\np5678\nfcwd\nn/Users/leo/work/app-b\n"
	cwds := parseLsofCWDOutput([]byte(lsofRaw))
	if cwds[1234] != "/Users/leo/work/app-a" || cwds[5678] != "/Users/leo/work/app-b" || len(cwds) != 2 {
		t.Fatalf("unexpected parseLsofCWDOutput: %#v", cwds)
	}

	// isMidboxServerBinary
	for _, good := range []string{"midbox", "/usr/local/bin/midbox", "./dist/midbox-dev", `C:\bin\midbox.exe`} {
		if !isMidboxServerBinary(good) {
			t.Fatalf("expected isMidboxServerBinary(%q) = true", good)
		}
	}
	for _, bad := range []string{"/tmp/midbox.test", "go", "vim", "bash", "midbox.test.exe"} {
		if isMidboxServerBinary(bad) {
			t.Fatalf("expected isMidboxServerBinary(%q) = false", bad)
		}
	}

	// isMidboxServerArgs
	for _, good := range [][]string{
		nil,
		{"serve"},
		{"serve", "--addr", "127.0.0.1:8080"},
		{"--addr", ":9090", "--no-autostart"},
	} {
		if !isMidboxServerArgs(good) {
			t.Fatalf("expected isMidboxServerArgs(%v) = true", good)
		}
	}
	for _, bad := range [][]string{
		{"ps", "-a"},
		{"status"},
		{"down", "--all"},
		{"up"},
		{"list"},
		{"describe", "--json"},
		{"inspect", "redis", "keys"},
		{"help"},
		{"version"},
		{"--version"},
		{"serve", "--help"},
	} {
		if isMidboxServerArgs(bad) {
			t.Fatalf("expected isMidboxServerArgs(%v) = false", bad)
		}
	}

	// parseServeFlagsFromArgs (exact argv)
	addr, cfg, data, pidF := parseServeFlagsFromArgs([]string{"serve", "--addr=127.0.0.1:9090", "--config", "/a/midbox.json", "--data", "/a/data", "--pid-file=/a/midbox.pid"})
	if addr != "127.0.0.1:9090" || cfg != "/a/midbox.json" || data != "/a/data" || pidF != "/a/midbox.pid" {
		t.Fatalf("parseServeFlagsFromArgs mismatch: addr=%q cfg=%q data=%q pid=%q", addr, cfg, data, pidF)
	}

	// parseServeFlagsFromPSArgs (flattened `ps` output with space-containing paths)
	psArgs := strings.Fields("serve --config /Users/leo/My Projects/app/midbox.json --data=/Users/leo/My Projects/app/data --pid-file /Users/leo/My Projects/app/data/midbox.pid --addr 127.0.0.1:18080 --no-autostart")
	addr, cfg, data, pidF = parseServeFlagsFromPSArgs(psArgs)
	if addr != "127.0.0.1:18080" ||
		cfg != "/Users/leo/My Projects/app/midbox.json" ||
		data != "/Users/leo/My Projects/app/data" ||
		pidF != "/Users/leo/My Projects/app/data/midbox.pid" {
		t.Fatalf("parseServeFlagsFromPSArgs mismatch: addr=%q cfg=%q data=%q pid=%q", addr, cfg, data, pidF)
	}

	// wantsJSON for redis with -i / --instance / --pid
	if !wantsJSON("redis", []string{"-i", "12345", "--json", "GET", "k"}) {
		t.Fatalf("expected wantsJSON true for `redis -i 12345 --json GET k`")
	}
	if wantsJSON("redis", []string{"-i", "12345", "SET", "k", "--json"}) {
		t.Fatalf("expected wantsJSON false for `redis -i 12345 SET k --json`")
	}
	if !wantsJSON("redis", []string{"--instance", "my-api", "--json", "GET", "k"}) {
		t.Fatalf("expected wantsJSON true for `redis --instance my-api --json GET k`")
	}
	if !wantsJSON("redis", []string{"--pid", "12345", "--json", "GET", "k"}) {
		t.Fatalf("expected wantsJSON true for `redis --pid 12345 --json GET k`")
	}

	// formatUptime
	if formatUptime(42) != "42s" || formatUptime(125) != "2m5s" || formatUptime(7320) != "2h2m" || formatUptime(90000) != "1d1h" {
		t.Fatalf("unexpected formatUptime outputs: %q %q %q %q", formatUptime(42), formatUptime(125), formatUptime(7320), formatUptime(90000))
	}
}

func TestMultiInstanceDiscoveryAndCrossInstanceManagementE2E(t *testing.T) {
	tmp := t.TempDir()
	binPath := buildMidboxTestBin(t)

	regDir := filepath.Join(tmp, "registry")
	dirA := filepath.Join(tmp, "project-alpha")
	dirB := filepath.Join(tmp, "project-beta")
	dirNeutral := filepath.Join(tmp, "neutral-runner")
	for _, d := range []string{regDir, dirA, dirB, dirNeutral} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	setupInstanceDir := func(dir string) (consoleAddr string, redisPort int, cfgPath string, dataDir string, pidFile string) {
		consolePort := allocFreePort(t)
		redisPort = allocFreePort(t)
		consoleAddr = net.JoinHostPort("127.0.0.1", itoa(consolePort))
		cfgPath = filepath.Join(dir, "midbox.json")
		dataDir = filepath.Join(dir, "data")
		nsDir := filepath.Join(dir, "namespaces")
		pidFile = filepath.Join(dataDir, "midbox.pid")
		if err := os.MkdirAll(nsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		rootJSON := map[string]any{
			"console_addr":   consoleAddr,
			"data_dir":       dataDir,
			"namespaces_dir": nsDir,
			"active_project": "default",
		}
		rawRoot, _ := json.MarshalIndent(rootJSON, "", "  ")
		if err := os.WriteFile(cfgPath, rawRoot, 0o644); err != nil {
			t.Fatal(err)
		}
		nsJSON := map[string]any{
			"name":        "default",
			"description": "Multi-instance E2E",
			"services": map[string]any{
				"redis": map[string]any{
					"enabled": false,
					"host":    "127.0.0.1",
					"port":    redisPort,
					"options": map[string]any{"aof": false, "fsync": "no", "databases": 16, "password": ""},
				},
			},
		}
		rawNS, _ := json.MarshalIndent(nsJSON, "", "  ")
		if err := os.WriteFile(filepath.Join(nsDir, "default.json"), rawNS, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}

	addrA, _, cfgA, dataA, pidFileA := setupInstanceDir(dirA)
	addrB, redisPortB, cfgB, dataB, pidFileB := setupInstanceDir(dirB)

	// Build a clean environment without inherited MIDBOX_* overrides.
	baseEnv := make([]string, 0, len(os.Environ()))
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "MIDBOX_") {
			continue
		}
		baseEnv = append(baseEnv, kv)
	}

	runInDir := func(dir string, extraEnv []string, args ...string) (int, string, string) {
		cmd := exec.Command(binPath, args...)
		cmd.Dir = dir
		env := append([]string(nil), baseEnv...)
		env = append(env, "MIDBOX_REGISTRY_DIR="+regDir)
		env = append(env, extraEnv...)
		cmd.Env = env
		var outBuf, errBuf bytes.Buffer
		cmd.Stdout = &outBuf
		cmd.Stderr = &errBuf
		err := cmd.Run()
		code := 0
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				code = ee.ExitCode()
			} else {
				t.Fatalf("exec failed: %v", err)
			}
		}
		return code, outBuf.String(), errBuf.String()
	}

	mustRunInDir := func(dir string, extraEnv []string, args ...string) string {
		t.Helper()
		code, out, errOut := runInDir(dir, extraEnv, args...)
		if code != 0 {
			t.Fatalf("command %v in %s exited %d\nstdout:\n%s\nstderr:\n%s", args, dir, code, out, errOut)
		}
		return out
	}

	var pidA, pidB int
	t.Cleanup(func() {
		for _, p := range []int{pidA, pidB} {
			if p > 0 && processAlive(p) {
				_ = signalStop(p)
				deadline := time.Now().Add(2 * time.Second)
				for processAlive(p) && time.Now().Before(deadline) {
					time.Sleep(40 * time.Millisecond)
				}
				if processAlive(p) {
					_ = signalForceKill(p)
				}
			}
		}
	})

	// 1. Launch Instance A in dirA and Instance B in dirB.
	upAOut := mustRunInDir(dirA, nil, "up", "--config", cfgA, "--data", dataA, "--addr", addrA, "--no-autostart", "--wait", "10s", "--pid-file", pidFileA, "--json")
	var upA upResult
	if err := json.Unmarshal([]byte(upAOut), &upA); err != nil || upA.PID <= 0 {
		t.Fatalf("unexpected upA: err=%v out=%s", err, upAOut)
	}
	pidA = upA.PID

	upBOut := mustRunInDir(dirB, nil, "up", "--config", cfgB, "--data", dataB, "--addr", addrB, "--no-autostart", "--wait", "10s", "--pid-file", pidFileB, "--json")
	var upB upResult
	if err := json.Unmarshal([]byte(upBOut), &upB); err != nil || upB.PID <= 0 {
		t.Fatalf("unexpected upB: err=%v out=%s", err, upBOut)
	}
	pidB = upB.PID

	registryScope := []string{"MIDBOX_DISCOVERY_SCOPE=registry"}

	// 2. Discover both instances via `ps -a --json` from neutral third directory.
	psJSONOut := mustRunInDir(dirNeutral, registryScope, "ps", "-a", "--json")
	var psResp struct {
		Count     int                  `json:"count"`
		Instances []discoveredInstance `json:"instances"`
	}
	if err := json.Unmarshal([]byte(psJSONOut), &psResp); err != nil {
		t.Fatalf("decode ps -a --json: %v\n%s", err, psJSONOut)
	}
	if psResp.Count != 2 || len(psResp.Instances) != 2 {
		t.Fatalf("expected 2 discovered instances, got %d: %s", psResp.Count, psJSONOut)
	}
	byPID := map[int]discoveredInstance{}
	for _, inst := range psResp.Instances {
		byPID[inst.PID] = inst
	}
	instA, okA := byPID[pidA]
	instB, okB := byPID[pidB]
	if !okA || !okB {
		t.Fatalf("missing expected PIDs (%d, %d) in ps -a: %+v", pidA, pidB, psResp.Instances)
	}
	if instA.Addr != addrA || !sameResolvedPath(instA.WorkDir, dirA) || !instA.Healthy || instA.Status != "running" {
		t.Fatalf("unexpected instA metadata: %+v", instA)
	}
	if instB.Addr != addrB || !sameResolvedPath(instB.WorkDir, dirB) || !instB.Healthy || instB.Status != "running" {
		t.Fatalf("unexpected instB metadata: %+v", instB)
	}

	// 2b. Verify OS process scan path (without registry-only scope) also finds both instances
	// even when pointed at an empty registry dir!
	if runtime.GOOS != "windows" {
		emptyReg := filepath.Join(tmp, "empty-registry")
		if err := os.MkdirAll(emptyReg, 0o755); err != nil {
			t.Fatal(err)
		}
		osScanOut := mustRunInDir(dirNeutral, []string{"MIDBOX_REGISTRY_DIR=" + emptyReg}, "ps", "-a", "--json")
		var osScanResp struct {
			Count     int                  `json:"count"`
			Instances []discoveredInstance `json:"instances"`
		}
		if err := json.Unmarshal([]byte(osScanOut), &osScanResp); err != nil {
			t.Fatalf("decode OS-scan ps -a --json: %v\n%s", err, osScanOut)
		}
		foundA, foundB := false, false
		for _, inst := range osScanResp.Instances {
			if inst.PID == pidA && inst.Addr == addrA && sameResolvedPath(inst.WorkDir, dirA) && inst.Healthy {
				foundA = true
			}
			if inst.PID == pidB && inst.Addr == addrB && sameResolvedPath(inst.WorkDir, dirB) && inst.Healthy {
				foundB = true
			}
		}
		if !foundA || !foundB {
			t.Fatalf("OS process scan missed test instances (foundA=%v foundB=%v): %s", foundA, foundB, osScanOut)
		}
	}

	// 3. Human table `ps -a` from dirA marks dirA as (current).
	psTable := mustRunInDir(dirA, registryScope, "ps", "-a")
	if !strings.Contains(psTable, "PID") || !strings.Contains(psTable, "WORKDIR") ||
		!strings.Contains(psTable, itoa(pidA)) || !strings.Contains(psTable, itoa(pidB)) ||
		!strings.Contains(psTable, "(current)") {
		t.Fatalf("unexpected ps -a table:\n%s", psTable)
	}

	// 4. Manage Instance B remotely from neutral directory using `-i <pidB>` and `-i project-beta`.
	statusBOut := mustRunInDir(dirNeutral, registryScope, "status", "-i", itoa(pidB), "--json")
	if !strings.Contains(statusBOut, `"active_project": "default"`) {
		t.Fatalf("unexpected status -i pidB: %s", statusBOut)
	}

	mustRunInDir(dirNeutral, registryScope, "start", "redis", "-i", itoa(pidB), "--json")

	// Verify running_count updated on Instance B (1) while Instance A remains 0.
	psAfterStartOut := mustRunInDir(dirNeutral, registryScope, "ps", "-a", "--json")
	if err := json.Unmarshal([]byte(psAfterStartOut), &psResp); err != nil {
		t.Fatalf("decode ps -a after start: %v", err)
	}
	for _, inst := range psResp.Instances {
		if inst.PID == pidB && inst.RunningCount != 1 {
			t.Fatalf("expected instB running_count=1, got %d", inst.RunningCount)
		}
		if inst.PID == pidA && inst.RunningCount != 0 {
			t.Fatalf("expected instA running_count=0, got %d", inst.RunningCount)
		}
	}

	// Redis SET via -i <pidB>, GET via -i project-beta, --pid <pidB>, and MIDBOX_INSTANCE.
	mustRunInDir(dirNeutral, registryScope, "redis", "-i", itoa(pidB), "SET", "hello", "world")
	if got := strings.TrimSpace(mustRunInDir(dirNeutral, registryScope, "redis", "-i", "project-beta", "GET", "hello")); got != "world" {
		t.Fatalf("redis -i project-beta GET hello = %q, want world", got)
	}
	if got := strings.TrimSpace(mustRunInDir(dirNeutral, registryScope, "redis", "--pid", itoa(pidB), "GET", "hello")); got != "world" {
		t.Fatalf("redis --pid pidB GET hello = %q, want world", got)
	}
	if got := strings.TrimSpace(mustRunInDir(dirNeutral, append(registryScope, "MIDBOX_INSTANCE=project-beta"), "redis", "GET", "hello")); got != "world" {
		t.Fatalf("MIDBOX_INSTANCE redis GET hello = %q, want world", got)
	}

	// env -i <pidB> --format json returns Instance B's console URL and Redis port.
	envBOut := mustRunInDir(dirNeutral, registryScope, "env", "-i", itoa(pidB), "--format", "json")
	var envB map[string]string
	if err := json.Unmarshal([]byte(envBOut), &envB); err != nil {
		t.Fatalf("decode env -i pidB: %v\n%s", err, envBOut)
	}
	if envB["MIDBOX_CONSOLE_URL"] != "http://"+addrB || envB["REDIS_PORT"] != itoa(redisPortB) {
		t.Fatalf("unexpected env -i pidB: %+v", envB)
	}

	// 5. Stop Instance B remotely via `down -i <pidB> --json`; verify Instance B stops while Instance A stays alive!
	downBOut := mustRunInDir(dirNeutral, registryScope, "down", "-i", itoa(pidB), "--timeout", "10s", "--json")
	var downB map[string]any
	if err := json.Unmarshal([]byte(downBOut), &downB); err != nil || downB["stopped"] != true {
		t.Fatalf("unexpected down -i pidB output: %s", downBOut)
	}
	if processAlive(pidB) {
		t.Fatalf("Instance B (pid=%d) should be stopped", pidB)
	}
	if !processAlive(pidA) {
		t.Fatalf("Instance A (pid=%d) must remain alive when stopping Instance B", pidA)
	}
	if _, err := os.Stat(pidFileB); !os.IsNotExist(err) {
		t.Fatalf("expected Instance B pid file to be removed")
	}

	// 6. Stop remaining Instance A via `down --all --json` (strictly scoped to isolated registry!).
	downAllOut := mustRunInDir(dirNeutral, registryScope, "down", "--all", "--timeout", "10s", "--json")
	var downAllResp struct {
		Stopped []struct {
			PID int `json:"pid"`
		} `json:"stopped"`
		Failed []any `json:"failed"`
	}
	if err := json.Unmarshal([]byte(downAllOut), &downAllResp); err != nil {
		t.Fatalf("decode down --all --json: %v\n%s", err, downAllOut)
	}
	if len(downAllResp.Stopped) != 1 || downAllResp.Stopped[0].PID != pidA || len(downAllResp.Failed) != 0 {
		t.Fatalf("unexpected down --all response: %s", downAllOut)
	}
	if processAlive(pidA) {
		t.Fatalf("Instance A (pid=%d) should be stopped after down --all", pidA)
	}

	// 7. Verify `ps -a --json` now reports 0 running instances and exits 0.
	finalPSOut := mustRunInDir(dirNeutral, registryScope, "ps", "-a", "--json")
	var finalPS struct {
		Count     int                  `json:"count"`
		Instances []discoveredInstance `json:"instances"`
	}
	if err := json.Unmarshal([]byte(finalPSOut), &finalPS); err != nil || finalPS.Count != 0 || len(finalPS.Instances) != 0 {
		t.Fatalf("expected 0 instances after down --all, got: %s", finalPSOut)
	}
}

func TestPositionalTargetsAndLeadingPIDValidation(t *testing.T) {
	t.Setenv("MIDBOX_REGISTRY_DIR", t.TempDir())
	t.Setenv("MIDBOX_DISCOVERY_SCOPE", "registry")
	t.Setenv("MIDBOX_ADDR", "")
	t.Setenv("MIDBOX_INSTANCE", "")

	run := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		code := runCLI(args, ioStreams{in: strings.NewReader(""), out: &out, err: &errBuf})
		return code, out.String(), errBuf.String()
	}

	// All invalid / conflicting invocations must exit 2 (usage error).
	// When --json is passed, stdout must be empty and stderr must be valid JSON {"error":"..."}.
	cases := [][]string{
		{"down", "28390", "-i", "28390"},
		{"down", "28390", "-a"},
		{"down", "28390", "--all"},
		{"down", "28390", "--pid", "28390"},
		{"down", "28390", "--pid-file", "/tmp/midbox.pid"},
		{"down", ""},
		{"ps", "-a", "28390"},
		{"ps", "28390", "29104"},
		{"ps", "28390", "-i", "28390"},
		{"ps", "28390", "--pid", "28390"},
		{"ps", "28390", "--addr", "127.0.0.1:8080"},
		{"status", "28390", "29104"},
		{"health", "28390", "-i", "28390"},
		{"health", "28390", "--pid", "28390"},
		{"health", "28390", "--addr", "127.0.0.1:8080"},
		{"health", "28390", "29104"},
		{"env", "28390", "-i", "28390"},
		{"env", "28390", "--pid", "28390"},
		{"env", "28390", "--addr", "127.0.0.1:8080"},
		{"env", "28390", "29104"},
		{"0", "status"},
		{"00", "status"},
		{"28390"},
		{"28390", "list"},
		{"28390", "serve"},
		{"28390", "up"},
		{"28390", "describe"},
		{"28390", "version"},
		{"28390", "help"},
		{"28390", "nonexistent-cmd"},
		{"28390", "status", "--pid", "99999"},
		{"28390", "status", "-i", "other"},
		{"28390", "status", "--addr", "127.0.0.1:8080"},
		{"28390", "status", "29104"},
		{"28390", "ps", "-a"},
		{"28390", "down", "-a"},
		{"28390", "down", "--pid", "99999"},
		{"28390", "down", "29104"},
		{"28390", "config", "get", "redis", "--pid", "99999"},
		{"28390", "ns", "list", "--pid", "99999"},
		{"28390", "mail", "otp", "--pid", "99999"},
		{"28390", "otlp", "traces", "--pid", "99999"},
	}

	for _, tc := range cases {
		code, out, errOut := run(tc...)
		if code != exitUsage {
			t.Fatalf("cmd %v: expected exitUsage (%d), got %d (out=%q err=%q)", tc, exitUsage, code, out, errOut)
		}
		if errOut == "" {
			t.Fatalf("cmd %v: expected non-empty stderr message", tc)
		}

		withJSON := append(append([]string(nil), tc...), "--json")
		code, out, errOut = run(withJSON...)
		if code != exitUsage || out != "" {
			t.Fatalf("cmd %v: expected exitUsage (%d) and empty stdout, got code=%d out=%q err=%q", withJSON, exitUsage, code, out, errOut)
		}
		var errObj map[string]string
		if err := json.Unmarshal([]byte(errOut), &errObj); err != nil || errObj["error"] == "" {
			t.Fatalf("cmd %v: expected JSON error on stderr, got %q (unmarshal err=%v)", withJSON, errOut, err)
		}
	}

	// Leading PID + redis conflict with --json BEFORE the Redis command emits clean JSON error.
	for _, tc := range [][]string{
		{"28390", "redis", "--json", "--pid", "99999", "GET", "k"},
		{"28390", "redis", "--json", "-i", "other", "GET", "k"},
		{"28390", "redis", "--json", "--addr", "127.0.0.1:8080", "GET", "k"},
	} {
		code, out, errOut := run(tc...)
		if code != exitUsage || out != "" {
			t.Fatalf("cmd %v: expected exitUsage and empty stdout, got code=%d out=%q err=%q", tc, code, out, errOut)
		}
		var errObj map[string]string
		if err := json.Unmarshal([]byte(errOut), &errObj); err != nil || errObj["error"] == "" {
			t.Fatalf("cmd %v: expected JSON error on stderr, got %q", tc, errOut)
		}
	}

	// Leading PID + redis positional `--json` AFTER command name must NOT toggle JSON mode.
	if wantsJSONLeadingPID([]string{"redis", "SET", "k", "--json"}) {
		t.Fatalf("expected wantsJSONLeadingPID false when --json is a redis argument")
	}
	if !wantsJSONLeadingPID([]string{"redis", "--json", "SET", "k", "v"}) {
		t.Fatalf("expected wantsJSONLeadingPID true when --json precedes redis command")
	}

	// Verify injectLeadingPID placement for subcommand-based commands.
	gotCfg := injectLeadingPID("config", "28390", []string{"get", "redis", "--json"})
	if strings.Join(gotCfg, " ") != "get --pid 28390 redis --json" {
		t.Fatalf("unexpected injectLeadingPID(config): %v", gotCfg)
	}
	gotMail := injectLeadingPID("mail", "28390", []string{"otp", "--json"})
	if strings.Join(gotMail, " ") != "otp --pid 28390 --json" {
		t.Fatalf("unexpected injectLeadingPID(mail otp): %v", gotMail)
	}
	gotMailDefault := injectLeadingPID("mail", "28390", nil)
	if strings.Join(gotMailDefault, " ") != "--pid 28390" {
		t.Fatalf("unexpected injectLeadingPID(mail default): %v", gotMailDefault)
	}
	gotRedis := injectLeadingPID("redis", "28390", []string{"SET", "k", "v"})
	if strings.Join(gotRedis, " ") != "--pid 28390 SET k v" {
		t.Fatalf("unexpected injectLeadingPID(redis): %v", gotRedis)
	}
}

func TestPositionalTargetsAndLeadingPIDE2E(t *testing.T) {
	tmp := t.TempDir()
	binPath := buildMidboxTestBin(t)

	regDir := filepath.Join(tmp, "registry")
	dirA := filepath.Join(tmp, "pos-alpha")
	dirB := filepath.Join(tmp, "pos-beta")
	dirNeutral := filepath.Join(tmp, "pos-neutral")
	for _, d := range []string{regDir, dirA, dirB, dirNeutral} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	setupDir := func(dir string) (consoleAddr string, redisPort int, cfgPath, dataDir, pidFile string) {
		consolePort := allocFreePort(t)
		redisPort = allocFreePort(t)
		consoleAddr = net.JoinHostPort("127.0.0.1", itoa(consolePort))
		cfgPath = filepath.Join(dir, "midbox.json")
		dataDir = filepath.Join(dir, "data")
		nsDir := filepath.Join(dir, "namespaces")
		pidFile = filepath.Join(dataDir, "midbox.pid")
		if err := os.MkdirAll(nsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		rootJSON := map[string]any{
			"console_addr":   consoleAddr,
			"data_dir":       dataDir,
			"namespaces_dir": nsDir,
			"active_project": "default",
		}
		rawRoot, _ := json.MarshalIndent(rootJSON, "", "  ")
		if err := os.WriteFile(cfgPath, rawRoot, 0o644); err != nil {
			t.Fatal(err)
		}
		nsJSON := map[string]any{
			"name":        "default",
			"description": "Positional target E2E",
			"services": map[string]any{
				"redis": map[string]any{
					"enabled": false,
					"host":    "127.0.0.1",
					"port":    redisPort,
					"options": map[string]any{"aof": false, "fsync": "no", "databases": 16, "password": ""},
				},
			},
		}
		rawNS, _ := json.MarshalIndent(nsJSON, "", "  ")
		if err := os.WriteFile(filepath.Join(nsDir, "default.json"), rawNS, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}

	addrA, _, cfgA, dataA, pidFileA := setupDir(dirA)
	addrB, redisPortB, cfgB, dataB, pidFileB := setupDir(dirB)

	baseEnv := make([]string, 0, len(os.Environ()))
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "MIDBOX_") {
			continue
		}
		baseEnv = append(baseEnv, kv)
	}
	registryScope := []string{"MIDBOX_DISCOVERY_SCOPE=registry"}

	runInDir := func(dir string, extraEnv []string, args ...string) (int, string, string) {
		cmd := exec.Command(binPath, args...)
		cmd.Dir = dir
		env := append([]string(nil), baseEnv...)
		env = append(env, "MIDBOX_REGISTRY_DIR="+regDir)
		env = append(env, extraEnv...)
		cmd.Env = env
		var outBuf, errBuf bytes.Buffer
		cmd.Stdout = &outBuf
		cmd.Stderr = &errBuf
		err := cmd.Run()
		code := 0
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				code = ee.ExitCode()
			} else {
				t.Fatalf("exec failed: %v", err)
			}
		}
		return code, outBuf.String(), errBuf.String()
	}

	mustRunInDir := func(dir string, extraEnv []string, args ...string) string {
		t.Helper()
		code, out, errOut := runInDir(dir, extraEnv, args...)
		if code != 0 {
			t.Fatalf("command %v in %s exited %d\nstdout:\n%s\nstderr:\n%s", args, dir, code, out, errOut)
		}
		return out
	}

	var pidsToClean []int
	t.Cleanup(func() {
		for _, p := range pidsToClean {
			if p > 0 && processAlive(p) {
				_ = signalStop(p)
				deadline := time.Now().Add(2 * time.Second)
				for processAlive(p) && time.Now().Before(deadline) {
					time.Sleep(40 * time.Millisecond)
				}
				if processAlive(p) {
					_ = signalForceKill(p)
				}
			}
		}
	})

	startInstance := func(dir, cfg, data, addr, pidFile string) int {
		t.Helper()
		out := mustRunInDir(dir, nil, "up", "--config", cfg, "--data", data, "--addr", addr, "--no-autostart", "--wait", "10s", "--pid-file", pidFile, "--json")
		var res upResult
		if err := json.Unmarshal([]byte(out), &res); err != nil || res.PID <= 0 {
			t.Fatalf("unexpected up result: err=%v out=%s", err, out)
		}
		pidsToClean = append(pidsToClean, res.PID)
		return res.PID
	}

	pidA := startInstance(dirA, cfgA, dataA, addrA, pidFileA)
	pidB := startInstance(dirB, cfgB, dataB, addrB, pidFileB)

	// 1. Positional targets without `-i`: ps <pidB>, status <basenameB>, health <pidB>, env <pidB>.
	psBOut := mustRunInDir(dirNeutral, registryScope, "ps", itoa(pidB), "--json")
	if !strings.Contains(psBOut, `"active_project": "default"`) {
		t.Fatalf("unexpected ps <pidB>: %s", psBOut)
	}
	statusBOut := mustRunInDir(dirNeutral, registryScope, "status", "pos-beta", "--json")
	if !strings.Contains(statusBOut, `"active_project": "default"`) {
		t.Fatalf("unexpected status pos-beta: %s", statusBOut)
	}
	healthBOut := mustRunInDir(dirNeutral, registryScope, "health", itoa(pidB), "--json")
	if !strings.Contains(healthBOut, `"status": "ok"`) || !strings.Contains(healthBOut, addrB) {
		t.Fatalf("unexpected health <pidB>: %s", healthBOut)
	}

	// 2. Leading PID prefix for control-plane commands: start, redis, config, ns, env, health, stop.
	mustRunInDir(dirNeutral, registryScope, itoa(pidB), "start", "redis", "--json")
	mustRunInDir(dirNeutral, registryScope, itoa(pidB), "redis", "SET", "k", "v-from-leading-pid")
	if got := strings.TrimSpace(mustRunInDir(dirNeutral, registryScope, itoa(pidB), "redis", "GET", "k")); got != "v-from-leading-pid" {
		t.Fatalf("leading PID redis GET k = %q, want v-from-leading-pid", got)
	}

	// Verify config get & ns list work under leading PID prefix too.
	cfgOut := mustRunInDir(dirNeutral, registryScope, itoa(pidB), "config", "get", "redis", "--json")
	if !strings.Contains(cfgOut, itoa(redisPortB)) {
		t.Fatalf("unexpected leading PID config get redis: %s", cfgOut)
	}
	nsOut := mustRunInDir(dirNeutral, registryScope, itoa(pidB), "ns", "list", "--json")
	if !strings.Contains(nsOut, `"default"`) {
		t.Fatalf("unexpected leading PID ns list: %s", nsOut)
	}

	// Verify env <pidB> --format json and health <pidB> --services redis.
	envBOut := mustRunInDir(dirNeutral, registryScope, "env", itoa(pidB), "--format", "json")
	var envB map[string]string
	if err := json.Unmarshal([]byte(envBOut), &envB); err != nil {
		t.Fatalf("decode env <pidB>: %v\n%s", err, envBOut)
	}
	if envB["MIDBOX_CONSOLE_URL"] != "http://"+addrB || envB["REDIS_PORT"] != itoa(redisPortB) {
		t.Fatalf("unexpected env <pidB>: %+v", envB)
	}
	healthRedisB := mustRunInDir(dirNeutral, registryScope, "health", itoa(pidB), "--services", "redis", "--json")
	if !strings.Contains(healthRedisB, `"redis": "running"`) {
		t.Fatalf("unexpected health <pidB> --services redis: %s", healthRedisB)
	}

	// Stop redis via leading PID prefix and confirm redis is stopped.
	mustRunInDir(dirNeutral, registryScope, itoa(pidB), "stop", "redis", "--json")
	code, _, _ := runInDir(dirNeutral, registryScope, "health", itoa(pidB), "--services", "redis", "--json")
	if code != exitErr {
		t.Fatalf("expected exit 1 after stopping redis on pidB, got %d", code)
	}

	// 3. Single positional `midbox down <pidB>` stops B only, leaving A alive.
	downBOut := mustRunInDir(dirNeutral, registryScope, "down", itoa(pidB), "--timeout", "10s", "--json")
	var downB map[string]any
	if err := json.Unmarshal([]byte(downBOut), &downB); err != nil || downB["stopped"] != true {
		t.Fatalf("unexpected down <pidB>: %s", downBOut)
	}
	if processAlive(pidB) {
		t.Fatalf("pidB (%d) should be stopped", pidB)
	}
	if !processAlive(pidA) {
		t.Fatalf("pidA (%d) must remain alive", pidA)
	}

	// 4. Restart B, then test multi-target `midbox down <pidA> <pidB> <pidB>` (with duplicate PID)
	//    and partial failure (`midbox down <pid> 99999999 --json`).
	pidB2 := startInstance(dirB, cfgB, dataB, addrB, pidFileB)
	downMultiOut := mustRunInDir(dirNeutral, registryScope, "down", itoa(pidA), itoa(pidB2), itoa(pidB2), "--timeout", "10s", "--json")
	var downMulti struct {
		Stopped []struct {
			PID int `json:"pid"`
		} `json:"stopped"`
		Failed []map[string]any `json:"failed"`
	}
	if err := json.Unmarshal([]byte(downMultiOut), &downMulti); err != nil {
		t.Fatalf("decode multi down json: %v\n%s", err, downMultiOut)
	}
	if len(downMulti.Stopped) != 2 || len(downMulti.Failed) != 0 {
		t.Fatalf("expected 2 deduplicated stopped and 0 failed, got: %s", downMultiOut)
	}
	if processAlive(pidA) || processAlive(pidB2) {
		t.Fatalf("expected both pidA=%d and pidB2=%d stopped", pidA, pidB2)
	}

	// 5. Partial failure: one live target + one non-existent target exits 1 and still stops the live target.
	pidA2 := startInstance(dirA, cfgA, dataA, addrA, pidFileA)
	code, partialOut, partialErr := runInDir(dirNeutral, registryScope, "down", itoa(pidA2), "99999999", "--timeout", "10s", "--json")
	if code != exitErr {
		t.Fatalf("expected exit 1 for partial multi-down failure, got %d (out=%s err=%s)", code, partialOut, partialErr)
	}
	var partialResp struct {
		Stopped []struct {
			PID int `json:"pid"`
		} `json:"stopped"`
		Failed []struct {
			Target string `json:"target"`
			Error  string `json:"error"`
		} `json:"failed"`
	}
	if err := json.Unmarshal([]byte(partialOut), &partialResp); err != nil {
		t.Fatalf("decode partial down json: %v\n%s", err, partialOut)
	}
	if len(partialResp.Stopped) != 1 || partialResp.Stopped[0].PID != pidA2 || len(partialResp.Failed) != 1 || partialResp.Failed[0].Target != "99999999" {
		t.Fatalf("unexpected partial multi-down response: %s", partialOut)
	}
	if processAlive(pidA2) {
		t.Fatalf("pidA2 (%d) should have been stopped even when sibling target failed", pidA2)
	}
}

func TestCLIVersionInfo(t *testing.T) {
	// 1. Explicit ldflags take precedence over VCS build info.
	bi := &debug.BuildInfo{
		GoVersion: "go1.25.0",
		Settings: []debug.BuildSetting{
			{Key: "vcs.revision", Value: "abcdef1234567890"},
			{Key: "vcs.time", Value: "2026-01-01T00:00:00Z"},
			{Key: "vcs.modified", Value: "true"},
		},
	}
	explicit := resolveVersionInfo("0.2.0", "1234567", "2026-12-19T10:00:00Z", bi)
	if explicit.Version != "0.2.0" || explicit.Commit != "1234567" || explicit.BuildTime != "2026-12-19T10:00:00Z" || explicit.GoVersion != "go1.25.0" {
		t.Fatalf("unexpected explicit versionInfo: %+v", explicit)
	}
	wantStr := "midbox v0.2.0 (commit: 1234567, built: 2026-12-19T10:00:00Z, go1.25.0 " + runtime.GOOS + "/" + runtime.GOARCH + ")"
	if got := explicit.String(); got != wantStr {
		t.Fatalf("versionInfo.String() = %q, want %q", got, wantStr)
	}

	// 2. Fallback to VCS build info when ldflags are unset.
	fromVCS := resolveVersionInfo("0.2.0", "", "", bi)
	if fromVCS.Commit != "abcdef1-dirty" || fromVCS.BuildTime != "2026-01-01T00:00:00Z" {
		t.Fatalf("unexpected VCS fallback versionInfo: %+v", fromVCS)
	}

	// 3. Fallback to "unknown" when both ldflags and VCS info are absent.
	fromEmpty := resolveVersionInfo("0.2.0", "", "", nil)
	if fromEmpty.Commit != "unknown" || fromEmpty.BuildTime != "unknown" {
		t.Fatalf("unexpected empty fallback versionInfo: %+v", fromEmpty)
	}

	// 4. CLI output for --version, --version --json, and help version.
	origCommit, origBuildTime := commit, buildTime
	commit = "deadbee"
	buildTime = "2026-12-19T10:37:25Z"
	defer func() {
		commit = origCommit
		buildTime = origBuildTime
	}()

	run := func(args ...string) (int, string, string) {
		var outBuf, errBuf bytes.Buffer
		code := runCLI(args, ioStreams{in: strings.NewReader(""), out: &outBuf, err: &errBuf})
		return code, outBuf.String(), errBuf.String()
	}

	code, out, errOut := run("--version")
	if code != exitOK || errOut != "" {
		t.Fatalf("--version failed: code=%d err=%q", code, errOut)
	}
	if !strings.Contains(out, "midbox v"+version) || !strings.Contains(out, "commit: deadbee") || !strings.Contains(out, "built: 2026-12-19T10:37:25Z") {
		t.Fatalf("unexpected --version output: %q", out)
	}

	code, out, errOut = run("--version", "--json")
	if code != exitOK || errOut != "" {
		t.Fatalf("--version --json failed: code=%d err=%q", code, errOut)
	}
	var gotJSON versionInfo
	if err := json.Unmarshal([]byte(out), &gotJSON); err != nil {
		t.Fatalf("invalid version JSON: %v\n%s", err, out)
	}
	if gotJSON.Version != version || gotJSON.Commit != "deadbee" || gotJSON.BuildTime != "2026-12-19T10:37:25Z" || gotJSON.Platform != runtime.GOOS+"/"+runtime.GOARCH {
		t.Fatalf("unexpected version JSON: %+v", gotJSON)
	}
}

func TestDefaultConfigPathPrecedence(t *testing.T) {
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	// Resolve symlinks (e.g. /var -> /private/var on macOS) to match os.Getwd().
	if resolved, err := filepath.EvalSymlinks(tmp); err == nil {
		tmp = resolved
	}
	if err := os.Chdir(tmp); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	t.Setenv("MIDBOX_CONFIG", "")
	t.Setenv("MIDBOX_HOME", "")

	// Fresh directory -> ./.midbox/midbox.json
	if got, want := defaultConfigPath(), filepath.Join(tmp, ".midbox", "midbox.json"); got != want {
		t.Fatalf("defaultConfigPath() = %q, want %q", got, want)
	}
	// resolveDataDir follows ./.midbox/data
	if got, want := resolveDataDir("", ""), filepath.Join(tmp, ".midbox", "data"); got != want {
		t.Fatalf("resolveDataDir() = %q, want %q", got, want)
	}
	// resolvePIDFile follows ./.midbox/data/midbox.pid
	if got, want := resolvePIDFile("", "", ""), filepath.Join(tmp, ".midbox", "data", "midbox.pid"); got != want {
		t.Fatalf("resolvePIDFile() = %q, want %q", got, want)
	}

	// MIDBOX_HOME redirects unified directory
	customHome := filepath.Join(tmp, "custom-home")
	t.Setenv("MIDBOX_HOME", customHome)
	if got, want := defaultConfigPath(), filepath.Join(customHome, "midbox.json"); got != want {
		t.Fatalf("MIDBOX_HOME defaultConfigPath() = %q, want %q", got, want)
	}
	if got, want := resolveDataDir("", ""), filepath.Join(customHome, "data"); got != want {
		t.Fatalf("MIDBOX_HOME resolveDataDir() = %q, want %q", got, want)
	}

	// MIDBOX_CONFIG overrides MIDBOX_HOME
	explicitCfg := filepath.Join(tmp, "explicit.json")
	t.Setenv("MIDBOX_CONFIG", explicitCfg)
	if got := defaultConfigPath(); got != explicitCfg {
		t.Fatalf("MIDBOX_CONFIG defaultConfigPath() = %q, want %q", got, explicitCfg)
	}
}

func itoa(n int) string {
	return strconvItoa(n)
}

func strconvItoa(n int) string {
	// Keep helper self-contained without extra imports.
	if n == 0 {
		return "0"
	}
	var digits [20]byte
	i := len(digits)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		digits[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		digits[i] = '-'
	}
	return string(digits[i:])
}
