package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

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
	if base != "http://127.0.0.1:8080" || disp != "127.0.0.1:8080" {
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
		"MQTT_URL":                    "mqtt://u:p@127.0.0.1:1883",
		"MQTT_WS_URL":                 "ws://u:p@127.0.0.1:1883/mqtt",
		"SMTP_HOST":                   "127.0.0.1",
		"SMTP_PORT":                   "1025",
		"SMTP_URL":                    "smtp://127.0.0.1:1025",
		"AMQP_URL":                    "amqp://guest:guest@127.0.0.1:5672/",
		"RABBITMQ_URL":                "amqp://guest:guest@127.0.0.1:5672/",
		"NATS_URL":                    "nats://tok123@127.0.0.1:4222",
		"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:4318",
		"OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
	}
	for k, want := range checks {
		if kv[k] != want {
			t.Fatalf("env %s = %q, want %q", k, kv[k], want)
		}
	}
	if !strings.HasPrefix(kv["REDIS_URL"], "redis://:") || !strings.HasSuffix(kv["REDIS_URL"], "@127.0.0.1:6379/0") {
		t.Fatalf("unexpected REDIS_URL: %q", kv["REDIS_URL"])
	}

	// Shell single-quote escaping test.
	quoted := shellSingleQuote("a'b$c")
	if quoted != `'a'\''b$c'` {
		t.Fatalf("shellSingleQuote got %q", quoted)
	}
}

func TestOfflineCommandsAndErrors(t *testing.T) {
	run := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		code := runCLI(args, ioStreams{in: strings.NewReader(""), out: &out, err: &errBuf})
		return code, out.String(), errBuf.String()
	}

	// version
	code, out, _ := run("version")
	if code != exitOK || !strings.Contains(out, "midbox v") {
		t.Fatalf("version failed: code=%d out=%q", code, out)
	}
	code, out, _ = run("-v")
	if code != exitOK || !strings.Contains(out, "midbox v") {
		t.Fatalf("-v failed: code=%d out=%q", code, out)
	}

	// list --json
	code, out, errOut := run("list", "--json")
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
	binName := "midbox"
	if runtime.GOOS == "windows" {
		binName = "midbox.exe"
	}
	binPath := filepath.Join(tmp, binName)

	buildCmd := exec.Command("go", "build", "-o", binPath, ".")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build midbox failed: %v\n%s", err, string(out))
	}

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

	// 6. Config get & config set (port + password option with single quote for shell-escaping test).
	cfgGetOut := mustRun("config", "get", "redis", "--json")
	if !strings.Contains(cfgGetOut, `"option_specs"`) {
		t.Fatalf("unexpected config get output: %s", cfgGetOut)
	}
	cfgSetOut := mustRun("config", "set", "redis", "--port", itoa(redisPort2), "--set", "password=s'ecret", "--json")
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
	if !strings.Contains(envExport, `export REDIS_URL='redis://:s%27ecret@127.0.0.1:`+itoa(redisPort2)+`/0'`) &&
		!strings.Contains(envExport, `export REDIS_URL='redis://:s'\''ecret@127.0.0.1:`+itoa(redisPort2)+`/0'`) {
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
