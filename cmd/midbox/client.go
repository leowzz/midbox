package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/leo/midbox/internal/config"
	"github.com/leo/midbox/internal/core"
)

const (
	exitOK    = 0
	exitErr   = 1
	exitUsage = 2
)

type ioStreams struct {
	in  io.Reader
	out io.Writer
	err io.Writer
}

type cliError struct {
	code int
	msg  string
}

func (e *cliError) Error() string { return e.msg }

func usageError(format string, args ...any) error {
	return &cliError{code: exitUsage, msg: fmt.Sprintf(format, args...)}
}

func runtimeError(format string, args ...any) error {
	return &cliError{code: exitErr, msg: fmt.Sprintf(format, args...)}
}

// wantsJSON performs a lightweight pre-parse scan of raw arguments so error output
// can honor --json even when flag parsing or subcommand dispatch fails.
// For `redis` and `pg`, scanning stops at the first non-flag token so command/SQL arguments
// like `--json` after the command/SQL do not toggle CLI JSON output.
func wantsJSON(cmd string, args []string) bool {
	stopAtPositional := cmd == "redis" || cmd == "pg"
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			return false
		}
		if stopAtPositional && (!strings.HasPrefix(a, "-") || a == "-") {
			return false
		}
		lower := strings.ToLower(a)
		if lower == "--json" || lower == "-json" || lower == "--json=true" || lower == "-json=true" {
			return true
		}
		if lower == "--format=json" || lower == "-format=json" {
			return true
		}
		if (lower == "--format" || lower == "-format") && i+1 < len(args) && strings.EqualFold(args[i+1], "json") {
			return true
		}
		if stopAtPositional && !strings.Contains(a, "=") {
			// Skip the value token of known value-taking flags on `midbox redis` / `midbox pg`.
			switch strings.TrimLeft(lower, "-") {
			case "db", "limit", "addr", "ns", "project", "config", "timeout", "i", "instance", "pid":
				i++
			}
		}
	}
	return false
}

// stringSliceFlag collects repeatable string flags (e.g. --set k=v or --param k=v).
type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringSliceFlag) Set(v string) error {
	*s = append(*s, v)
	return nil
}

// parseInterspersedFlags allows flags and positional arguments to appear in any order
// (e.g. `midbox start redis s3 --ns dev --json`), respecting `--` and bool flags.
func parseInterspersedFlags(fs *flag.FlagSet, args []string) ([]string, error) {
	fs.SetOutput(io.Discard)
	var flagArgs []string
	var posArgs []string

	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(tok, "-") || tok == "-" {
			posArgs = append(posArgs, tok)
			continue
		}

		trimmed := strings.TrimLeft(tok, "-")
		name := trimmed
		hasEq := false
		if eqIdx := strings.IndexByte(trimmed, '='); eqIdx >= 0 {
			name = trimmed[:eqIdx]
			hasEq = true
		}

		if name == "h" || name == "help" {
			flagArgs = append(flagArgs, tok)
			continue
		}

		f := fs.Lookup(name)
		if f == nil {
			// Pass unknown flags through so fs.Parse produces a standard error.
			flagArgs = append(flagArgs, tok)
			continue
		}

		if isBoolFlag(f) || hasEq {
			flagArgs = append(flagArgs, tok)
			continue
		}

		flagArgs = append(flagArgs, tok)
		if i+1 < len(args) {
			i++
			flagArgs = append(flagArgs, args[i])
		}
	}

	if err := fs.Parse(flagArgs); err != nil {
		return nil, err
	}
	posArgs = append(posArgs, fs.Args()...)
	return posArgs, nil
}

func isBoolFlag(f *flag.Flag) bool {
	type boolFlagger interface {
		IsBoolFlag() bool
	}
	bf, ok := f.Value.(boolFlagger)
	return ok && bf.IsBoolFlag()
}

type rootConfigMeta struct {
	ConsoleAddr   string `json:"console_addr"`
	DataDir       string `json:"data_dir"`
	ActiveProject string `json:"active_project"`
}

// readRootConfig reads console_addr / data_dir from an existing midbox.json without creating it.
func readRootConfig(path string) (rootConfigMeta, bool) {
	if strings.TrimSpace(path) == "" {
		return rootConfigMeta{}, false
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return rootConfigMeta{}, false
	}
	var meta rootConfigMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return rootConfigMeta{}, false
	}
	return meta, true
}

func defaultConfigPath() string {
	if env := strings.TrimSpace(os.Getenv("MIDBOX_CONFIG")); env != "" {
		return env
	}
	if home := strings.TrimSpace(os.Getenv("MIDBOX_HOME")); home != "" {
		return filepath.Join(home, config.DefaultConfigFileName)
	}
	wd, err := os.Getwd()
	if err != nil {
		return filepath.Join(config.DefaultStateDirName, config.DefaultConfigFileName)
	}
	return config.DefaultConfigPath(wd)
}

// pidFlagValue parses --pid and rejects specifying a target PID more than once
// (e.g. combining a leading PID prefix with an explicit --pid flag).
type pidFlagValue struct {
	target *int
	count  int
}

func (p *pidFlagValue) String() string {
	if p == nil || p.target == nil {
		return "0"
	}
	return strconv.Itoa(*p.target)
}

func (p *pidFlagValue) Set(s string) error {
	n, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil {
		return err
	}
	p.count++
	if p.count > 1 {
		return fmt.Errorf("cannot specify target PID more than once")
	}
	*p.target = n
	return nil
}

// commonClientFlags holds flags shared by all control-plane client commands.
type commonClientFlags struct {
	fs       *flag.FlagSet
	addr     string
	instance string
	pid      int
	ns       string
	project  string
	config   string
	jsonOut  bool
	timeout  time.Duration
}

func (c *commonClientFlags) register(fs *flag.FlagSet) {
	c.fs = fs
	fs.StringVar(&c.addr, "addr", "", "Control plane address or URL (env: MIDBOX_ADDR, default: "+config.DefaultConsoleAddr+")")
	fs.StringVar(&c.instance, "instance", "", "Target MidBox instance by PID, workdir, basename, or addr (env: MIDBOX_INSTANCE)")
	fs.StringVar(&c.instance, "i", "", "Alias for --instance")
	fs.Var(&pidFlagValue{target: &c.pid}, "pid", "Target MidBox instance by PID")
	fs.StringVar(&c.ns, "ns", "", "Target namespace (env: MIDBOX_NS, default: active namespace)")
	fs.StringVar(&c.project, "project", "", "Alias for --ns")
	fs.StringVar(&c.config, "config", "", "Path to midbox.json for console_addr lookup (env: MIDBOX_CONFIG)")
	fs.BoolVar(&c.jsonOut, "json", false, "Emit clean machine-readable JSON to stdout")
	fs.DurationVar(&c.timeout, "timeout", 15*time.Second, "HTTP request timeout")
}

func (c *commonClientFlags) applyPositionalTarget(pos []string) error {
	if len(pos) == 0 {
		return nil
	}
	if len(pos) > 1 {
		return usageError("expected at most 1 instance target, got %d: %s", len(pos), strings.Join(pos, " "))
	}
	addrSet, instanceSet, pidSet := c.visitedTargetFlags()
	if pidSet || instanceSet || addrSet {
		return usageError("cannot combine positional target with --instance/--pid/--addr")
	}
	target := strings.TrimSpace(pos[0])
	if target == "" {
		return usageError("invalid empty instance target")
	}
	c.instance = target
	return nil
}

func (c *commonClientFlags) visitedTargetFlags() (addrSet, instanceSet, pidSet bool) {
	if c.fs != nil {
		c.fs.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "addr":
				addrSet = true
			case "instance", "i":
				instanceSet = true
			case "pid":
				pidSet = true
			}
		})
	}
	if strings.TrimSpace(c.addr) != "" {
		addrSet = true
	}
	if strings.TrimSpace(c.instance) != "" {
		instanceSet = true
	}
	if c.pid != 0 {
		pidSet = true
	}
	return addrSet, instanceSet, pidSet
}

// resolveAddr resolves address with priority:
// --addr flag > MIDBOX_ADDR env > console_addr in --config / MIDBOX_CONFIG / MIDBOX_HOME / ./.midbox/midbox.json > 127.0.0.1:20480.
func resolveConsoleAddr(addrFlag, configFlag string) (baseURL string, displayAddr string) {
	raw := strings.TrimSpace(addrFlag)
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv("MIDBOX_ADDR"))
	}
	if raw == "" {
		cfgPath := strings.TrimSpace(configFlag)
		if cfgPath == "" {
			cfgPath = defaultConfigPath()
		}
		if meta, ok := readRootConfig(cfgPath); ok && strings.TrimSpace(meta.ConsoleAddr) != "" {
			raw = strings.TrimSpace(meta.ConsoleAddr)
		}
	}
	if raw == "" {
		raw = config.DefaultConsoleAddr
	}
	return normalizeBaseURL(raw)
}

func stripURLScheme(raw string) string {
	raw = strings.TrimSpace(raw)
	if strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://") {
		if u, err := url.Parse(raw); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return raw
}

func normalizeBaseURL(raw string) (baseURL string, displayAddr string) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "http://" + config.DefaultConsoleAddr, config.DefaultConsoleAddr
	}
	if strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://") {
		u, err := url.Parse(raw)
		if err == nil && u.Host != "" {
			host := u.Hostname()
			port := u.Port()
			if host == "" || host == "0.0.0.0" || host == "::" {
				if port != "" {
					u.Host = net.JoinHostPort("127.0.0.1", port)
				} else {
					u.Host = "127.0.0.1"
				}
			}
			clean := strings.TrimRight(u.String(), "/")
			return clean, u.Host
		}
		clean := strings.TrimRight(raw, "/")
		return clean, strings.TrimPrefix(strings.TrimPrefix(clean, "https://"), "http://")
	}

	if strings.HasPrefix(raw, ":") {
		addr := "127.0.0.1" + raw
		return "http://" + addr, addr
	}

	if h, p, err := net.SplitHostPort(raw); err == nil {
		if h == "" || h == "0.0.0.0" || h == "::" {
			h = "127.0.0.1"
		}
		joined := net.JoinHostPort(h, p)
		return "http://" + joined, joined
	}

	return "http://" + raw, raw
}

func (c *commonClientFlags) resolveAddr() (string, string) {
	return resolveConsoleAddr(c.addr, c.config)
}

func (c *commonClientFlags) resolveNS() string {
	if s := strings.TrimSpace(c.ns); s != "" {
		return s
	}
	if s := strings.TrimSpace(c.project); s != "" {
		return s
	}
	return strings.TrimSpace(os.Getenv("MIDBOX_NS"))
}

func (c *commonClientFlags) resolveTargetAddr(ctx context.Context) (string, string, error) {
	addrSet, instanceSet, pidSet := c.visitedTargetFlags()
	instSel := strings.TrimSpace(c.instance)
	addrFlag := strings.TrimSpace(c.addr)

	if pidSet && c.pid <= 0 {
		return "", "", usageError("invalid --pid %d (must be positive)", c.pid)
	}
	if instanceSet && instSel == "" {
		return "", "", usageError("invalid empty --instance selector")
	}
	if pidSet && instanceSet {
		return "", "", usageError("cannot specify both --pid and --instance")
	}
	if (pidSet || instanceSet) && addrSet {
		return "", "", usageError("cannot combine --addr with --instance/--pid")
	}
	if addrFlag != "" {
		base, disp := normalizeBaseURL(addrFlag)
		return base, disp, nil
	}
	if pidSet || instanceSet {
		inst, _, err := resolveInstanceSelector(ctx, instSel, c.pid, true)
		if err != nil {
			return "", "", runtimeError("%v", err)
		}
		base, disp := normalizeBaseURL(inst.Addr)
		return base, disp, nil
	}
	if strings.TrimSpace(os.Getenv("MIDBOX_ADDR")) == "" {
		if envInst := strings.TrimSpace(os.Getenv("MIDBOX_INSTANCE")); envInst != "" {
			inst, _, err := resolveInstanceSelector(ctx, envInst, 0, true)
			if err != nil {
				return "", "", runtimeError("%v", err)
			}
			base, disp := normalizeBaseURL(inst.Addr)
			return base, disp, nil
		}
	}
	base, disp := resolveConsoleAddr(c.addr, c.config)
	return base, disp, nil
}

func (c *commonClientFlags) newClient() (*apiClient, error) {
	baseURL, displayAddr, err := c.resolveTargetAddr(context.Background())
	if err != nil {
		return nil, err
	}
	timeout := c.timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	return newAPIClient(baseURL, displayAddr, timeout), nil
}

// apiClient talks to the MidBox control-plane REST API.
type apiClient struct {
	baseURL     string
	displayAddr string
	httpClient  *http.Client
}

func newAPIClient(baseURL, displayAddr string, timeout time.Duration) *apiClient {
	return &apiClient{
		baseURL:     strings.TrimRight(baseURL, "/"),
		displayAddr: displayAddr,
		httpClient:  &http.Client{Timeout: timeout},
	}
}

type apiError struct {
	Status int
	Msg    string
}

func (e *apiError) Error() string {
	return e.Msg
}

func (c *apiClient) endpoint(path string, query url.Values) string {
	full := c.baseURL + path
	if len(query) > 0 {
		full += "?" + query.Encode()
	}
	return full
}

func projectQuery(ns string) url.Values {
	if strings.TrimSpace(ns) == "" {
		return nil
	}
	q := url.Values{}
	q.Set("project", strings.TrimSpace(ns))
	return q
}

func (c *apiClient) doJSON(ctx context.Context, method, path string, query url.Values, reqBody any, out any) error {
	var bodyReader io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.endpoint(path, query), bodyReader)
	if err != nil {
		return err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("cannot reach midbox at %s: %w (is midbox running? try 'midbox up')", c.baseURL, err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response from %s: %w", path, err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errPayload struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(raw, &errPayload) == nil && errPayload.Error != "" {
			return &apiError{Status: resp.StatusCode, Msg: errPayload.Error}
		}
		msg := strings.TrimSpace(string(raw))
		if msg == "" {
			msg = http.StatusText(resp.StatusCode)
		}
		return &apiError{Status: resp.StatusCode, Msg: fmt.Sprintf("HTTP %d: %s", resp.StatusCode, msg)}
	}

	if out == nil {
		return nil
	}
	if rawPtr, ok := out.(*json.RawMessage); ok {
		trimmed := bytes.TrimSpace(raw)
		cp := make([]byte, len(trimmed))
		copy(cp, trimmed)
		*rawPtr = cp
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("decode response from %s: %w", path, err)
	}
	return nil
}

type servicesListResponse struct {
	Project     string                 `json:"project"`
	Services    []core.ServiceSnapshot `json:"services"`
	MountedDirs map[string]string      `json:"mounted_dirs,omitempty"`
}

type projectsListResponse struct {
	Active   string                `json:"active"`
	Projects []core.ProjectSummary `json:"projects"`
}

func (c *apiClient) Health(ctx context.Context) error {
	var res struct {
		Status string `json:"status"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/api/health", nil, nil, &res); err != nil {
		return err
	}
	if res.Status != "ok" {
		return fmt.Errorf("unhealthy status: %q", res.Status)
	}
	return nil
}

func (c *apiClient) Overview(ctx context.Context) (core.SystemOverview, error) {
	var out core.SystemOverview
	err := c.doJSON(ctx, http.MethodGet, "/api/overview", nil, nil, &out)
	return out, err
}

func (c *apiClient) ListProjects(ctx context.Context) (projectsListResponse, error) {
	var out projectsListResponse
	err := c.doJSON(ctx, http.MethodGet, "/api/projects", nil, nil, &out)
	return out, err
}

func (c *apiClient) CreateProject(ctx context.Context, name, description string, enabled []string, activate bool) (map[string]any, error) {
	var out map[string]any
	body := map[string]any{
		"name":             name,
		"description":      description,
		"activate":         activate,
		"enabled_services": enabled,
	}
	err := c.doJSON(ctx, http.MethodPost, "/api/projects", nil, body, &out)
	return out, err
}

func (c *apiClient) ActivateProject(ctx context.Context, name string) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodPost, "/api/projects/"+url.PathEscape(name)+"/activate", nil, nil, &out)
	return out, err
}

func (c *apiClient) DeleteProject(ctx context.Context, name string, purge bool) (map[string]any, error) {
	var q url.Values
	if purge {
		q = url.Values{"purge": []string{"true"}}
	}
	var out map[string]any
	err := c.doJSON(ctx, http.MethodDelete, "/api/projects/"+url.PathEscape(name), q, nil, &out)
	return out, err
}

func (c *apiClient) ListServices(ctx context.Context, ns string) (servicesListResponse, error) {
	var out servicesListResponse
	err := c.doJSON(ctx, http.MethodGet, "/api/services", projectQuery(ns), nil, &out)
	return out, err
}

func (c *apiClient) StartAll(ctx context.Context, ns string) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodPost, "/api/services/start-all", projectQuery(ns), nil, &out)
	return out, err
}

func (c *apiClient) StopAll(ctx context.Context, ns string) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodPost, "/api/services/stop-all", projectQuery(ns), nil, &out)
	return out, err
}

func (c *apiClient) StartService(ctx context.Context, ns, svc string) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodPost, "/api/services/"+url.PathEscape(svc)+"/start", projectQuery(ns), nil, &out)
	return out, err
}

func (c *apiClient) StopService(ctx context.Context, ns, svc string) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodPost, "/api/services/"+url.PathEscape(svc)+"/stop", projectQuery(ns), nil, &out)
	return out, err
}

func (c *apiClient) DisableService(ctx context.Context, ns, svc string) (map[string]any, error) {
	q := projectQuery(ns)
	if q == nil {
		q = url.Values{}
	}
	q.Set("disable", "true")
	var out map[string]any
	err := c.doJSON(ctx, http.MethodPost, "/api/services/"+url.PathEscape(svc)+"/stop", q, nil, &out)
	return out, err
}

func (c *apiClient) RestartService(ctx context.Context, ns, svc string) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodPost, "/api/services/"+url.PathEscape(svc)+"/restart", projectQuery(ns), nil, &out)
	return out, err
}

func (c *apiClient) UpdateServiceConfig(ctx context.Context, ns, svc, host string, port int, options map[string]any) (map[string]any, error) {
	var out map[string]any
	body := map[string]any{
		"host":    host,
		"port":    port,
		"options": options,
	}
	err := c.doJSON(ctx, http.MethodPut, "/api/services/"+url.PathEscape(svc)+"/config", projectQuery(ns), body, &out)
	return out, err
}

func (c *apiClient) Inspect(ctx context.Context, ns, svc, action string, params map[string]any) (json.RawMessage, error) {
	if params == nil {
		params = map[string]any{}
	}
	var out json.RawMessage
	body := map[string]any{
		"action": action,
		"params": params,
	}
	err := c.doJSON(ctx, http.MethodPost, "/api/services/"+url.PathEscape(svc)+"/inspect", projectQuery(ns), body, &out)
	return out, err
}

// writePrettyJSON writes cleanly indented JSON without escaping HTML characters.
func writePrettyJSON(w io.Writer, v any) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return err
	}
	_, err := w.Write(buf.Bytes())
	return err
}

func writeErrorOutput(w io.Writer, jsonOut bool, err error) {
	if err == nil || strings.TrimSpace(err.Error()) == "" {
		return
	}
	if jsonOut {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		_ = enc.Encode(map[string]string{"error": err.Error()})
		_, _ = w.Write(buf.Bytes())
		return
	}
	_, _ = fmt.Fprintf(w, "error: %s\n", err.Error())
}

func exitCodeForError(err error) int {
	if err == nil {
		return exitOK
	}
	var ce *cliError
	if errors.As(err, &ce) && ce.code != 0 {
		return ce.code
	}
	return exitErr
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	seen := make(map[string]struct{})
	var out []string
	for _, part := range strings.Split(raw, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		if _, dup := seen[p]; dup {
			continue
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	return out
}

func parseParamValue(raw string) any {
	trimmed := strings.TrimSpace(raw)
	switch trimmed {
	case "true":
		return true
	case "false":
		return false
	case "null":
		return nil
	}
	if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[' || trimmed[0] == '"') {
		var v any
		if err := json.Unmarshal([]byte(trimmed), &v); err == nil {
			return v
		}
	}
	if trimmed != "" && !hasLeadingZeroNumber(trimmed) {
		if n, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
			return n
		}
		if f, err := strconv.ParseFloat(trimmed, 64); err == nil && !strings.EqualFold(trimmed, "nan") && !strings.EqualFold(trimmed, "inf") && !strings.EqualFold(trimmed, "+inf") && !strings.EqualFold(trimmed, "-inf") {
			return f
		}
	}
	return raw
}

func hasLeadingZeroNumber(s string) bool {
	if strings.HasPrefix(s, "-") {
		s = s[1:]
	}
	return len(s) > 1 && s[0] == '0' && s[1] >= '0' && s[1] <= '9'
}
