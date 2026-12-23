package smoke

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/leo/midbox/internal/config"
	"github.com/leo/midbox/internal/console"
	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/services/es"
	"github.com/leo/midbox/internal/services/kafka"
	"github.com/leo/midbox/internal/services/livekit"
	"github.com/leo/midbox/internal/services/llmproxy"
	"github.com/leo/midbox/internal/services/mongo"
	"github.com/leo/midbox/internal/services/mqtt"
	"github.com/leo/midbox/internal/services/mysql"
	"github.com/leo/midbox/internal/services/nacos"
	"github.com/leo/midbox/internal/services/nats"
	"github.com/leo/midbox/internal/services/otlp"
	"github.com/leo/midbox/internal/services/postgres"
	"github.com/leo/midbox/internal/services/rabbitmq"
	"github.com/leo/midbox/internal/services/redis"
	"github.com/leo/midbox/internal/services/s3"
	"github.com/leo/midbox/internal/services/smtp"
	"github.com/leo/midbox/internal/services/webhook"
)

// smokeEnv hosts an isolated, real MidBox control plane (Supervisor + Console HTTP Server)
// backed by t.TempDir() and ephemeral free TCP ports.
type smokeEnv struct {
	t          *testing.T
	tempDir    string
	cfgMgr     *config.Manager
	sup        *core.Supervisor
	srv        *console.Server
	consoleURL string
	httpClient *http.Client
	ports      map[string]int
}

func allocFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func buildSmokeRegistry() *core.Registry {
	reg := core.NewRegistry()
	reg.MustRegister(redis.New)
	reg.MustRegister(s3.New)
	reg.MustRegister(kafka.New)
	reg.MustRegister(mqtt.New)
	reg.MustRegister(es.New)
	reg.MustRegister(mongo.New)
	reg.MustRegister(smtp.New)
	reg.MustRegister(rabbitmq.New)
	reg.MustRegister(nats.New)
	reg.MustRegister(nacos.New)
	reg.MustRegister(otlp.New)
	reg.MustRegister(postgres.New)
	reg.MustRegister(mysql.New)
	reg.MustRegister(livekit.New)
	reg.MustRegister(webhook.New)
	reg.MustRegister(llmproxy.New)
	return reg
}

// startEnv boots a clean Supervisor (all registered middlewares) + Console HTTP server
// on ephemeral ports using an isolated t.TempDir().
func startEnv(t *testing.T) *smokeEnv {
	t.Helper()

	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "midbox.json")
	dataDir := filepath.Join(tmp, "data")
	consolePort := allocFreePort(t)
	consoleAddr := fmt.Sprintf("127.0.0.1:%d", consolePort)

	cfgMgr, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("load smoke config: %v", err)
	}
	if err := cfgMgr.Update(func(c *config.Config) error {
		c.ConsoleAddr = consoleAddr
		c.DataDir = dataDir
		c.ActiveProject = "default"
		// Disable default auto-enabled services so each test starts only what it needs on ephemeral ports.
		if p, ok := c.Projects["default"]; ok {
			for k, sc := range p.Services {
				sc.Enabled = false
				p.Services[k] = sc
			}
			c.Projects["default"] = p
		}
		return nil
	}); err != nil {
		t.Fatalf("init smoke config: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg := buildSmokeRegistry()
	sup := core.NewSupervisor(cfgMgr, reg, logger, "smoke-test")
	srv := console.NewServer(consoleAddr, sup)

	serveErr := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
		}
	}()

	env := &smokeEnv{
		t:          t,
		tempDir:    tmp,
		cfgMgr:     cfgMgr,
		sup:        sup,
		srv:        srv,
		consoleURL: "http://" + consoleAddr,
		httpClient: &http.Client{Timeout: 60 * time.Second},
		ports:      make(map[string]int),
	}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		sup.Shutdown(ctx)
		env.httpClient.CloseIdleConnections()
	})

	// Wait until /api/health responds 200 OK.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-serveErr:
			t.Fatalf("console server exited early: %v", err)
		default:
		}
		resp, err := env.httpClient.Get(env.consoleURL + "/api/health")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return env
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("console server at %s did not become healthy in time", env.consoleURL)
	return nil
}

func (e *smokeEnv) apiRequest(t *testing.T, method, path string, body any) (int, []byte, map[string]any) {
	t.Helper()
	var reqBody io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request %s %s: %v", method, path, err)
		}
		reqBody = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, e.consoleURL+path, reqBody)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, path, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := e.httpClient.Do(req)
	if err != nil {
		t.Fatalf("http %s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response %s %s: %v", method, path, err)
	}
	var decoded map[string]any
	_ = json.Unmarshal(data, &decoded)
	return resp.StatusCode, data, decoded
}

func (e *smokeEnv) apiGet(t *testing.T, path string) (int, map[string]any) {
	t.Helper()
	status, _, decoded := e.apiRequest(t, http.MethodGet, path, nil)
	return status, decoded
}

func (e *smokeEnv) apiPost(t *testing.T, path string, body any) (int, map[string]any) {
	t.Helper()
	status, _, decoded := e.apiRequest(t, http.MethodPost, path, body)
	return status, decoded
}

func (e *smokeEnv) apiPut(t *testing.T, path string, body any) (int, map[string]any) {
	t.Helper()
	status, _, decoded := e.apiRequest(t, http.MethodPut, path, body)
	return status, decoded
}

func (e *smokeEnv) apiDelete(t *testing.T, path string) (int, map[string]any) {
	t.Helper()
	status, _, decoded := e.apiRequest(t, http.MethodDelete, path, nil)
	return status, decoded
}

// startService configures an ephemeral port + options and starts svcType via the real Console API.
func (e *smokeEnv) startService(t *testing.T, svcType string, opts map[string]any) string {
	t.Helper()
	port, ok := e.ports[svcType]
	if !ok {
		port = allocFreePort(t)
		e.ports[svcType] = port
	}
	status, raw, _ := e.apiRequest(t, http.MethodPut, "/api/services/"+svcType+"/config", map[string]any{
		"host":    "127.0.0.1",
		"port":    port,
		"options": opts,
	})
	if status != http.StatusOK {
		t.Fatalf("configure %s on port %d failed (%d): %s", svcType, port, status, raw)
	}
	status, raw, _ = e.apiRequest(t, http.MethodPost, "/api/services/"+svcType+"/start", nil)
	if status != http.StatusOK {
		t.Fatalf("start %s failed (%d): %s", svcType, status, raw)
	}
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	waitTCPReady(t, addr)
	return addr
}

// updateServiceConfig updates options for svcType on its allocated ephemeral port (restarting if running).
func (e *smokeEnv) updateServiceConfig(t *testing.T, svcType string, opts map[string]any) string {
	t.Helper()
	port, ok := e.ports[svcType]
	if !ok {
		port = allocFreePort(t)
		e.ports[svcType] = port
	}
	status, raw, _ := e.apiRequest(t, http.MethodPut, "/api/services/"+svcType+"/config", map[string]any{
		"host":    "127.0.0.1",
		"port":    port,
		"options": opts,
	})
	if status != http.StatusOK {
		t.Fatalf("update config for %s failed (%d): %s", svcType, status, raw)
	}
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	waitTCPReady(t, addr)
	return addr
}

// stopService stops svcType via the real Console API.
func (e *smokeEnv) stopService(t *testing.T, svcType string) {
	t.Helper()
	status, raw, _ := e.apiRequest(t, http.MethodPost, "/api/services/"+svcType+"/stop", nil)
	if status != http.StatusOK {
		t.Fatalf("stop %s failed (%d): %s", svcType, status, raw)
	}
}

// restartService restarts svcType via the real Console API and waits until its TCP socket accepts connections.
func (e *smokeEnv) restartService(t *testing.T, svcType string) string {
	t.Helper()
	status, raw, _ := e.apiRequest(t, http.MethodPost, "/api/services/"+svcType+"/restart", nil)
	if status != http.StatusOK {
		t.Fatalf("restart %s failed (%d): %s", svcType, status, raw)
	}
	port, ok := e.ports[svcType]
	if !ok {
		t.Fatalf("service %s has no recorded ephemeral port", svcType)
	}
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	waitTCPReady(t, addr)
	return addr
}

// inspect invokes POST /api/services/{svcType}/inspect and asserts HTTP 200.
func (e *smokeEnv) inspect(t *testing.T, svcType, action string, params map[string]any) map[string]any {
	t.Helper()
	status, raw, decoded := e.apiRequest(t, http.MethodPost, "/api/services/"+svcType+"/inspect", map[string]any{
		"action": action,
		"params": params,
	})
	if status != http.StatusOK {
		t.Fatalf("inspect %s.%s failed (%d): %s", svcType, action, status, raw)
	}
	return decoded
}

func waitTCPReady(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("service at %s did not accept TCP connections in time", addr)
}
