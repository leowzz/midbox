package console

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
)

// Server serves the unified control plane REST API and embedded single-binary web UI.
type Server struct {
	supervisor *core.Supervisor
	httpServer *http.Server
}

// ServerOption configures optional behavior on the console Server.
type ServerOption func(*serverConfig)

type serverConfig struct {
	webDir         string
	authToken      string
	allowedOrigins []string
}

// WithWebDir serves console static assets directly from dir with no-store caching
// instead of the embedded filesystem, enabling instant UI refresh during development.
func WithWebDir(dir string) ServerOption {
	return func(c *serverConfig) {
		c.webDir = strings.TrimSpace(dir)
	}
}

// NewServer constructs the console HTTP server bound to addr.
func NewServer(addr string, sup *core.Supervisor, opts ...ServerOption) *Server {
	var cfg serverConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	s := &Server{supervisor: sup}
	mux := http.NewServeMux()

	// Control plane API
	mux.HandleFunc("GET /api/health", s.handleHealth)
	mux.HandleFunc("GET /api/overview", s.handleOverview)
	mux.HandleFunc("GET /api/catalog", s.handleCatalog)
	mux.HandleFunc("GET /api/tls/ca.crt", s.handleTLSCACert)

	// Projects / Namespaces
	mux.HandleFunc("GET /api/projects", s.handleListProjects)
	mux.HandleFunc("GET /api/projects/storage", s.handleProjectStorage)
	mux.HandleFunc("POST /api/projects", s.handleCreateProject)
	mux.HandleFunc("PUT /api/projects/{name}", s.handleUpdateProject)
	mux.HandleFunc("POST /api/projects/{name}/activate", s.handleActivateProject)
	mux.HandleFunc("POST /api/projects/{name}/fork", s.handleForkProject)
	mux.HandleFunc("GET /api/projects/{name}/mounts", s.handleListProjectMounts)
	mux.HandleFunc("PUT /api/projects/{name}/mounts/{alias}", s.handleSetProjectMount)
	mux.HandleFunc("DELETE /api/projects/{name}/mounts/{alias}", s.handleDeleteProjectMount)
	mux.HandleFunc("DELETE /api/projects/{name}", s.handleDeleteProject)
	mux.HandleFunc("DELETE /api/projects/orphaned-data/{name}", s.handleDeleteOrphanedProjectData)

	// World-state snapshots (namespace-wide coordinated snapshots)
	mux.HandleFunc("GET /api/world/snapshots", s.handleListWorldSnapshots)
	mux.HandleFunc("POST /api/world/snapshots", s.handleCreateWorldSnapshot)
	mux.HandleFunc("POST /api/world/snapshots/import", s.handleImportWorldSnapshot)
	mux.HandleFunc("POST /api/world/snapshots/{name}/apply", s.handleApplyWorldSnapshot)
	mux.HandleFunc("POST /api/world/snapshots/{name}/export", s.handleExportWorldSnapshot)
	mux.HandleFunc("DELETE /api/world/snapshots/{name}", s.handleDeleteWorldSnapshot)
	mux.HandleFunc("POST /api/world/diff", s.handleWorldDiff)
	mux.HandleFunc("POST /api/world/canaries", s.handleWorldCanaries)

	// Services lifecycle & inspection
	mux.HandleFunc("GET /api/services", s.handleListServices)
	mux.HandleFunc("POST /api/services/start-all", s.handleStartAllServices)
	mux.HandleFunc("POST /api/services/start-enabled", s.handleStartEnabledServices)
	mux.HandleFunc("POST /api/services/stop-all", s.handleStopAllServices)
	mux.HandleFunc("POST /api/services/{type}/start", s.handleStartService)
	mux.HandleFunc("POST /api/services/{type}/stop", s.handleStopService)
	mux.HandleFunc("POST /api/services/{type}/restart", s.handleRestartService)
	mux.HandleFunc("POST /api/services/{type}/startup/{action}", s.handleStartupControl)
	mux.HandleFunc("PUT /api/services/{type}/config", s.handleUpdateServiceConfig)
	mux.HandleFunc("POST /api/services/{type}/inspect", s.handleInspectService)

	// Web UI (local disk dir when --web-dir is set, or embedded React build in internal/console/dist)
	var webHandler http.Handler
	if cfg.webDir != "" {
		webHandler = spaHandler(os.DirFS(cfg.webDir), true)
	} else if staticFS, err := fs.Sub(DistFS, "dist"); err == nil {
		webHandler = spaHandler(staticFS, false)
	}
	if webHandler != nil {
		mux.Handle("/", webHandler)
	}

	s.httpServer = &http.Server{
		Addr:              addr,
		Handler:           s.withSecurity(s.withTelemetry(mux), cfg),
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s
}

// ListenAndServe starts the console HTTP/HTTPS auto-TLS server.
func (s *Server) ListenAndServe() error {
	addr := s.httpServer.Addr
	if addr == "" {
		addr = ":http"
	}
	rawLn, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	ln := core.WrapAutoTLSListener(rawLn, s.supervisor.ServerTLSConfig("http/1.1"))
	return s.httpServer.Serve(ln)
}

// Shutdown gracefully stops the HTTP server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpServer.Shutdown(ctx)
}

func (s *Server) resolveProject(r *http.Request) string {
	if p := strings.TrimSpace(r.URL.Query().Get("project")); p != "" {
		return p
	}
	return s.supervisor.ConfigSnapshot().ActiveProject
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

func (s *Server) handleTLSCACert(w http.ResponseWriter, r *http.Request) {
	pemBytes := s.supervisor.TLSCACertPEM()
	if len(pemBytes) == 0 {
		writeErr(w, http.StatusNotFound, "dev CA certificate unavailable")
		return
	}
	w.Header().Set("Content-Type", "application/x-pem-file")
	w.Header().Set("Content-Disposition", `attachment; filename="midbox-dev-ca.crt"`)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(pemBytes)
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.supervisor.Overview())
}

func (s *Server) handleCatalog(w http.ResponseWriter, r *http.Request) {
	registered := s.supervisor.Registry().List()
	registeredTypes := make(map[string]struct{}, len(registered))
	for _, meta := range registered {
		registeredTypes[meta.Type] = struct{}{}
	}
	roadmap := []map[string]any{
		{"type": "vector", "display_name": "Vector DB (Qdrant)", "category": "vector", "engine": "Embedded HNSW + Snapshot", "protocol": "Qdrant HTTP", "default_port": 6333, "workbench": "vector", "description": "Planned embedded vector similarity search engine with HNSW indexing and Qdrant HTTP API."},
	}
	planned := make([]map[string]any, 0, len(roadmap))
	for _, item := range roadmap {
		if typ, ok := item["type"].(string); ok {
			if _, exists := registeredTypes[typ]; exists {
				continue
			}
		}
		planned = append(planned, item)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"registered": registered,
		"planned":    planned,
	})
}

func (s *Server) handleListProjects(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"active":   s.supervisor.ConfigSnapshot().ActiveProject,
		"projects": s.supervisor.ListProjects(),
	})
}

func (s *Server) handleCreateProject(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name            string   `json:"name"`
		Description     string   `json:"description"`
		Activate        bool     `json:"activate"`
		Start           bool     `json:"start"`
		EnabledServices []string `json:"enabled_services"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	name := strings.TrimSpace(body.Name)
	desc := strings.TrimSpace(body.Description)
	if err := s.supervisor.CreateProjectWithServices(name, desc, body.EnabledServices); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if body.Activate {
		_ = s.supervisor.ActivateProject(r.Context(), name)
	} else if body.Start {
		_, _, _ = s.supervisor.StartEnabledServices(r.Context(), name)
	}
	writeJSON(w, http.StatusCreated, map[string]any{"status": "created", "name": name})
}

func (s *Server) handleUpdateProject(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var body struct {
		Description     *string   `json:"description"`
		EnabledServices *[]string `json:"enabled_services"`
		SyncRunning     bool      `json:"sync_running"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	if body.Description != nil {
		trimmed := strings.TrimSpace(*body.Description)
		body.Description = &trimmed
	}
	if err := s.supervisor.UpdateProject(r.Context(), name, body.Description, body.EnabledServices, body.SyncRunning); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "updated", "name": name})
}

func (s *Server) handleActivateProject(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := s.supervisor.ActivateProject(r.Context(), name); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"active": name})
}

func (s *Server) handleDeleteProject(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	purge := r.URL.Query().Get("purge") == "true"
	if err := s.supervisor.DeleteProject(r.Context(), name, purge); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": name})
}

func (s *Server) handleProjectStorage(w http.ResponseWriter, r *http.Request) {
	overview, err := s.supervisor.InspectProjectStorage()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, overview)
}

func (s *Server) handleDeleteOrphanedProjectData(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := s.supervisor.DeleteOrphanedProjectData(name); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": name})
}

func (s *Server) handleListServices(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	gen, _ := s.supervisor.ProjectGeneration(project)
	list, err := s.supervisor.ListServices(project)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	payload := map[string]any{
		"project":       project,
		"services":      list,
		"stop_revision": core.StopRevision(project, gen, list),
	}
	if mounts, mErr := s.supervisor.ListProjectMounts(project); mErr == nil && len(mounts) > 0 {
		payload["mounted_dirs"] = mounts
	}
	writeJSON(w, http.StatusOK, payload)
}

func (s *Server) handleStartAllServices(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	if isAsyncQuery(r) {
		started, starting, errs, err := s.supervisor.StartAllServicesAsync(r.Context(), project)
		if err != nil {
			writeErr(w, http.StatusNotFound, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":   "ok",
			"project":  project,
			"started":  started,
			"starting": starting,
			"errors":   errs,
		})
		return
	}
	started, errs, err := s.supervisor.StartAllServices(r.Context(), project)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "ok",
		"project": project,
		"started": started,
		"errors":  errs,
	})
}

func (s *Server) handleStopAllServices(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	revision := r.Header.Get("Midbox-Stop-Revision")
	if values := r.Header.Values("Midbox-Stop-Revision"); len(values) > 1 || (len(values) == 1 && revision == "") {
		writeErr(w, http.StatusBadRequest, "invalid stop revision")
		return
	}
	stopped, errs, err := s.supervisor.StopAllServicesIfCurrent(r.Context(), project, revision)
	if err == core.ErrStopScopeChanged {
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "ok",
		"project": project,
		"stopped": stopped,
		"errors":  errs,
	})
}

func isBoolQuery(r *http.Request, key string) bool {
	v := strings.ToLower(strings.TrimSpace(r.URL.Query().Get(key)))
	return v == "1" || v == "true"
}

func isAsyncQuery(r *http.Request) bool {
	return isBoolQuery(r, "async")
}

func (s *Server) handleStartService(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	svcType := r.PathValue("type")
	if isAsyncQuery(r) {
		alreadyRunning, err := s.supervisor.StartServiceAsync(project, svcType)
		if err != nil {
			writeErr(w, http.StatusConflict, err.Error())
			return
		}
		if alreadyRunning {
			writeJSON(w, http.StatusOK, map[string]any{"status": "running", "project": project, "service": svcType})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{"status": "starting", "project": project, "service": svcType})
		return
	}
	if err := s.supervisor.StartService(r.Context(), project, svcType); err != nil {
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "running", "project": project, "service": svcType})
}

func (s *Server) handleStopService(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	svcType := r.PathValue("type")
	var err error
	if isBoolQuery(r, "disable") {
		err = s.supervisor.DisableService(r.Context(), project, svcType)
	} else {
		err = s.supervisor.StopService(r.Context(), project, svcType)
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "stopped", "project": project, "service": svcType})
}

func (s *Server) handleRestartService(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	svcType := r.PathValue("type")
	if isAsyncQuery(r) {
		if err := s.supervisor.RestartServiceAsync(r.Context(), project, svcType); err != nil {
			writeErr(w, http.StatusConflict, err.Error())
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{"status": "starting", "project": project, "service": svcType})
		return
	}
	if err := s.supervisor.RestartService(r.Context(), project, svcType); err != nil {
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "running", "project": project, "service": svcType})
}

func (s *Server) handleStartupControl(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	svcType := r.PathValue("type")
	action := strings.ToLower(strings.TrimSpace(r.PathValue("action")))
	switch action {
	case "pause":
		if err := s.supervisor.PauseServiceStart(project, svcType); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "paused", "project": project, "service": svcType})
	case "cancel":
		if err := s.supervisor.CancelServiceStart(project, svcType); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "cancelled", "project": project, "service": svcType})
	case "resume", "retry":
		alreadyRunning, err := s.supervisor.StartServiceAsync(project, svcType)
		if err != nil {
			writeErr(w, http.StatusConflict, err.Error())
			return
		}
		if alreadyRunning {
			writeJSON(w, http.StatusOK, map[string]any{"status": "running", "project": project, "service": svcType})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{"status": "starting", "project": project, "service": svcType})
	default:
		writeErr(w, http.StatusBadRequest, fmt.Sprintf("unsupported startup action %q (expected pause, cancel, resume, retry)", action))
	}
}

func (s *Server) handleUpdateServiceConfig(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	svcType := r.PathValue("type")
	var body struct {
		Host    string         `json:"host"`
		Port    int            `json:"port"`
		Options map[string]any `json:"options"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	if isAsyncQuery(r) {
		restarting, err := s.supervisor.UpdateServiceConfigAsync(r.Context(), project, svcType, body.Host, body.Port, body.Options)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		status := "updated"
		code := http.StatusOK
		if restarting {
			status = "starting"
			code = http.StatusAccepted
		}
		writeJSON(w, code, map[string]any{"status": status})
		return
	}
	if err := s.supervisor.UpdateServiceConfig(r.Context(), project, svcType, body.Host, body.Port, body.Options); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "updated"})
}

func (s *Server) handleInspectService(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	svcType := r.PathValue("type")
	var body struct {
		Action string         `json:"action"`
		Params map[string]any `json:"params"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	res, err := s.supervisor.InspectService(r.Context(), project, svcType, body.Action, body.Params)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"error": msg})
}

func spaHandler(fsys fs.FS, noStore bool) http.Handler {
	fileServer := http.FileServer(http.FS(fsys))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
			writeErr(w, http.StatusNotFound, "not found")
			return
		}

		clean := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
		if clean == "" || clean == "." {
			clean = "index.html"
		}

		if info, err := fs.Stat(fsys, clean); clean != "index.html" && err == nil && !info.IsDir() {
			if noStore {
				w.Header().Set("Cache-Control", "no-store")
			} else if strings.HasPrefix(clean, "assets/") {
				w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
			}
			fileServer.ServeHTTP(w, r)
			return
		}

		// SPA fallback to index.html
		indexBytes, err := fs.ReadFile(fsys, "index.html")
		if err != nil {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("MidBox console UI is not built yet. Run `make build-ui` or use `make dev`.\n"))
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if noStore {
			w.Header().Set("Cache-Control", "no-store")
		} else {
			w.Header().Set("Cache-Control", "no-cache")
		}
		w.Header().Add("Vary", "X-Forwarded-Prefix")
		_, _ = w.Write(mountedIndex(indexBytes, r.Header.Get("X-Forwarded-Prefix")))
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Unwrap() http.ResponseWriter {
	return sr.ResponseWriter
}

func shouldTraceConsoleRequest(method, p string) bool {
	if !strings.HasPrefix(p, "/api/") {
		return false
	}
	// Skip read-only Console background polling endpoints so leaving the UI open
	// never floods OTLP self-monitoring traces or WAL storage.
	if method == http.MethodGet || method == http.MethodHead || method == http.MethodOptions {
		switch p {
		case "/api/health", "/api/overview", "/api/services", "/api/projects", "/api/catalog", "/api/events":
			return false
		}
	}
	// Skip workbench inspector polling calls (OTLP self-inspection and live stream/overview polls).
	if strings.HasPrefix(p, "/api/services/") && strings.HasSuffix(p, "/inspect") {
		return false
	}
	return true
}

func (s *Server) withTelemetry(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.supervisor == nil || !s.supervisor.TelemetryActive() || !shouldTraceConsoleRequest(r.Method, r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		traceID := core.NewTraceID()
		spanID := core.NewSpanID()
		ctx := core.ContextWithSpan(r.Context(), traceID, spanID)

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r.WithContext(ctx))

		end := time.Now()
		statusCode := "OK"
		if rec.status >= 500 {
			statusCode = "ERROR"
		}
		attrs := map[string]any{
			"http.method":      r.Method,
			"http.route":       r.URL.Path,
			"http.status_code": rec.status,
		}
		if r.URL.RawQuery != "" {
			attrs["url.query"] = r.URL.RawQuery
		}
		s.supervisor.EmitTelemetrySpan(core.TelemetrySpan{
			TraceID:           traceID,
			SpanID:            spanID,
			Name:              fmt.Sprintf("HTTP %s %s", r.Method, r.URL.Path),
			Kind:              "SERVER",
			Service:           "midbox",
			StartTimeUnixNano: start.UnixNano(),
			EndTimeUnixNano:   end.UnixNano(),
			StatusCode:        statusCode,
			Attributes:        attrs,
		})
	})
}
