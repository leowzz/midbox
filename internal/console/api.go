package console

import (
	"context"
	"encoding/json"
	"io/fs"
	"net/http"
	"strings"
	"time"

	"github.com/leo/midbox/internal/console/web"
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
	webDir string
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

	// Projects
	mux.HandleFunc("GET /api/projects", s.handleListProjects)
	mux.HandleFunc("POST /api/projects", s.handleCreateProject)
	mux.HandleFunc("POST /api/projects/{name}/activate", s.handleActivateProject)
	mux.HandleFunc("DELETE /api/projects/{name}", s.handleDeleteProject)

	// Services lifecycle & inspection
	mux.HandleFunc("GET /api/services", s.handleListServices)
	mux.HandleFunc("POST /api/services/{type}/start", s.handleStartService)
	mux.HandleFunc("POST /api/services/{type}/stop", s.handleStopService)
	mux.HandleFunc("POST /api/services/{type}/restart", s.handleRestartService)
	mux.HandleFunc("PUT /api/services/{type}/config", s.handleUpdateServiceConfig)
	mux.HandleFunc("POST /api/services/{type}/inspect", s.handleInspectService)

	// Web UI (local disk dir in dev mode, or embedded single-binary assets by default)
	var webHandler http.Handler
	if cfg.webDir != "" {
		fsHandler := http.FileServer(http.Dir(cfg.webDir))
		webHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			fsHandler.ServeHTTP(w, r)
		})
	} else if staticFS, err := fs.Sub(web.Assets, "."); err == nil {
		webHandler = http.FileServer(http.FS(staticFS))
	}
	if webHandler != nil {
		mux.Handle("/", webHandler)
	}

	s.httpServer = &http.Server{
		Addr:              addr,
		Handler:           withCORS(mux),
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s
}

// ListenAndServe starts the console HTTP server.
func (s *Server) ListenAndServe() error {
	return s.httpServer.ListenAndServe()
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

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.supervisor.Overview())
}

func (s *Server) handleCatalog(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"registered": s.supervisor.Registry().List(),
		"planned": []map[string]any{
			{"type": "s3", "display_name": "S3 / Object Storage", "category": "storage", "engine": "Pebble Metadata + Local FS", "protocol": "S3 HTTP", "default_port": 9000},
			{"type": "mysql", "display_name": "MySQL", "category": "database", "engine": "SQLite WAL + Group Commit", "protocol": "MySQL Wire", "default_port": 3306},
			{"type": "postgres", "display_name": "PostgreSQL", "category": "database", "engine": "SQLite WAL + PG Rewrite", "protocol": "PG Wire v3", "default_port": 5432},
			{"type": "mongo", "display_name": "MongoDB", "category": "database", "engine": "SQLite JSONB + Index Pushdown", "protocol": "OP_MSG / BSON", "default_port": 27017},
			{"type": "es", "display_name": "Elasticsearch", "category": "search", "engine": "Bleve Inverted Index", "protocol": "ES HTTP JSON", "default_port": 9200},
			{"type": "kafka", "display_name": "Kafka", "category": "queue", "engine": "Segmented Append-Only Log", "protocol": "Kafka Wire", "default_port": 9092},
			{"type": "mqtt", "display_name": "MQTT Broker", "category": "queue", "engine": "Embedded Broker + Pebble", "protocol": "MQTT v3/v5", "default_port": 1883},
			{"type": "vector", "display_name": "Vector DB (Qdrant)", "category": "vector", "engine": "Embedded HNSW + Snapshot", "protocol": "Qdrant HTTP", "default_port": 6333},
		},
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
		Name        string `json:"name"`
		Description string `json:"description"`
		Activate    bool   `json:"activate"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	if err := s.supervisor.CreateProject(strings.TrimSpace(body.Name), strings.TrimSpace(body.Description)); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if body.Activate {
		_ = s.supervisor.SetActiveProject(strings.TrimSpace(body.Name))
	}
	writeJSON(w, http.StatusCreated, map[string]any{"status": "created", "name": body.Name})
}

func (s *Server) handleActivateProject(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := s.supervisor.SetActiveProject(name); err != nil {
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

func (s *Server) handleListServices(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	list, err := s.supervisor.ListServices(project)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"project":  project,
		"services": list,
	})
}

func (s *Server) handleStartService(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	svcType := r.PathValue("type")
	if err := s.supervisor.StartService(r.Context(), project, svcType); err != nil {
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "running", "project": project, "service": svcType})
}

func (s *Server) handleStopService(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	svcType := r.PathValue("type")
	if err := s.supervisor.StopService(r.Context(), project, svcType); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "stopped", "project": project, "service": svcType})
}

func (s *Server) handleRestartService(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	svcType := r.PathValue("type")
	if err := s.supervisor.RestartService(r.Context(), project, svcType); err != nil {
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "running", "project": project, "service": svcType})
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

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
