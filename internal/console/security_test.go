package console

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConsoleSecurityOriginPolicy(t *testing.T) {
	s := &Server{}
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	h := s.withSecurity(inner, serverConfig{})

	t.Run("allows no origin for CLI", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:20480/api/projects", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
	})

	t.Run("allows loopback dev server origin", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:20480/api/projects", nil)
		req.Header.Set("Origin", "http://localhost:5173")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:5173" {
			t.Fatalf("expected echoed loopback origin, got %q", got)
		}
	})

	t.Run("blocks untrusted cross-origin mutation", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:20480/api/projects", nil)
		req.Header.Set("Origin", "https://evil.example")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected 403, got %d", rec.Code)
		}
	})

	t.Run("blocks untrusted preflight", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodOptions, "http://127.0.0.1:20480/api/projects", nil)
		req.Header.Set("Origin", "https://evil.example")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected 403, got %d", rec.Code)
		}
	})

	t.Run("allows explicitly whitelisted origin", func(t *testing.T) {
		h2 := s.withSecurity(inner, serverConfig{allowedOrigins: []string{"https://nas.home.arpa"}})
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:20480/api/projects", nil)
		req.Header.Set("Origin", "https://nas.home.arpa")
		rec := httptest.NewRecorder()
		h2.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
	})
}

func TestConsoleSecurityAuthToken(t *testing.T) {
	s := &Server{}
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	h := s.withSecurity(inner, serverConfig{authToken: "s3cr3t"})

	// Health stays open for readiness probes.
	reqHealth := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:20480/api/health", nil)
	recHealth := httptest.NewRecorder()
	h.ServeHTTP(recHealth, reqHealth)
	if recHealth.Code != http.StatusOK {
		t.Fatalf("expected /api/health 200, got %d", recHealth.Code)
	}

	// Unauthenticated API request rejected.
	reqNoAuth := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:20480/api/services", nil)
	recNoAuth := httptest.NewRecorder()
	h.ServeHTTP(recNoAuth, reqNoAuth)
	if recNoAuth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", recNoAuth.Code)
	}

	// Bearer token accepted.
	reqBearer := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:20480/api/services", nil)
	reqBearer.Header.Set("Authorization", "Bearer s3cr3t")
	recBearer := httptest.NewRecorder()
	h.ServeHTTP(recBearer, reqBearer)
	if recBearer.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", recBearer.Code)
	}
}
