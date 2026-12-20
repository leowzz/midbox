package console

import (
	"crypto/subtle"
	"net"
	"net/http"
	"net/url"
	"strings"
)

// WithAuthToken requires a bearer or X-Midbox-Token header for all /api/*
// endpoints (except /api/health) when token is non-empty.
func WithAuthToken(token string) ServerOption {
	return func(c *serverConfig) {
		c.authToken = strings.TrimSpace(token)
	}
}

// WithAllowedOrigins configures extra CORS origins permitted to access the
// console API in addition to same-origin and loopback origins.
func WithAllowedOrigins(origins []string) ServerOption {
	return func(c *serverConfig) {
		for _, o := range origins {
			o = strings.TrimRight(strings.TrimSpace(o), "/")
			if o != "" {
				c.allowedOrigins = append(c.allowedOrigins, o)
			}
		}
	}
}

func (s *Server) withSecurity(next http.Handler, cfg serverConfig) http.Handler {
	allowedSet := make(map[string]struct{}, len(cfg.allowedOrigins))
	allowAny := false
	for _, o := range cfg.allowedOrigins {
		if o == "*" {
			allowAny = true
			continue
		}
		allowedSet[strings.ToLower(o)] = struct{}{}
	}
	authToken := cfg.authToken

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := strings.TrimSpace(r.Header.Get("Origin"))
		if origin != "" {
			if allowAny || isAllowedOrigin(origin, r.Host, allowedSet) {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Add("Vary", "Origin")
				w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, PATCH, OPTIONS")
				w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Midbox-Token, Midbox-Stop-Revision")
			} else {
				// Reject cross-origin preflight and cross-site state mutations from untrusted web pages.
				if r.Method == http.MethodOptions || (strings.HasPrefix(r.URL.Path, "/api/") && isMutatingMethod(r.Method)) {
					writeJSON(w, http.StatusForbidden, map[string]string{
						"error": "cross-origin request blocked by console origin policy",
					})
					return
				}
			}
		}

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		if authToken != "" && strings.HasPrefix(r.URL.Path, "/api/") && r.URL.Path != "/api/health" {
			if !matchAuthToken(r, authToken) {
				w.Header().Set("WWW-Authenticate", `Bearer realm="midbox"`)
				writeJSON(w, http.StatusUnauthorized, map[string]string{
					"error": "missing or invalid console token",
				})
				return
			}
		}

		next.ServeHTTP(w, r)
	})
}

func isMutatingMethod(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch:
		return true
	default:
		return false
	}
}

func isAllowedOrigin(origin, reqHost string, extra map[string]struct{}) bool {
	norm := strings.ToLower(strings.TrimRight(origin, "/"))
	if _, ok := extra[norm]; ok {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return false
	}
	if reqHost != "" && strings.EqualFold(u.Host, reqHost) {
		return true
	}
	host := u.Hostname()
	if strings.EqualFold(host, "localhost") {
		return true
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

func matchAuthToken(r *http.Request, expected string) bool {
	if tok := strings.TrimSpace(r.Header.Get("X-Midbox-Token")); tok != "" {
		return subtle.ConstantTimeCompare([]byte(tok), []byte(expected)) == 1
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		tok := strings.TrimSpace(auth[7:])
		return subtle.ConstantTimeCompare([]byte(tok), []byte(expected)) == 1
	}
	return false
}
