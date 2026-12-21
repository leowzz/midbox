package runtime

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSearchRemoteExtensionsCuratedAndPGXN(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/search/extensions" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"hits": []map[string]any{
					{
						"extension": "vector",
						"dist":      "vector",
						"version":   "1.0.0",
						"abstract":  "Open-source vector similarity search for Postgres",
						"user_name": "Andrew Kane",
					},
					{
						"extension": "vectorize",
						"dist":      "vectorize",
						"version":   "0.23.0",
						"abstract":  "The simplest way to do vector search on Postgres",
						"user_name": "Adam Hendel",
					},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	t.Setenv("MIDBOX_PGXN_BASE_URL", srv.URL)

	mgr := NewManager(t.TempDir())
	res, err := mgr.SearchRemoteExtensions(context.Background(), EnginePostgres, "17", "", "vect", true)
	if err != nil {
		t.Fatalf("SearchRemoteExtensions failed: %v", err)
	}
	if res.PGXNError != "" {
		t.Fatalf("expected no PGXN error, got %q", res.PGXNError)
	}

	byName := make(map[string]RemoteExtensionEntry)
	for _, item := range res.Items {
		byName[item.Name] = item
	}
	vec, ok := byName["vector"]
	if !ok {
		t.Fatalf("expected curated 'vector' in search results, got %+v", res.Items)
	}
	if vec.Source != "curated" || vec.Version != "1.0.0" {
		t.Fatalf("expected curated vector enriched with PGXN version 1.0.0, got %+v", vec)
	}
	if _, ok := byName["vectorize"]; !ok {
		t.Fatalf("expected PGXN hit 'vectorize' in search results, got %+v", res.Items)
	}
}

func TestInstallRemoteExtensionFromMockPGXNPureSQL(t *testing.T) {
	var zipBuf bytes.Buffer
	zw := zip.NewWriter(&zipBuf)
	f1, _ := zw.Create("myext-0.1.0/myext.control")
	_, _ = f1.Write([]byte("default_version = '0.1.0'\ncomment = 'mock pure sql ext'\n"))
	f2, _ := zw.Create("myext-0.1.0/myext--0.1.0.sql")
	_, _ = f2.Write([]byte("-- mock sql\n"))
	_ = zw.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/dist/myext.json":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"version": "0.1.0",
				"releases": map[string]any{
					"stable": []map[string]any{{"version": "0.1.0"}},
				},
			})
		case "/dist/myext/0.1.0/myext-0.1.0.zip":
			w.Header().Set("Content-Type", "application/zip")
			_, _ = w.Write(zipBuf.Bytes())
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	t.Setenv("MIDBOX_PGXN_BASE_URL", srv.URL)

	mgr := NewManager(t.TempDir())
	res, err := mgr.InstallRemoteExtension(context.Background(), EnginePostgres, "17", "", RemoteExtensionInstallRequest{
		Name: "myext",
		Dist: "myext",
	})
	if err != nil {
		t.Fatalf("InstallRemoteExtension failed: %v", err)
	}
	if res.Extension == nil || res.Extension.Name != "myext" {
		t.Fatalf("unexpected install result: %+v", res)
	}
	if res.BuildMethod != "prebuilt" {
		t.Fatalf("expected pure-SQL archive without Makefile to import as prebuilt, got %q", res.BuildMethod)
	}
}
