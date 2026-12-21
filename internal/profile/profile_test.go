package profile

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestLoadManifestYAMLProfiles(t *testing.T) {
	yamlText := `
# MidBox declarative workspace manifest
profiles:
  memory-eval:
    namespace: eval
    description: "Memory eval stack"
    services:
      postgres:
        options:
          version: "18"
          database: iris_test
          extensions: vector,pg_trgm
          durability: fast
          max_connections: 100
      redis:
        enabled: true
        options:
          aof: true
    mounts:
      data_root: ./tmp/data_root
    init:
      - alembic upgrade head
      - "echo done # literal hash"
    snapshot: memory-seeded
`
	dir := t.TempDir()
	path := filepath.Join(dir, "midbox.yaml")
	if err := os.WriteFile(path, []byte(yamlText), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := DiscoverManifest(dir); got != path {
		t.Fatalf("DiscoverManifest() = %q, want %q", got, path)
	}

	m, err := LoadManifest(path)
	if err != nil {
		t.Fatalf("LoadManifest failed: %v", err)
	}
	name, spec, err := ResolveProfile(m, "memory-eval")
	if err != nil {
		t.Fatalf("ResolveProfile failed: %v", err)
	}
	if name != "memory-eval" || spec.Namespace != "eval" || spec.Snapshot != "memory-seeded" {
		t.Fatalf("unexpected profile header: name=%q spec=%+v", name, spec)
	}
	if !spec.Services["postgres"].IsEnabled() || spec.Services["postgres"].Options["database"] != "iris_test" {
		t.Fatalf("unexpected postgres spec: %+v", spec.Services["postgres"])
	}
	if spec.Mounts["data_root"] != "./tmp/data_root" {
		t.Fatalf("unexpected mounts: %+v", spec.Mounts)
	}
	wantInit := []string{"alembic upgrade head", "echo done # literal hash"}
	if !reflect.DeepEqual(spec.Init, wantInit) {
		t.Fatalf("init = %v, want %v", spec.Init, wantInit)
	}
}

func TestLoadManifestJSONAndErrors(t *testing.T) {
	dir := t.TempDir()
	jsonPath := filepath.Join(dir, "midbox.profile.json")
	raw := `{"services":{"redis":{"options":{"aof":false}}},"init":["echo ok"]}`
	if err := os.WriteFile(jsonPath, []byte(raw), 0o644); err != nil {
		t.Fatal(err)
	}
	m, err := LoadManifest(jsonPath)
	if err != nil {
		t.Fatalf("LoadManifest(json) failed: %v", err)
	}
	name, spec, err := ResolveProfile(m, "")
	if err != nil || name != "default" || !spec.Services["redis"].IsEnabled() {
		t.Fatalf("unexpected JSON profile: name=%q spec=%+v err=%v", name, spec, err)
	}
	if _, err := ParseYAMLToMap([]byte("profiles:\n\tbad: true\n")); err == nil {
		t.Fatalf("expected tab indentation error")
	}
}
