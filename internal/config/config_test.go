package config_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/leo/midbox/internal/config"
)

func TestNamespaceConfigSplitAndMigration(t *testing.T) {
	tmp := t.TempDir()
	rootPath := filepath.Join(tmp, "midbox.json")

	// Write a legacy monolithic midbox.json with inline projects.
	legacy := `{
  "console_addr": "127.0.0.1:8080",
  "data_dir": "` + filepath.Join(tmp, "data") + `",
  "active_project": "stag",
  "projects": {
    "default": {
      "name": "default",
      "description": "Default env",
      "services": {
        "redis": { "enabled": true, "host": "127.0.0.1", "port": 6379 }
      }
    },
    "stag": {
      "name": "stag",
      "description": "Staging env",
      "services": {
        "redis": { "enabled": false, "host": "127.0.0.1", "port": 6380 },
        "kafka": { "enabled": true, "host": "127.0.0.1", "port": 9093 }
      }
    }
  }
}`
	if err := os.WriteFile(rootPath, []byte(legacy), 0o644); err != nil {
		t.Fatal(err)
	}

	mgr, err := config.Load(rootPath)
	if err != nil {
		t.Fatalf("Load legacy config: %v", err)
	}

	// Verify per-namespace files were created.
	for _, ns := range []string{"default", "stag"} {
		nsPath := mgr.NamespacePath(ns)
		if _, err := os.Stat(nsPath); err != nil {
			t.Fatalf("expected namespace config %s to exist: %v", nsPath, err)
		}
	}

	// Verify root midbox.json no longer stores inline projects.
	rawRoot, err := os.ReadFile(rootPath)
	if err != nil {
		t.Fatal(err)
	}
	var rootMap map[string]any
	if err := json.Unmarshal(rawRoot, &rootMap); err != nil {
		t.Fatal(err)
	}
	if _, hasProjects := rootMap["projects"]; hasProjects {
		t.Fatalf("expected migrated root midbox.json to omit inline projects, got: %s", string(rawRoot))
	}

	// Reload from split files and confirm active project & enabled services preserved.
	mgr2, err := config.Load(rootPath)
	if err != nil {
		t.Fatalf("Reload split config: %v", err)
	}
	snap := mgr2.Snapshot()
	if snap.ActiveProject != "stag" {
		t.Fatalf("expected active_project=stag, got %q", snap.ActiveProject)
	}
	if !snap.Projects["stag"].Services["kafka"].Enabled {
		t.Fatalf("expected stag kafka enabled=true after reload")
	}

	// Deleting a namespace removes its standalone JSON file.
	if err := mgr2.Update(func(c *config.Config) error {
		delete(c.Projects, "stag")
		c.ActiveProject = "default"
		return nil
	}); err != nil {
		t.Fatalf("delete stag: %v", err)
	}
	if _, err := os.Stat(mgr2.NamespacePath("stag")); !os.IsNotExist(err) {
		t.Fatalf("expected deleted namespace file to be removed, err=%v", err)
	}
}
