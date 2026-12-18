package scripts_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func buildCheckArchBin(t *testing.T) string {
	t.Helper()
	binName := "check-arch"
	if runtime.GOOS == "windows" {
		binName += ".exe"
	}
	binPath := filepath.Join(t.TempDir(), binName)
	cmd := exec.Command("go", "build", "-o", binPath, "./check-arch.go")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("build check-arch.go: %v\n%s", err, out)
	}
	return binPath
}

func writeFile(t *testing.T, root, rel, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", full, err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", full, err)
	}
}

func TestCheckArch_Rule1_InfraImports(t *testing.T) {
	bin := buildCheckArchBin(t)
	repo := t.TempDir()

	// Clean infra files and excluded test files that import internal/services.
	writeFile(t, repo, "internal/runtime/manager.go", `package runtime
import "fmt"
func Ok() { fmt.Println("postgres") }
`)
	writeFile(t, repo, "internal/snapshot/manager.go", `package snapshot
import "github.com/leo/midbox/internal/config"
var _ = config.DefaultDataDir
`)
	writeFile(t, repo, "internal/runtime/manager_test.go", `package runtime
import _ "github.com/leo/midbox/internal/services/postgres"
`)

	out, err := exec.Command(bin, "--root", repo).CombinedOutput()
	if err != nil {
		t.Fatalf("expected pass for clean infra files, got err=%v\n%s", err, out)
	}
	if !strings.Contains(string(out), "OK: 2 file(s) checked, 0 architectural violation(s)") {
		t.Fatalf("unexpected pass output:\n%s", out)
	}

	// Introduce reverse dependencies in runtime and snapshot.
	writeFile(t, repo, "internal/runtime/bad.go", `package runtime
import _ "github.com/leo/midbox/internal/services/postgres"
`)
	writeFile(t, repo, "internal/snapshot/bad.go", `package snapshot
import _ "github.com/leo/midbox/internal/services/redis"
`)

	out, err = exec.Command(bin, "--root", repo).CombinedOutput()
	if err == nil {
		t.Fatalf("expected failure for infra->services imports, got pass:\n%s", out)
	}
	got := string(out)
	if !strings.Contains(got, "[no-infra-service-import] internal/runtime/bad.go:2") {
		t.Fatalf("expected runtime violation in output:\n%s", got)
	}
	if !strings.Contains(got, "[no-infra-service-import] internal/snapshot/bad.go:2") {
		t.Fatalf("expected snapshot violation in output:\n%s", got)
	}
}

func TestCheckArch_Rule2_CoreAndConsoleServiceHardcoding(t *testing.T) {
	bin := buildCheckArchBin(t)
	repo := t.TempDir()

	// Clean core & console files: comments, log strings, map literals, and test files must NOT false-positive.
	writeFile(t, repo, "internal/core/clean.go", `package core
import "fmt"

// Example comment mentioning serviceType == "postgres" and case "redis":
func LogInfo(serviceType string) {
	fmt.Printf("starting postgres or redis: %s\n", serviceType)
	if serviceType == "default" || serviceType == "otlp.internal" {
		fmt.Println("ok")
	}
}
`)
	writeFile(t, repo, "internal/console/api.go", `package console
func Catalog() map[string]string {
	return map[string]string{"type": "mysql", "name": "postgres"}
}
`)
	writeFile(t, repo, "internal/core/clean_test.go", `package core
func isPG(t string) bool { return t == "postgres" }
`)
	writeFile(t, repo, "internal/console/dist/ignored.go", `package dist
func bad(t string) bool { return t == "postgres" }
`)

	out, err := exec.Command(bin, "--root", repo).CombinedOutput()
	if err != nil {
		t.Fatalf("expected pass for clean core/console files, got err=%v\n%s", err, out)
	}
	if !strings.Contains(string(out), "OK: 2 file(s) checked, 0 architectural violation(s)") {
		t.Fatalf("unexpected pass output:\n%s", out)
	}

	// Add hardcoded comparisons (==, !=, case, strings.EqualFold) across core and console.
	writeFile(t, repo, "internal/core/bad.go", `package core
import "strings"
func Check(serviceType string) bool {
	if serviceType == "postgres" {
		return true
	}
	switch serviceType {
	case "redis":
		return true
	}
	return strings.EqualFold(serviceType, "kafka")
}
`)
	writeFile(t, repo, "internal/console/bad.go", `package console
func Filter(t string) bool {
	return "postgres" != t
}
`)

	out, err = exec.Command(bin, "--root", repo).CombinedOutput()
	if err == nil {
		t.Fatalf("expected failure for core/console hardcoding, got pass:\n%s", out)
	}
	got := string(out)
	for _, want := range []string{
		"[no-core-service-hardcoding] internal/core/bad.go:4",
		"[no-core-service-hardcoding] internal/core/bad.go:8",
		"[no-core-service-hardcoding] internal/core/bad.go:11",
		"[no-core-service-hardcoding] internal/console/bad.go:3",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing expected violation %q in output:\n%s", want, got)
		}
	}
}

func TestCheckArch_Rule3_SharedUIServiceHardcoding(t *testing.T) {
	bin := buildCheckArchBin(t)
	repo := t.TempDir()

	// Clean workbench shell + ServiceConfigDrawer with allowlisted otlp + comments + test file.
	writeFile(t, repo, "web/src/components/workbench/WorkbenchShell.tsx", `
// Do not write service.meta.type === "postgres" here
/* Also ignored: case 'redis': */
export function WorkbenchShell() {
  const url = "postgres://127.0.0.1:5432/midbox";
  return <div>{url}</div>;
}
`)
	writeFile(t, repo, "web/src/components/workbench/WorkbenchShell.test.tsx", `
export const ok = (t: string) => t === "postgres";
`)
	writeFile(t, repo, "web/src/app/modals/ServiceConfigDrawer.tsx", `
export function ServiceConfigDrawer({ service }: { service: { meta: { type: string } } }) {
  return service.meta.type === "otlp" ? <div /> : null;
}
`)

	out, err := exec.Command(bin, "--root", repo).CombinedOutput()
	if err != nil {
		t.Fatalf("expected pass for clean UI files (with allowlisted otlp), got err=%v\n%s", err, out)
	}
	if !strings.Contains(string(out), "OK: 2 file(s) checked, 0 architectural violation(s)") {
		t.Fatalf("unexpected pass output:\n%s", out)
	}

	// Add forbidden hardcoding in ServiceConfigDrawer.tsx and workbench shell.
	writeFile(t, repo, "web/src/app/modals/ServiceConfigDrawer.tsx", `
export function ServiceConfigDrawer({ service }: { service: { meta: { type: string } } }) {
  const isPG = service.meta.type === "postgres";
  const isOtlp = service.meta.type === "otlp";
  return isPG || isOtlp ? <div /> : null;
}
`)
	writeFile(t, repo, "web/src/components/workbench/QueryStudio.tsx", `
export function QueryStudio({ kind }: { kind: string }) {
  if ('postgres' === kind) return null;
  if (kind === "otlp") return null;
  switch (kind) {
    case "redis":
      return null;
  }
  return <div />;
}
`)

	out, err = exec.Command(bin, "--root", repo).CombinedOutput()
	if err == nil {
		t.Fatalf("expected failure for UI service hardcoding, got pass:\n%s", out)
	}
	got := string(out)
	for _, want := range []string{
		"[no-ui-service-hardcoding] web/src/app/modals/ServiceConfigDrawer.tsx:3",
		"[no-ui-service-hardcoding] web/src/components/workbench/QueryStudio.tsx:3",
		"[no-ui-service-hardcoding] web/src/components/workbench/QueryStudio.tsx:4",
		"[no-ui-service-hardcoding] web/src/components/workbench/QueryStudio.tsx:6",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing expected violation %q in output:\n%s", want, got)
		}
	}
	if strings.Contains(got, "ServiceConfigDrawer.tsx:4") {
		t.Fatalf("allowlisted otlp in ServiceConfigDrawer.tsx should not be flagged:\n%s", got)
	}
}

func TestCheckArch_StagedMode(t *testing.T) {
	bin := buildCheckArchBin(t)
	repo := t.TempDir()

	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}

	runGit("init")
	runGit("config", "user.email", "test@example.com")
	runGit("config", "user.name", "Test User")

	// Stage clean file, then write violation in working tree only.
	writeFile(t, repo, "internal/core/ports.go", "package core\nfunc Ok(t string) bool { return t != \"\" }\n")
	runGit("add", "internal/core/ports.go")
	writeFile(t, repo, "internal/core/ports.go", "package core\nfunc Bad(t string) bool { return t == \"postgres\" }\n")

	out, err := exec.Command(bin, "--root", repo, "--staged").CombinedOutput()
	if err != nil {
		t.Fatalf("expected staged pass, got err=%v\n%s", err, out)
	}
	if !strings.Contains(string(out), "OK: 1 file(s) checked (staged)") {
		t.Fatalf("unexpected staged pass output:\n%s", out)
	}

	// Stage the violation: must fail.
	runGit("add", "internal/core/ports.go")
	out, err = exec.Command(bin, "--root", repo, "--staged").CombinedOutput()
	if err == nil {
		t.Fatalf("expected staged fail, got pass:\n%s", out)
	}
	if !strings.Contains(string(out), "[no-core-service-hardcoding] internal/core/ports.go:2") {
		t.Fatalf("unexpected staged fail output:\n%s", out)
	}
}
