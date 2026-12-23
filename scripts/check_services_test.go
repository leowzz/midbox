package scripts_test

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func buildCheckServicesBin(t *testing.T) string {
	t.Helper()
	return buildScriptBin(t, "check-services", "./check-services.go")
}

func TestCheckServices_DetectsMissingTouchpoints(t *testing.T) {
	t.Parallel()
	bin := buildCheckServicesBin(t)
	repo := t.TempDir()

	// Create one minimal embedded service and one managed native service without wiring them.
	writeFile(t, repo, "internal/services/alpha/service.go", `package alpha
import "github.com/leo/midbox/internal/core"
type Service struct{}
func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type: "alpha",
		Workbench: "alpha",
		Options: []core.OptionSpec{{Key: "k", Type: "string"}},
	}
}
`)
	writeFile(t, repo, "internal/services/beta/service.go", `package beta
import "github.com/leo/midbox/internal/core"
type Service struct{}
func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type: "beta",
		Workbench: "beta",
		ManagedRuntime: true,
	}
}
`)

	out, err := exec.Command(bin, "--root", repo).CombinedOutput()
	if err == nil {
		t.Fatalf("expected failure for unwired services, got pass:\n%s", out)
	}
	got := string(out)
	for _, want := range []string{
		"[register] cmd/midbox/main.go: missing reg.MustRegister(alpha.New)",
		"[register] test/smoke/harness_test.go: missing reg.MustRegister(alpha.New)",
		"[cli-env] cmd/midbox/commands.go: buildServiceEnvVars missing case \"alpha\":",
		"[cli-describe] cmd/midbox/describe.go: serviceEnvVarNames missing case \"alpha\":",
		"[ui-workbench] web/src/workbenches/registry.ts: WORKBENCH_REGISTRY missing key \"alpha\"",
		"[ui-css] web/src/index.css: light theme missing --engine-alpha:",
		"[ui-css] web/src/index.css: dark theme missing --engine-alpha:",
		"[ui-i18n] web/src/i18n/messages/metadata.ts: serviceDescMessages.zh missing \"alpha\"",
		"[smoke-test] test/smoke/alpha_smoke_test.go",
		"[benchmark] internal/services/alpha",
		"[native-runtime] internal/runtime/beta_catalog.go",
		"[native-ci] .github/workflows/ci.yml",
		"[docs-readme] README.md",
		"[docs-compat] docs/compatibility.md",
		"[docs-bench] docs/benchmarks.md",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing expected violation %q in output:\n%s", want, got)
		}
	}
}

func TestCheckServices_PassesWhenFullyWired(t *testing.T) {
	t.Parallel()
	bin := buildCheckServicesBin(t)
	repo := t.TempDir()

	writeFile(t, repo, "internal/services/alpha/service.go", `package alpha
import "github.com/leo/midbox/internal/core"
type Service struct{}
func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type: "alpha",
		Workbench: "alpha",
		Options: []core.OptionSpec{{Key: "k", Type: "string"}},
	}
}
`)
	writeFile(t, repo, "internal/services/alpha/bench_test.go", `package alpha
import "testing"
func BenchmarkAlpha(b *testing.B) {}
`)
	writeFile(t, repo, "internal/services/beta/service.go", `package beta
import "github.com/leo/midbox/internal/core"
type Service struct{}
func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type: "beta",
		Workbench: "beta",
		ManagedRuntime: true,
	}
}
`)
	writeFile(t, repo, "internal/services/beta/bench_test.go", `package beta
import "testing"
func BenchmarkBeta(b *testing.B) {}
`)
	writeFile(t, repo, "internal/runtime/beta_catalog.go", "package runtime\n")

	writeFile(t, repo, "cmd/midbox/main.go", `package main
func buildRegistry() {
	reg.MustRegister(alpha.New)
	reg.MustRegister(beta.New)
}
`)
	writeFile(t, repo, "test/smoke/harness_test.go", `package smoke
func buildSmokeRegistry() {
	reg.MustRegister(alpha.New)
	reg.MustRegister(beta.New)
}
`)
	writeFile(t, repo, "test/smoke/alpha_smoke_test.go", "package smoke\n")
	writeFile(t, repo, "test/smoke/beta_smoke_test.go", "package smoke\n")

	writeFile(t, repo, "cmd/midbox/commands.go", `package main
func buildServiceEnvVars(svc any) {
	switch x {
	case "alpha":
	case "beta":
	}
}
`)
	writeFile(t, repo, "cmd/midbox/describe.go", `package main
func serviceEnvVarNames(svc string) []string {
	switch svc {
	case "alpha":
	case "beta":
	}
	return nil
}
func serviceInspectActions(svc string) []string {
	switch svc {
	case "alpha":
	case "beta":
	}
	return nil
}
`)
	writeFile(t, repo, "web/src/workbenches/registry.ts", `const WORKBENCH_REGISTRY = {
  alpha: null,
  beta: null,
};
`)
	writeFile(t, repo, "web/src/workbenches/theme.ts", `const ENGINE_VISUALS = {
  alpha: {},
  beta: {},
};
`)
	writeFile(t, repo, "web/src/components/EngineLogo.tsx", `export function EngineLogo(type: string) {
  switch (type) {
    case "alpha": return null;
    case "beta": return null;
  }
}
`)
	writeFile(t, repo, "web/src/index.css", `:root {
  --engine-alpha: #111;
  --engine-beta: #222;
}
[data-theme="dark"] {
  --engine-alpha: #aaa;
  --engine-beta: #bbb;
}
`)
	writeFile(t, repo, "web/src/app/serviceGroups.ts", `const TYPE_PRIORITY = {
  alpha: 1,
  beta: 2,
};
`)
	writeFile(t, repo, "web/src/i18n/messages/metadata.ts", `export const serviceDescMessages = {
  zh: {
    alpha: "a",
    beta: "b",
  },
  en: {
    alpha: "a",
    beta: "b",
  },
};
export interface OptionMetaEntry {}
`)
	writeFile(t, repo, "Makefile", `smoke-embedded:
	MIDBOX_EMBEDDED_ONLY=1 go test ./test/smoke -skip 'TestSmokeBeta'

smoke-native:
	go test ./test/smoke -run 'TestSmokeBeta'
`)
	writeFile(t, repo, ".github/workflows/ci.yml", `jobs:
  smoke-native:
    steps:
      - uses: actions/cache@v6
        with:
          key: runtimes-${{ hashFiles('internal/runtime/beta_catalog.go') }}
      - run: go test ./test/smoke -run 'TestSmokeBeta'
`)
	writeFile(t, repo, "README.md", `内置 2 款真协议中间件
**19.4 MiB 单文件**
## 内置中间件（2 款）
**1 款进程内纯 Go 引擎** + **1 款托管原生内核引擎**
`+"`alpha`"+` `+"`beta`"+`
alpha/
beta/
`)
	writeFile(t, repo, "README.en.md", `bundling 2 real wire-protocol middlewares
**19.4 MiB Single Binary**
## Built-In Middlewares (2)
**1 in-process pure-Go engines** + **1 managed native kernel engines**
`+"`alpha`"+` `+"`beta`"+`
alpha/
beta/
`)
	writeFile(t, repo, "AGENTS.md", "`alpha` `beta`\n")
	writeFile(t, repo, "DESIGN.md", "统一承载 2 款内置中间件引擎\n")
	writeFile(t, repo, "docs/compatibility.md", `内置的 **2 款中间件**（1 款进程内纯 Go 引擎 + 1 款托管原生引擎）
## 1. Alpha
- **服务标识与对标**：`+"`alpha`"+`
## 2. Beta
- **服务标识与对标**：`+"`beta`"+`
`)
	writeFile(t, repo, "docs/smoke-testing.md", `全部 1 个纯 Go 内置引擎
alpha_smoke_test.go
beta_smoke_test.go
`)
	writeFile(t, repo, "docs/benchmarks.md", `全部 **2 款中间件**（1 款进程内纯 Go 引擎 + 1 款托管原生引擎）
19.4 MiB
internal/services/alpha
internal/services/beta
`)

	out, err := exec.Command(bin, "--root", repo).CombinedOutput()
	if err != nil {
		t.Fatalf("expected pass for fully wired repo, got err=%v\n%s", err, out)
	}
	if !strings.Contains(string(out), "OK: 2 service(s) verified (1 embedded + 1 managed native), 0 violation(s)") {
		t.Fatalf("unexpected pass output:\n%s", out)
	}

	// Verify binary size mismatch across docs fails.
	writeFile(t, repo, "README.md", strings.ReplaceAll(mustReadFile(t, filepath.Join(repo, "README.md")), "19.4 MiB", "16.1 MiB"))
	out, err = exec.Command(bin, "--root", repo).CombinedOutput()
	if err == nil {
		t.Fatalf("expected failure for binary size mismatch across docs, got pass:\n%s", out)
	}
	if !strings.Contains(string(out), "[docs-binsize] README.md") {
		t.Fatalf("expected docs-binsize violation, got:\n%s", out)
	}
}

func mustReadFile(t *testing.T, p string) string {
	t.Helper()
	out, err := exec.Command("cat", p).Output()
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}
