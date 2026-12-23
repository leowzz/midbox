//go:build ignore

// Zero-dependency middleware completeness & documentation drift harness gate for MidBox.
//
// Automatically discovers all middlewares under internal/services/<svc>/ and verifies
// that every middleware is completely wired across:
//  1. Backend registries (cmd/midbox/main.go, test/smoke/harness_test.go)
//  2. CLI env export & self-discovery (cmd/midbox/commands.go, cmd/midbox/describe.go)
//  3. Web Console UI (registry.ts, theme.ts, EngineLogo.tsx, index.css light+dark, serviceGroups.ts, metadata.ts zh+en)
//  4. Tests & Benchmarks (test/smoke/<svc>_smoke_test.go, func Benchmark in internal/services/<svc>, native smoke/CI wiring)
//  5. Docs & Capability Showcase (README.md, README.en.md, AGENTS.md, DESIGN.md, docs/compatibility.md, docs/smoke-testing.md, docs/benchmarks.md)
//  6. Cross-doc middleware count & binary size consistency
//
// Usage:
//
//	go run ./scripts/check-services.go
//	go run ./scripts/check-services.go --root=/path/to/repo
//	go run ./scripts/check-services.go --check-binary
package main

import (
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

type serviceInfo struct {
	Dir            string
	Type           string
	Workbench      string
	ManagedRuntime bool
}

type svcViolation struct {
	rule   string
	path   string
	detail string
}

func main() {
	root := flag.String("root", ".", "Repository root directory")
	checkBinary := flag.Bool("check-binary", false, "Fail if dist/midbox exists and differs >1.0 MiB from documented binary size")
	flag.Parse()

	services, err := discoverServices(*root)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[check-services] error: %v\n", err)
		os.Exit(2)
	}
	if len(services) == 0 {
		fmt.Fprintf(os.Stderr, "[check-services] error: no services found under internal/services/\n")
		os.Exit(2)
	}

	var violations []svcViolation
	var warnings []string

	var embeddedCount, nativeCount int
	for _, s := range services {
		if s.ManagedRuntime {
			nativeCount++
		} else {
			embeddedCount++
		}
	}

	fileCache := make(map[string]string)
	readText := func(rel string) (string, bool) {
		if v, ok := fileCache[rel]; ok {
			return v, true
		}
		raw, err := os.ReadFile(filepath.Join(*root, filepath.FromSlash(rel)))
		if err != nil {
			return "", false
		}
		s := string(raw)
		fileCache[rel] = s
		return s, true
	}

	addV := func(rule, path, format string, args ...any) {
		violations = append(violations, svcViolation{
			rule:   rule,
			path:   path,
			detail: fmt.Sprintf(format, args...),
		})
	}

	// Preload shared files.
	mainGo, _ := readText("cmd/midbox/main.go")
	harnessGo, _ := readText("test/smoke/harness_test.go")
	commandsGo, _ := readText("cmd/midbox/commands.go")
	describeGo, _ := readText("cmd/midbox/describe.go")
	wbRegistryTS, _ := readText("web/src/workbenches/registry.ts")
	themeTS, _ := readText("web/src/workbenches/theme.ts")
	logoTSX, _ := readText("web/src/components/EngineLogo.tsx")
	indexCSS, _ := readText("web/src/index.css")
	groupsTS, _ := readText("web/src/app/serviceGroups.ts")
	metadataTS, _ := readText("web/src/i18n/messages/metadata.ts")
	makefile, _ := readText("Makefile")
	ciYML, _ := readText(".github/workflows/ci.yml")
	readmeZH, _ := readText("README.md")
	readmeEN, _ := readText("README.en.md")
	agentsMD, _ := readText("AGENTS.md")
	designMD, _ := readText("DESIGN.md")
	compatMD, _ := readText("docs/compatibility.md")
	smokeMD, _ := readText("docs/smoke-testing.md")
	benchMD, _ := readText("docs/benchmarks.md")

	// Extract sections for targeted checks.
	descEnvBody := extractFuncBody(describeGo, "func serviceEnvVarNames(")
	descInspectBody := extractFuncBody(describeGo, "func serviceInspectActions(")
	cmdEnvBody := extractFuncBody(commandsGo, "func buildServiceEnvVars(")
	cssLight, cssDark := splitCSSThemes(indexCSS)
	metaZH, metaEN := splitMetadataLocales(metadataTS)

	// Per-service checks.
	for _, svc := range services {
		t := svc.Type
		if t == "" {
			addV("meta", "internal/services/"+svc.Dir+"/service.go", "Meta() must declare non-empty Type")
			continue
		}
		if t != svc.Dir {
			addV("meta", "internal/services/"+svc.Dir+"/service.go", "Meta().Type=%q does not match directory name %q", t, svc.Dir)
		}

		// 1. Backend registration
		regCall := fmt.Sprintf("reg.MustRegister(%s.New)", t)
		if !strings.Contains(mainGo, regCall) {
			addV("register", "cmd/midbox/main.go", "missing %s", regCall)
		}
		if !strings.Contains(harnessGo, regCall) {
			addV("register", "test/smoke/harness_test.go", "missing %s", regCall)
		}

		// 2. CLI env export & self-discovery
		caseNeedle := fmt.Sprintf("case %q:", t)
		if !strings.Contains(cmdEnvBody, caseNeedle) {
			addV("cli-env", "cmd/midbox/commands.go", "buildServiceEnvVars missing %s", caseNeedle)
		}
		if !strings.Contains(descEnvBody, caseNeedle) {
			addV("cli-describe", "cmd/midbox/describe.go", "serviceEnvVarNames missing %s", caseNeedle)
		}
		if !strings.Contains(descInspectBody, caseNeedle) {
			addV("cli-describe", "cmd/midbox/describe.go", "serviceInspectActions missing %s", caseNeedle)
		}

		// 3. Web UI integration
		wbKey := svc.Workbench
		if wbKey == "" {
			wbKey = t
		}
		if !hasJSObjectKey(wbRegistryTS, wbKey) {
			addV("ui-workbench", "web/src/workbenches/registry.ts", "WORKBENCH_REGISTRY missing key %q for service %q", wbKey, t)
		}
		if !hasJSObjectKey(themeTS, t) {
			addV("ui-theme", "web/src/workbenches/theme.ts", "ENGINE_VISUALS missing %q", t)
		}
		if !strings.Contains(logoTSX, fmt.Sprintf("case %q:", t)) {
			addV("ui-logo", "web/src/components/EngineLogo.tsx", "EngineLogo missing case %q", t)
		}
		cssVar := fmt.Sprintf("--engine-%s:", t)
		if !strings.Contains(cssLight, cssVar) {
			addV("ui-css", "web/src/index.css", "light theme missing %s", cssVar)
		}
		if !strings.Contains(cssDark, cssVar) {
			addV("ui-css", "web/src/index.css", "dark theme missing %s", cssVar)
		}
		if !hasJSObjectKey(groupsTS, t) {
			addV("ui-groups", "web/src/app/serviceGroups.ts", "TYPE_PRIORITY missing %q", t)
		}
		if !hasJSObjectKey(metaZH, t) {
			addV("ui-i18n", "web/src/i18n/messages/metadata.ts", "serviceDescMessages.zh missing %q", t)
		}
		if !hasJSObjectKey(metaEN, t) {
			addV("ui-i18n", "web/src/i18n/messages/metadata.ts", "serviceDescMessages.en missing %q", t)
		}

		// 4. Tests & Benchmarks
		smokeFile := fmt.Sprintf("test/smoke/%s_smoke_test.go", t)
		if _, err := os.Stat(filepath.Join(*root, filepath.FromSlash(smokeFile))); err != nil {
			addV("smoke-test", smokeFile, "missing dedicated smoke test file for %q", t)
		}
		if !hasServiceBenchmark(filepath.Join(*root, "internal", "services", svc.Dir)) {
			addV("benchmark", "internal/services/"+svc.Dir, "no func Benchmark* found in *_test.go for %q", t)
		}

		// 4b. Managed native runtime wiring in Makefile & CI
		if svc.ManagedRuntime {
			catalogRel := fmt.Sprintf("internal/runtime/%s_catalog.go", t)
			if _, err := os.Stat(filepath.Join(*root, filepath.FromSlash(catalogRel))); err != nil {
				addV("native-runtime", catalogRel, "managed native service %q missing runtime catalog", t)
			}
			smokeTestRe := regexp.MustCompile(`(?i)TestSmoke` + regexp.QuoteMeta(t) + `\b`)
			embeddedTarget := extractMakeTarget(makefile, "smoke-embedded")
			nativeTarget := extractMakeTarget(makefile, "smoke-native")
			if !smokeTestRe.MatchString(embeddedTarget) {
				addV("native-smoke", "Makefile", "smoke-embedded must skip TestSmoke* for managed native service %q", t)
			}
			if !smokeTestRe.MatchString(nativeTarget) {
				addV("native-smoke", "Makefile", "smoke-native must include TestSmoke* for managed native service %q", t)
			}
			ciNativeJob := extractYAMLJob(ciYML, "smoke-native")
			if !smokeTestRe.MatchString(ciNativeJob) {
				addV("native-ci", ".github/workflows/ci.yml", "smoke-native job must run TestSmoke* for managed native service %q", t)
			}
			if !strings.Contains(ciNativeJob, catalogRel) {
				addV("native-ci", ".github/workflows/ci.yml", "smoke-native cache key must hash %s", catalogRel)
			}
		}

		// 5. Documentation & Capability Showcase
		codeTick := "`" + t + "`"
		dirEntry := t + "/"
		if !strings.Contains(readmeZH, codeTick) || !strings.Contains(readmeZH, dirEntry) {
			addV("docs-readme", "README.md", "missing %s table entry or %s layout entry", codeTick, dirEntry)
		}
		if !strings.Contains(readmeEN, codeTick) || !strings.Contains(readmeEN, dirEntry) {
			addV("docs-readme", "README.en.md", "missing %s table entry or %s layout entry", codeTick, dirEntry)
		}
		if !strings.Contains(agentsMD, codeTick) {
			addV("docs-agents", "AGENTS.md", "missing %s in directory/engine reference", codeTick)
		}
		if !strings.Contains(compatMD, codeTick) {
			addV("docs-compat", "docs/compatibility.md", "missing %s in compatibility matrix", codeTick)
		} else if !hasCompatSection(compatMD, t) {
			addV("docs-compat", "docs/compatibility.md", "missing dedicated '## N.' capability section for %s", codeTick)
		}
		if !strings.Contains(smokeMD, t+"_smoke_test.go") {
			addV("docs-smoke", "docs/smoke-testing.md", "missing %s_smoke_test.go in smoke coverage table", t)
		}
		if !strings.Contains(benchMD, "internal/services/"+t) {
			addV("docs-bench", "docs/benchmarks.md", "missing benchmark section referencing internal/services/%s", t)
		}
	}

	// 6. Middleware count consistency across docs
	total := len(services)
	checkCount := func(path, content, pattern, desc string, expected ...int) {
		if content == "" {
			return
		}
		re := regexp.MustCompile(pattern)
		m := re.FindStringSubmatch(content)
		if len(m) == 0 {
			addV("docs-count", path, "missing expected %s summary line (pattern: %s)", desc, pattern)
			return
		}
		for i, want := range expected {
			got, err := strconv.Atoi(m[i+1])
			if err != nil || got != want {
				addV("docs-count", path, "%s mismatch: got %q, want %d (actual services: total=%d, embedded=%d, native=%d)",
					desc, m[i+1], want, total, embeddedCount, nativeCount)
			}
		}
	}

	checkCount("README.md", readmeZH, `内置\s+(\d+)\s+款真协议中间件`, "headline middleware count", total)
	checkCount("README.md", readmeZH, `##\s+内置中间件（(\d+)\s+款）`, "section middleware count", total)
	checkCount("README.md", readmeZH, `\*\*(\d+)\s+款进程内纯 Go 引擎\*\*.*\*\*(\d+)\s+款托管原生`, "embedded+native breakdown", embeddedCount, nativeCount)

	checkCount("README.en.md", readmeEN, `bundling\s+(\d+)\s+real wire-protocol middlewares`, "headline middleware count", total)
	checkCount("README.en.md", readmeEN, `##\s+Built-In Middlewares\s+\((\d+)\)`, "section middleware count", total)
	checkCount("README.en.md", readmeEN, `\*\*(\d+)\s+in-process pure-Go engines\*\*.*\*\*(\d+)\s+managed native`, "embedded+native breakdown", embeddedCount, nativeCount)

	checkCount("docs/compatibility.md", compatMD, `内置的\s+\*\*(\d+)\s+款中间件\*\*（(\d+)\s+款进程内纯 Go 引擎\s*\+\s*(\d+)\s+款托管原生`, "intro engine breakdown", total, embeddedCount, nativeCount)
	checkCount("docs/benchmarks.md", benchMD, `全部\s+\*\*(\d+)\s+款中间件\*\*（(\d+)\s+款进程内纯 Go 引擎\s*\+\s*(\d+)\s+款托管原生`, "intro engine breakdown", total, embeddedCount, nativeCount)
	checkCount("docs/smoke-testing.md", smokeMD, `全部\s+(\d+)\s+个纯 Go 内置引擎`, "embedded smoke count", embeddedCount)
	checkCount("DESIGN.md", designMD, `统一承载\s+(\d+)\s+款内置中间件引擎`, "design doc engine count", total)

	// 7. Cross-doc binary size consistency (MiB) + optional live binary check
	binSizeDocs := map[string]string{
		"README.md":          readmeZH,
		"README.en.md":       readmeEN,
		"docs/benchmarks.md": benchMD,
	}
	mibRe := regexp.MustCompile(`(\d+(?:\.\d+)?)\s*MiB`)
	docMiBs := make(map[string]string)
	for path, content := range binSizeDocs {
		if m := mibRe.FindStringSubmatch(content); len(m) >= 2 {
			docMiBs[path] = m[1]
		} else if content != "" {
			addV("docs-binsize", path, "missing single-binary MiB size figure")
		}
	}
	if refVal, ok := docMiBs["docs/benchmarks.md"]; ok {
		for _, p := range []string{"README.md", "README.en.md"} {
			if v, exists := docMiBs[p]; exists && v != refVal {
				addV("docs-binsize", p, "documented binary size %s MiB disagrees with docs/benchmarks.md (%s MiB)", v, refVal)
			}
		}
		if fi, err := os.Stat(filepath.Join(*root, "dist", "midbox")); err == nil && !fi.IsDir() {
			actualMiB := float64(fi.Size()) / (1024 * 1024)
			if docNum, err := strconv.ParseFloat(refVal, 64); err == nil {
				diff := math.Abs(actualMiB - docNum)
				if diff > 1.0 {
					msg := fmt.Sprintf("dist/midbox is %.1f MiB (%d bytes) vs documented %s MiB (delta %.1f MiB > 1.0 MiB)", actualMiB, fi.Size(), refVal, diff)
					if *checkBinary {
						addV("docs-binsize", "docs/benchmarks.md", "%s", msg)
					} else {
						warnings = append(warnings, msg)
					}
				}
			}
		}
	}

	sort.Slice(violations, func(i, j int) bool {
		if violations[i].path != violations[j].path {
			return violations[i].path < violations[j].path
		}
		if violations[i].rule != violations[j].rule {
			return violations[i].rule < violations[j].rule
		}
		return violations[i].detail < violations[j].detail
	})

	if len(violations) > 0 {
		fmt.Printf("[check-services] FAIL: %d middleware completeness violation(s) across %d service(s) (%d embedded + %d managed native)\n\n",
			len(violations), total, embeddedCount, nativeCount)
		for _, v := range violations {
			fmt.Printf("  [%s] %s: %s\n", v.rule, v.path, v.detail)
		}
		fmt.Printf("\nHint: Every middleware under internal/services/<svc>/ must be wired in registries, CLI, Web UI, smoke/bench tests, CI, and docs.\n")
		os.Exit(1)
	}

	fmt.Printf("[check-services] OK: %d service(s) verified (%d embedded + %d managed native), 0 violation(s)\n",
		total, embeddedCount, nativeCount)
	for _, w := range warnings {
		fmt.Printf("[check-services] WARN: %s\n", w)
	}
}

func discoverServices(root string) ([]serviceInfo, error) {
	base := filepath.Join(root, "internal", "services")
	entries, err := os.ReadDir(base)
	if err != nil {
		return nil, fmt.Errorf("read internal/services: %w", err)
	}
	var out []serviceInfo
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		svcPath := filepath.Join(base, e.Name(), "service.go")
		if _, err := os.Stat(svcPath); err != nil {
			continue
		}
		info, err := parseServiceMeta(svcPath, e.Name())
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", svcPath, err)
		}
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Dir < out[j].Dir })
	return out, nil
}

func parseServiceMeta(path, dirName string) (serviceInfo, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		return serviceInfo{}, err
	}
	info := serviceInfo{Dir: dirName}
	ast.Inspect(file, func(n ast.Node) bool {
		fn, ok := n.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "Meta" || fn.Body == nil {
			return true
		}
		ast.Inspect(fn.Body, func(inner ast.Node) bool {
			cl, ok := inner.(*ast.CompositeLit)
			if !ok || !isServiceMetaType(cl.Type) {
				return true
			}
			for _, elt := range cl.Elts {
				kv, ok := elt.(*ast.KeyValueExpr)
				if !ok {
					continue
				}
				keyIdent, ok := kv.Key.(*ast.Ident)
				if !ok {
					continue
				}
				switch keyIdent.Name {
				case "Type":
					if s, ok := stringLitValue(kv.Value); ok {
						info.Type = s
					}
				case "Workbench":
					if s, ok := stringLitValue(kv.Value); ok {
						info.Workbench = s
					}
				case "ManagedRuntime":
					if id, ok := kv.Value.(*ast.Ident); ok && id.Name == "true" {
						info.ManagedRuntime = true
					}
				}
			}
			return false
		})
		return false
	})
	return info, nil
}

func isServiceMetaType(expr ast.Expr) bool {
	switch t := expr.(type) {
	case *ast.Ident:
		return t.Name == "ServiceMeta"
	case *ast.SelectorExpr:
		return t.Sel.Name == "ServiceMeta"
	default:
		return false
	}
}

func stringLitValue(expr ast.Expr) (string, bool) {
	lit, ok := expr.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	s, err := strconv.Unquote(lit.Value)
	return s, err == nil
}

func hasServiceBenchmark(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	re := regexp.MustCompile(`(?m)^func\s+Benchmark[A-Z0-9_]\w*\s*\(`)
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			continue
		}
		if re.Match(data) {
			return true
		}
	}
	return false
}

func extractFuncBody(src, sigPrefix string) string {
	idx := strings.Index(src, sigPrefix)
	if idx < 0 {
		return ""
	}
	sub := src[idx:]
	// Find next top-level "\nfunc " after the start of this function.
	if next := strings.Index(sub[len(sigPrefix):], "\nfunc "); next >= 0 {
		return sub[:len(sigPrefix)+next]
	}
	return sub
}

func splitCSSThemes(css string) (light, dark string) {
	idx := strings.Index(css, `[data-theme="dark"]`)
	if idx < 0 {
		return css, ""
	}
	return css[:idx], css[idx:]
}

func splitMetadataLocales(ts string) (zh, en string) {
	start := strings.Index(ts, "export const serviceDescMessages")
	if start < 0 {
		return "", ""
	}
	block := ts[start:]
	if end := strings.Index(block, "export interface OptionMetaEntry"); end >= 0 {
		block = block[:end]
	}
	enIdx := strings.Index(block, "\n  en:")
	if enIdx < 0 {
		return block, ""
	}
	return block[:enIdx], block[enIdx:]
}

func hasJSObjectKey(src, key string) bool {
	re := regexp.MustCompile(`(?m)^\s*(?:['"]?` + regexp.QuoteMeta(key) + `['"]?)\s*:`)
	return re.MatchString(src)
}

func extractMakeTarget(makefile, target string) string {
	lines := strings.Split(makefile, "\n")
	prefix := target + ":"
	var buf strings.Builder
	inTarget := false
	for _, line := range lines {
		if !inTarget {
			if strings.HasPrefix(line, prefix) {
				inTarget = true
				buf.WriteString(line)
				buf.WriteByte('\n')
			}
			continue
		}
		if line == "" || strings.HasPrefix(line, "\t") {
			buf.WriteString(line)
			buf.WriteByte('\n')
		} else {
			break
		}
	}
	return buf.String()
}

func extractYAMLJob(yml, jobName string) string {
	lines := strings.Split(yml, "\n")
	header := "  " + jobName + ":"
	var buf strings.Builder
	inJob := false
	for _, line := range lines {
		if !inJob {
			if strings.TrimRight(line, " \t\r") == header {
				inJob = true
				buf.WriteString(line)
				buf.WriteByte('\n')
			}
			continue
		}
		// Another job starts at 2-space indent with non-space char.
		if len(line) > 2 && strings.HasPrefix(line, "  ") && line[2] != ' ' && line[2] != '#' {
			break
		}
		buf.WriteString(line)
		buf.WriteByte('\n')
	}
	return buf.String()
}

func hasCompatSection(md, svcType string) bool {
	// Match "## <num>. ..." followed within a few lines by "- **服务标识与对标**：`<svcType>`"
	re := regexp.MustCompile(`(?m)^##\s+\d+\.\s+[^\n]+\n(?:\s*\n)?-\s+\*\*服务标识与对标\*\*：` + "`" + regexp.QuoteMeta(svcType) + "`")
	return re.MatchString(md)
}
