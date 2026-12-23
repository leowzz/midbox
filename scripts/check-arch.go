//go:build ignore

// Zero-dependency architectural boundary harness gate for MidBox.
// Enforces package layering and prevents service-name hardcoding in shared
// backend/frontend layers.
//
// Rules:
//  1. no-infra-service-import:
//     internal/runtime/*.go and internal/snapshot/*.go MUST NOT import
//     github.com/leo/midbox/internal/services/...
//  2. no-core-service-hardcoding:
//     internal/core/*.go and internal/console/*.go MUST NOT branch on
//     hardcoded middleware service names (==, !=, switch/case, EqualFold).
//  3. no-ui-service-hardcoding:
//     web/src/components/workbench/*.tsx and
//     web/src/app/modals/ServiceConfigDrawer.tsx MUST NOT branch on
//     hardcoded middleware service names (===, !==, ==, !=, case).
//
// Usage:
//
//	go run ./scripts/check-arch.go
//	go run ./scripts/check-arch.go --staged
//	go run ./scripts/check-arch.go --root=/path/to/repo
package main

import (
	"bytes"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

const (
	ruleInfraServiceImport   = "no-infra-service-import"
	ruleCoreServiceHardcode  = "no-core-service-hardcoding"
	ruleUIServiceHardcode    = "no-ui-service-hardcoding"
	forbiddenServicesPkgRoot = "github.com/leo/midbox/internal/services"
)

var (
	scanTargets = []string{
		"internal/runtime",
		"internal/snapshot",
		"internal/core",
		"internal/console",
		"web/src/components/workbench",
		"web/src/app/modals/ServiceConfigDrawer.tsx",
	}

	knownServiceTypes = map[string]struct{}{
		"postgres": {},
		"redis":    {},
		"kafka":    {},
		"es":       {},
		"mongo":    {},
		"s3":       {},
		"mqtt":     {},
		"smtp":     {},
		"webhook":  {},
		"llmproxy": {},
		"livekit":  {},
		"rabbitmq": {},
		"nats":     {},
		"nacos":    {},
		"otlp":     {},
		"mysql":    {},
		"vector":   {},
	}

	// Matches standard Go and JS/TS generated-file headers within the first 20 lines.
	generatedHeaderRe = regexp.MustCompile(`^\s*(?://|/\*|\*)\s*Code generated\b.*DO NOT EDIT\b`)

	// Rule 3 regexes applied to comment-stripped TSX source (preserving line numbers).
	tsCompareRHSRe = regexp.MustCompile(`(?:===|!==|==|!=)\s*['"]([a-z0-9_-]+)['"]`)
	tsCompareLHSRe = regexp.MustCompile(`['"]([a-z0-9_-]+)['"]\s*(?:===|!==|==|!=)`)
	tsCaseRe       = regexp.MustCompile(`\bcase\s+['"]([a-z0-9_-]+)['"]\s*:`)
)

// Legacy allowlist for Rule 3.
// TODO: remove this allowlist entry once OtlpCapacityCard is driven by ServiceMeta capability metadata.
var uiHardcodingAllowlist = map[string]map[string]bool{
	"web/src/app/modals/ServiceConfigDrawer.tsx": {
		"otlp": true,
	},
}

type targetFile struct {
	path string
	data []byte
}

type violation struct {
	rule   string
	path   string
	line   int
	detail string
}

func main() {
	staged := flag.Bool("staged", false, "Check only git staged files (for pre-commit hooks)")
	root := flag.String("root", ".", "Repository root directory")
	flag.Parse()

	discoverServiceDirsInto(*root, knownServiceTypes)

	var (
		files []targetFile
		err   error
	)
	if *staged {
		files, err = collectStagedFiles(*root)
	} else {
		files, err = collectWorkspaceFiles(*root)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "[check-arch] error: %v\n", err)
		os.Exit(2)
	}

	var violations []violation
	for _, f := range files {
		vs, err := checkFile(f)
		if err != nil {
			fmt.Fprintf(os.Stderr, "[check-arch] error checking %s: %v\n", f.path, err)
			os.Exit(2)
		}
		violations = append(violations, vs...)
	}

	sort.Slice(violations, func(i, j int) bool {
		if violations[i].path != violations[j].path {
			return violations[i].path < violations[j].path
		}
		if violations[i].line != violations[j].line {
			return violations[i].line < violations[j].line
		}
		if violations[i].rule != violations[j].rule {
			return violations[i].rule < violations[j].rule
		}
		return violations[i].detail < violations[j].detail
	})

	modeSuffix := ""
	if *staged {
		modeSuffix = " (staged)"
	}

	if len(violations) > 0 {
		fmt.Printf("[check-arch] FAIL: %d architectural violation(s) found (scanned %d files%s)\n\n",
			len(violations), len(files), modeSuffix)
		for _, v := range violations {
			fmt.Printf("  [%s] %s:%d: %s\n", v.rule, v.path, v.line, v.detail)
		}
		fmt.Printf("\nHint: Drive service-specific behavior via ServiceMeta / interfaces instead of reverse imports or service-name branching.\n")
		os.Exit(1)
	}

	fmt.Printf("[check-arch] OK: %d file(s) checked%s, 0 architectural violation(s)\n", len(files), modeSuffix)
}

func discoverServiceDirsInto(root string, dst map[string]struct{}) {
	entries, err := os.ReadDir(filepath.Join(root, "internal", "services"))
	if err != nil {
		return
	}
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		dst[e.Name()] = struct{}{}
	}
}

func collectWorkspaceFiles(root string) ([]targetFile, error) {
	var out []targetFile
	seen := make(map[string]struct{})

	for _, target := range scanTargets {
		absTarget := filepath.Join(root, filepath.FromSlash(target))
		info, err := os.Stat(absTarget)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, fmt.Errorf("stat %s: %w", target, err)
		}

		if !info.IsDir() {
			relSlash := filepath.ToSlash(target)
			if _, ok := seen[relSlash]; ok || !shouldCheckPath(relSlash) {
				continue
			}
			data, err := os.ReadFile(absTarget)
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", relSlash, err)
			}
			if isGenerated(data) {
				continue
			}
			seen[relSlash] = struct{}{}
			out = append(out, targetFile{path: relSlash, data: data})
			continue
		}

		err = filepath.WalkDir(absTarget, func(p string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			rel, err := filepath.Rel(root, p)
			if err != nil {
				return err
			}
			relSlash := filepath.ToSlash(rel)

			if d.IsDir() {
				if shouldSkipDir(relSlash, d.Name()) {
					return filepath.SkipDir
				}
				return nil
			}
			if _, ok := seen[relSlash]; ok || !shouldCheckPath(relSlash) {
				return nil
			}
			data, err := os.ReadFile(p)
			if err != nil {
				return fmt.Errorf("read %s: %w", relSlash, err)
			}
			if isGenerated(data) {
				return nil
			}
			seen[relSlash] = struct{}{}
			out = append(out, targetFile{path: relSlash, data: data})
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func collectStagedFiles(root string) ([]targetFile, error) {
	cmd := exec.Command("git", "diff", "--cached", "--name-only", "--diff-filter=ACMR", "-z")
	cmd.Dir = root
	raw, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git diff --cached: %w", err)
	}
	if len(raw) == 0 {
		return nil, nil
	}

	var out []targetFile
	for _, entry := range bytes.Split(raw, []byte{0}) {
		if len(entry) == 0 {
			continue
		}
		relSlash := filepath.ToSlash(string(entry))
		if !shouldCheckPath(relSlash) {
			continue
		}
		showCmd := exec.Command("git", "show", ":"+relSlash)
		showCmd.Dir = root
		data, err := showCmd.Output()
		if err != nil {
			return nil, fmt.Errorf("git show :%s: %w", relSlash, err)
		}
		if isGenerated(data) {
			continue
		}
		out = append(out, targetFile{path: relSlash, data: data})
	}
	return out, nil
}

func shouldSkipDir(relSlash, baseName string) bool {
	if strings.HasPrefix(baseName, ".") && baseName != "." {
		return true
	}
	if baseName == "node_modules" {
		return true
	}
	if relSlash == "internal/console/dist" || strings.HasPrefix(relSlash, "internal/console/dist/") {
		return true
	}
	return false
}

func shouldCheckPath(relSlash string) bool {
	p := strings.TrimPrefix(relSlash, "./")
	if p == "internal/console/dist" || strings.HasPrefix(p, "internal/console/dist/") {
		return false
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "node_modules" || (strings.HasPrefix(seg, ".") && seg != ".") {
			return false
		}
	}
	return isInfraGoPath(p) || isCoreConsoleGoPath(p) || isSharedUITSXPath(p)
}

func isInfraGoPath(p string) bool {
	if !strings.HasPrefix(p, "internal/runtime/") && !strings.HasPrefix(p, "internal/snapshot/") {
		return false
	}
	return isNonTestGo(p)
}

func isCoreConsoleGoPath(p string) bool {
	if !strings.HasPrefix(p, "internal/core/") && !strings.HasPrefix(p, "internal/console/") {
		return false
	}
	return isNonTestGo(p)
}

func isSharedUITSXPath(p string) bool {
	if p == "web/src/app/modals/ServiceConfigDrawer.tsx" {
		return true
	}
	if !strings.HasPrefix(p, "web/src/components/workbench/") {
		return false
	}
	base := filepath.Base(p)
	return strings.HasSuffix(base, ".tsx") &&
		!strings.HasSuffix(base, ".test.tsx") &&
		!strings.HasSuffix(base, ".spec.tsx")
}

func isNonTestGo(p string) bool {
	base := filepath.Base(p)
	return strings.HasSuffix(base, ".go") && !strings.HasSuffix(base, "_test.go")
}

func isGenerated(content []byte) bool {
	const maxHeaderLines = 20
	remaining := content
	for i := 0; i < maxHeaderLines && len(remaining) > 0; i++ {
		var line []byte
		if idx := bytes.IndexByte(remaining, '\n'); idx >= 0 {
			line = remaining[:idx]
			remaining = remaining[idx+1:]
		} else {
			line = remaining
			remaining = nil
		}
		line = bytes.TrimSuffix(line, []byte{'\r'})
		if generatedHeaderRe.Match(line) {
			return true
		}
	}
	return false
}

func checkFile(f targetFile) ([]violation, error) {
	var out []violation
	if isInfraGoPath(f.path) {
		vs, err := checkInfraImports(f)
		if err != nil {
			return nil, err
		}
		out = append(out, vs...)
	}
	if isCoreConsoleGoPath(f.path) {
		vs, err := checkCoreServiceHardcoding(f)
		if err != nil {
			return nil, err
		}
		out = append(out, vs...)
	}
	if isSharedUITSXPath(f.path) {
		out = append(out, checkUIServiceHardcoding(f)...)
	}
	return out, nil
}

// Rule 1: internal/runtime and internal/snapshot MUST NOT import internal/services/...
func checkInfraImports(f targetFile) ([]violation, error) {
	fset := token.NewFileSet()
	parsed, err := parser.ParseFile(fset, f.path, f.data, parser.ImportsOnly)
	if err != nil {
		return nil, fmt.Errorf("parse imports: %w", err)
	}
	var out []violation
	for _, imp := range parsed.Imports {
		importPath, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		if importPath == forbiddenServicesPkgRoot || strings.HasPrefix(importPath, forbiddenServicesPkgRoot+"/") {
			out = append(out, violation{
				rule:   ruleInfraServiceImport,
				path:   f.path,
				line:   fset.Position(imp.Pos()).Line,
				detail: fmt.Sprintf("generic infra package must not import %q", importPath),
			})
		}
	}
	return out, nil
}

// Rule 2: internal/core and internal/console MUST NOT branch on hardcoded service names.
func checkCoreServiceHardcoding(f targetFile) ([]violation, error) {
	fset := token.NewFileSet()
	parsed, err := parser.ParseFile(fset, f.path, f.data, 0)
	if err != nil {
		return nil, fmt.Errorf("parse go ast: %w", err)
	}

	var out []violation
	ast.Inspect(parsed, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.BinaryExpr:
			if node.Op != token.EQL && node.Op != token.NEQ {
				return true
			}
			for _, side := range []ast.Expr{node.X, node.Y} {
				if svc, ok := matchedServiceLit(side); ok {
					out = append(out, violation{
						rule:   ruleCoreServiceHardcode,
						path:   f.path,
						line:   fset.Position(side.Pos()).Line,
						detail: fmt.Sprintf("hardcoded service type comparison (%s %q)", node.Op.String(), svc),
					})
				}
			}
		case *ast.CaseClause:
			for _, expr := range node.List {
				if svc, ok := matchedServiceLit(expr); ok {
					out = append(out, violation{
						rule:   ruleCoreServiceHardcode,
						path:   f.path,
						line:   fset.Position(expr.Pos()).Line,
						detail: fmt.Sprintf("hardcoded service type switch case (%q)", svc),
					})
				}
			}
		case *ast.CallExpr:
			if isStringsEqualFold(node.Fun) && len(node.Args) == 2 {
				for _, arg := range node.Args {
					if svc, ok := matchedServiceLit(arg); ok {
						out = append(out, violation{
							rule:   ruleCoreServiceHardcode,
							path:   f.path,
							line:   fset.Position(arg.Pos()).Line,
							detail: fmt.Sprintf("hardcoded service type comparison (strings.EqualFold with %q)", svc),
						})
					}
				}
			}
		}
		return true
	})
	return out, nil
}

func matchedServiceLit(expr ast.Expr) (string, bool) {
	lit, ok := expr.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	val, err := strconv.Unquote(lit.Value)
	if err != nil {
		return "", false
	}
	if _, exists := knownServiceTypes[val]; exists {
		return val, true
	}
	return "", false
}

func isStringsEqualFold(fun ast.Expr) bool {
	sel, ok := fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "EqualFold" {
		return false
	}
	ident, ok := sel.X.(*ast.Ident)
	return ok && ident.Name == "strings"
}

// Rule 3: shared workbench shell and ServiceConfigDrawer MUST NOT hardcode service-name checks.
func checkUIServiceHardcoding(f targetFile) []violation {
	stripped := stripTSComments(f.data)
	lines := bytes.Split(stripped, []byte{'\n'})

	var out []violation
	for idx, rawLine := range lines {
		lineNum := idx + 1
		line := string(rawLine)
		reportedOnLine := make(map[string]bool)

		checkPattern := func(re *regexp.Regexp, label string) {
			for _, m := range re.FindAllStringSubmatch(line, -1) {
				svc := m[1]
				if _, ok := knownServiceTypes[svc]; !ok {
					continue
				}
				if uiHardcodingAllowlist[f.path][svc] {
					continue
				}
				key := label + ":" + svc
				if reportedOnLine[key] {
					continue
				}
				reportedOnLine[key] = true
				out = append(out, violation{
					rule:   ruleUIServiceHardcode,
					path:   f.path,
					line:   lineNum,
					detail: fmt.Sprintf("hardcoded service type check (%s %q)", label, svc),
				})
			}
		}

		checkPattern(tsCompareRHSRe, "comparison")
		checkPattern(tsCompareLHSRe, "comparison")
		checkPattern(tsCaseRe, "case")
	}
	return out
}

// stripTSComments removes // and /* */ comments from TS/TSX source while
// preserving newline positions and keeping string/template literal contents intact.
func stripTSComments(src []byte) []byte {
	out := make([]byte, len(src))
	const (
		stateCode = iota
		stateLineComment
		stateBlockComment
		stateSingleQuote
		stateDoubleQuote
		stateTemplate
	)
	state := stateCode
	escaped := false

	for i := 0; i < len(src); i++ {
		c := src[i]
		switch state {
		case stateCode:
			if c == '/' && i+1 < len(src) {
				if src[i+1] == '/' {
					out[i] = ' '
					out[i+1] = ' '
					i++
					state = stateLineComment
					continue
				}
				if src[i+1] == '*' {
					out[i] = ' '
					out[i+1] = ' '
					i++
					state = stateBlockComment
					continue
				}
			}
			out[i] = c
			switch c {
			case '\'':
				state = stateSingleQuote
				escaped = false
			case '"':
				state = stateDoubleQuote
				escaped = false
			case '`':
				state = stateTemplate
				escaped = false
			}

		case stateLineComment:
			if c == '\n' {
				out[i] = '\n'
				state = stateCode
			} else {
				out[i] = ' '
			}

		case stateBlockComment:
			if c == '*' && i+1 < len(src) && src[i+1] == '/' {
				out[i] = ' '
				out[i+1] = ' '
				i++
				state = stateCode
			} else if c == '\n' {
				out[i] = '\n'
			} else {
				out[i] = ' '
			}

		case stateSingleQuote:
			out[i] = c
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '\'' || c == '\n' {
				state = stateCode
			}

		case stateDoubleQuote:
			out[i] = c
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' || c == '\n' {
				state = stateCode
			}

		case stateTemplate:
			out[i] = c
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '`' {
				state = stateCode
			}
		}
	}
	return out
}
