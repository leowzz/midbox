//go:build ignore

// Zero-dependency file size harness gate for MidBox.
// Enforces the <= 800 lines per business source file constraint across
// cmd/, internal/, and web/src/ (.go, .ts, .tsx).
//
// Usage:
//
//	go run ./scripts/check-filesize.go --max=800
//	go run ./scripts/check-filesize.go --max=800 --staged
//	go run ./scripts/check-filesize.go --max=800 --warn=650
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

var (
	scanRoots = []string{"cmd", "internal", "web/src"}

	// Matches standard Go and JS/TS generated-file headers within the first 20 lines.
	generatedHeaderRe = regexp.MustCompile(`^\s*(?://|/\*|\*)\s*Code generated\b.*DO NOT EDIT\b`)
)

type fileStat struct {
	path  string
	lines int
}

func main() {
	maxLines := flag.Int("max", 800, "Maximum allowed lines per business source file")
	warnLines := flag.Int("warn", 650, "Warn when a file reaches at least this many lines (0 to disable)")
	staged := flag.Bool("staged", false, "Check only git staged files (for pre-commit hooks)")
	root := flag.String("root", ".", "Repository root directory")
	flag.Parse()

	if *maxLines <= 0 {
		fmt.Fprintf(os.Stderr, "[check-filesize] invalid --max=%d (must be > 0)\n", *maxLines)
		os.Exit(2)
	}
	if *warnLines < 0 {
		fmt.Fprintf(os.Stderr, "[check-filesize] invalid --warn=%d (must be >= 0)\n", *warnLines)
		os.Exit(2)
	}

	var (
		files []fileStat
		err   error
	)
	if *staged {
		files, err = collectStagedFiles(*root)
	} else {
		files, err = collectWorkspaceFiles(*root)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "[check-filesize] error: %v\n", err)
		os.Exit(2)
	}

	sort.Slice(files, func(i, j int) bool {
		if files[i].lines != files[j].lines {
			return files[i].lines > files[j].lines
		}
		return files[i].path < files[j].path
	})

	var violations []fileStat
	var warnings []fileStat
	for _, f := range files {
		if f.lines > *maxLines {
			violations = append(violations, f)
		} else if *warnLines > 0 && f.lines >= *warnLines {
			warnings = append(warnings, f)
		}
	}

	modeSuffix := ""
	if *staged {
		modeSuffix = " (staged)"
	}

	if len(violations) > 0 {
		fmt.Printf("[check-filesize] FAIL: %d file(s) exceed %d lines (scanned %d files%s)\n\n",
			len(violations), *maxLines, len(files), modeSuffix)
		fmt.Printf("  %6s  %7s  %s\n", "LINES", "OVER", "PATH")
		fmt.Printf("  %6s  %7s  %s\n", "-----", "----", "----")
		for _, v := range violations {
			over := fmt.Sprintf("+%d", v.lines-*maxLines)
			fmt.Printf("  %6d  %7s  %s\n", v.lines, over, v.path)
		}
		if len(warnings) > 0 {
			fmt.Printf("\n[check-filesize] WARN: %d file(s) approaching limit (>= %d lines):\n", len(warnings), *warnLines)
			for _, w := range warnings {
				fmt.Printf("  %6d  %s\n", w.lines, w.path)
			}
		}
		fmt.Printf("\nHint: Split oversized files by business domain (see AGENTS.md). Limit: <= %d lines.\n", *maxLines)
		os.Exit(1)
	}

	fmt.Printf("[check-filesize] OK: %d file(s) checked%s, all <= %d lines\n", len(files), modeSuffix, *maxLines)
	if len(warnings) > 0 {
		fmt.Printf("\nWARN: %d file(s) approaching limit (>= %d lines):\n", len(warnings), *warnLines)
		fmt.Printf("  %6s  %s\n", "LINES", "PATH")
		fmt.Printf("  %6s  %s\n", "-----", "----")
		for _, w := range warnings {
			fmt.Printf("  %6d  %s\n", w.lines, w.path)
		}
	}

	if len(files) > 0 {
		topN := 3
		if len(files) < topN {
			topN = len(files)
		}
		fmt.Printf("\nLargest files (Top %d):\n", topN)
		fmt.Printf("  %6s  %s\n", "LINES", "PATH")
		fmt.Printf("  %6s  %s\n", "-----", "----")
		for _, f := range files[:topN] {
			fmt.Printf("  %6d  %s\n", f.lines, f.path)
		}
	}
}

func collectWorkspaceFiles(root string) ([]fileStat, error) {
	var out []fileStat
	for _, sub := range scanRoots {
		absRoot := filepath.Join(root, filepath.FromSlash(sub))
		info, err := os.Stat(absRoot)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, fmt.Errorf("stat %s: %w", sub, err)
		}
		if !info.IsDir() {
			continue
		}

		err = filepath.WalkDir(absRoot, func(p string, d fs.DirEntry, walkErr error) error {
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
			if !shouldCheckPath(relSlash) {
				return nil
			}
			data, err := os.ReadFile(p)
			if err != nil {
				return fmt.Errorf("read %s: %w", relSlash, err)
			}
			if isGenerated(data) {
				return nil
			}
			out = append(out, fileStat{
				path:  relSlash,
				lines: countLines(data),
			})
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func collectStagedFiles(root string) ([]fileStat, error) {
	cmd := exec.Command("git", "diff", "--cached", "--name-only", "--diff-filter=ACMR", "-z")
	cmd.Dir = root
	raw, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git diff --cached: %w", err)
	}
	if len(raw) == 0 {
		return nil, nil
	}

	var out []fileStat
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
		out = append(out, fileStat{
			path:  relSlash,
			lines: countLines(data),
		})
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

	inScope := false
	for _, r := range scanRoots {
		if strings.HasPrefix(p, r+"/") {
			inScope = true
			break
		}
	}
	if !inScope {
		return false
	}

	if p == "internal/console/dist" || strings.HasPrefix(p, "internal/console/dist/") {
		return false
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "node_modules" || (strings.HasPrefix(seg, ".") && seg != ".") {
			return false
		}
	}

	base := filepath.Base(p)
	switch {
	case strings.HasSuffix(base, ".go"):
		return !strings.HasSuffix(base, "_test.go")
	case strings.HasSuffix(base, ".tsx"):
		return !strings.HasSuffix(base, ".test.tsx") && !strings.HasSuffix(base, ".spec.tsx")
	case strings.HasSuffix(base, ".ts"):
		return !strings.HasSuffix(base, ".d.ts") &&
			!strings.HasSuffix(base, ".test.ts") &&
			!strings.HasSuffix(base, ".spec.ts")
	default:
		return false
	}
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

func countLines(content []byte) int {
	if len(content) == 0 {
		return 0
	}
	n := bytes.Count(content, []byte{'\n'})
	if content[len(content)-1] != '\n' {
		n++
	}
	return n
}
