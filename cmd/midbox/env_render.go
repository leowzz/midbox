package main

import (
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"github.com/leo/midbox/internal/fsutil"
)

var (
	shellVarExprRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)
	nonEnvIdentRe  = regexp.MustCompile(`[^A-Z0-9]+`)
	tplIdentRe     = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

func appendMountEnvEntries(entries []envEntry, mounts map[string]string) []envEntry {
	if len(mounts) == 0 {
		return entries
	}
	aliases := make([]string, 0, len(mounts))
	for a := range mounts {
		aliases = append(aliases, a)
	}
	sort.Strings(aliases)
	for _, alias := range aliases {
		key := "MIDBOX_MOUNT_" + strings.Trim(nonEnvIdentRe.ReplaceAllString(strings.ToUpper(alias), "_"), "_")
		entries = append(entries, envEntry{Key: key, Value: mounts[alias]})
	}
	return entries
}

func buildEnvTemplateVars(ns string, entries []envEntry) map[string]string {
	vars := make(map[string]string, len(entries)+2)
	for _, e := range entries {
		vars[e.Key] = e.Value
	}
	if ns != "" {
		vars["MIDBOX_NS"] = ns
	}
	if pgURL := vars["POSTGRES_URL"]; strings.HasPrefix(pgURL, "postgresql://") {
		vars["POSTGRES_ASYNC_URL"] = "postgresql+asyncpg://" + strings.TrimPrefix(pgURL, "postgresql://")
	} else if strings.HasPrefix(pgURL, "postgres://") {
		vars["POSTGRES_ASYNC_URL"] = "postgresql+asyncpg://" + strings.TrimPrefix(pgURL, "postgres://")
	}
	return vars
}

// renderMustacheVars expands Go-template-style {{.VAR}} placeholders without
// importing text/template (which reaches reflect.Value.MethodByName and
// disables linker method dead-code elimination, adding ~1.7 MiB to the binary).
func renderMustacheVars(templateText string, vars map[string]string) (string, error) {
	var out strings.Builder
	out.Grow(len(templateText))

	rest := templateText
	trimNextLeading := false
	for {
		start := strings.Index(rest, "{{")
		if start < 0 {
			tail := rest
			if trimNextLeading {
				tail = strings.TrimLeftFunc(tail, unicode.IsSpace)
			}
			out.WriteString(tail)
			return out.String(), nil
		}

		prefix := rest[:start]
		if trimNextLeading {
			prefix = strings.TrimLeftFunc(prefix, unicode.IsSpace)
			trimNextLeading = false
		}

		afterOpen := rest[start+2:]
		end := strings.Index(afterOpen, "}}")
		if end < 0 {
			return "", fmt.Errorf("parse template: unclosed action")
		}
		expr := afterOpen[:end]
		rest = afterOpen[end+2:]

		trimLeft := len(expr) >= 2 && expr[0] == '-' && unicode.IsSpace(rune(expr[1]))
		if trimLeft {
			prefix = strings.TrimRightFunc(prefix, unicode.IsSpace)
			expr = expr[1:]
		}
		out.WriteString(prefix)

		if len(expr) >= 2 && expr[len(expr)-1] == '-' && unicode.IsSpace(rune(expr[len(expr)-2])) {
			trimNextLeading = true
			expr = expr[:len(expr)-1]
		}

		inner := strings.TrimSpace(expr)
		if strings.HasPrefix(inner, "/*") && strings.HasSuffix(inner, "*/") {
			continue
		}
		key, ok := parseEnvTemplateKey(inner)
		if !ok {
			return "", fmt.Errorf("parse template: unsupported action %q (supported: {{.VAR}})", inner)
		}
		out.WriteString(vars[key])
	}
}

func parseEnvTemplateKey(inner string) (string, bool) {
	if strings.HasPrefix(inner, ".") {
		key := inner[1:]
		if tplIdentRe.MatchString(key) {
			return key, true
		}
		return "", false
	}
	// Also accept `index . "KEY"` / `index . `KEY`` for map lookup parity.
	if strings.HasPrefix(inner, "index") {
		fields := strings.Fields(inner)
		if len(fields) == 3 && fields[0] == "index" && fields[1] == "." {
			if unquoted, err := strconv.Unquote(fields[2]); err == nil {
				return unquoted, true
			}
		}
	}
	return "", false
}

func renderEnvTemplate(templateText string, vars map[string]string) (string, error) {
	rendered := templateText
	if strings.Contains(rendered, "{{") {
		var err error
		rendered, err = renderMustacheVars(rendered, vars)
		if err != nil {
			return "", err
		}
	}

	rendered = shellVarExprRe.ReplaceAllStringFunc(rendered, func(match string) string {
		groups := shellVarExprRe.FindStringSubmatch(match)
		if len(groups) < 2 {
			return match
		}
		if val, ok := vars[groups[1]]; ok && val != "" {
			return val
		}
		if len(groups) >= 3 && groups[2] != "" {
			return groups[2]
		}
		if val, ok := vars[groups[1]]; ok {
			return val
		}
		return ""
	})
	return rendered, nil
}

func runEnvRender(templatePath, outPath, ns string, entries []envEntry, streams ioStreams) error {
	raw, err := os.ReadFile(templatePath)
	if err != nil {
		return runtimeError("read template %s: %v", templatePath, err)
	}
	vars := buildEnvTemplateVars(ns, entries)
	rendered, err := renderEnvTemplate(string(raw), vars)
	if err != nil {
		return runtimeError("render template %s: %v", templatePath, err)
	}
	if strings.TrimSpace(outPath) != "" {
		if err := fsutil.AtomicWriteFile(outPath, []byte(rendered), 0o644); err != nil {
			return runtimeError("write rendered file %s: %v", outPath, err)
		}
		return nil
	}
	_, err = streams.out.Write([]byte(rendered))
	return err
}
