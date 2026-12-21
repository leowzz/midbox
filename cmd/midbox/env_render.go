package main

import (
	"bytes"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"text/template"

	"github.com/leo/midbox/internal/fsutil"
)

var (
	shellVarExprRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)
	nonEnvIdentRe  = regexp.MustCompile(`[^A-Z0-9]+`)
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

func renderEnvTemplate(templateText string, vars map[string]string) (string, error) {
	rendered := templateText
	if strings.Contains(rendered, "{{") {
		tmpl, err := template.New("env").Option("missingkey=zero").Parse(rendered)
		if err != nil {
			return "", fmt.Errorf("parse template: %w", err)
		}
		var buf bytes.Buffer
		if err := tmpl.Execute(&buf, vars); err != nil {
			return "", fmt.Errorf("execute template: %w", err)
		}
		rendered = buf.String()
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
