package mysql

import (
	"fmt"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
)

func dirSizeBytes(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, statErr := d.Info(); statErr == nil && info.Mode().IsRegular() {
			total += info.Size()
		}
		return nil
	})
	return total
}

func optString(opts map[string]any, key, def string) string {
	if opts == nil {
		return def
	}
	v, ok := opts[key]
	if !ok || v == nil {
		return def
	}
	switch t := v.(type) {
	case string:
		if strings.TrimSpace(t) == "" {
			return def
		}
		return strings.TrimSpace(t)
	default:
		s := strings.TrimSpace(fmt.Sprintf("%v", v))
		if s == "" {
			return def
		}
		return s
	}
}

func optInt(opts map[string]any, key string, def int) int {
	if opts == nil {
		return def
	}
	v, ok := opts[key]
	if !ok || v == nil {
		return def
	}
	switch t := v.(type) {
	case int:
		return t
	case int64:
		return int(t)
	case float64:
		return int(t)
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(t)); err == nil {
			return n
		}
	}
	return def
}

func optBool(opts map[string]any, key string, def bool) bool {
	if opts == nil {
		return def
	}
	v, ok := opts[key]
	if !ok || v == nil {
		return def
	}
	switch t := v.(type) {
	case bool:
		return t
	case string:
		if b, err := strconv.ParseBool(strings.TrimSpace(t)); err == nil {
			return b
		}
	}
	return def
}

func asInt64(v any) int64 {
	switch t := v.(type) {
	case int64:
		return t
	case int:
		return int64(t)
	case float64:
		return int64(t)
	case string:
		n, _ := strconv.ParseInt(strings.TrimSpace(t), 10, 64)
		return n
	default:
		return 0
	}
}

func asString(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprintf("%v", v)
}

func asBool(v any) bool {
	switch t := v.(type) {
	case bool:
		return t
	case int64:
		return t != 0
	case string:
		lower := strings.ToLower(strings.TrimSpace(t))
		return lower == "t" || lower == "true" || lower == "yes" || lower == "1"
	default:
		return false
	}
}

// seriesToken normalizes a MySQL version string into its major.minor data-directory
// slot ("8.4", "8.0", or "5.7"). Shorthand "8" -> "8.4", "5" -> "5.7".
func seriesToken(version string) string {
	v := strings.TrimPrefix(strings.TrimSpace(version), "v")
	if v == "" {
		return defaultMySQLVersion
	}
	if idx := strings.IndexAny(v, "-+ "); idx > 0 {
		v = v[:idx]
	}
	switch v {
	case "8":
		return "8.4"
	case "5":
		return "5.7"
	}
	parts := strings.Split(v, ".")
	if len(parts) >= 2 {
		return parts[0] + "." + parts[1]
	}
	return v
}

// resolveVersionDataDir isolates each incompatible MySQL series under
// baseDataDir/v<series> (e.g. v8.4, v8.0, v5.7) with symmetric active/ + snapshots/.
func resolveVersionDataDir(baseDataDir, targetVersion string) string {
	series := seriesToken(targetVersion)
	if series == "" {
		return baseDataDir
	}
	return filepath.Join(baseDataDir, "v"+series)
}

func rawToStringSlice(v any) []string {
	if v == nil {
		return nil
	}
	switch items := v.(type) {
	case []string:
		return items
	case []any:
		out := make([]string, 0, len(items))
		for _, item := range items {
			if s := strings.TrimSpace(asString(item)); s != "" {
				out = append(out, s)
			}
		}
		return out
	case string:
		if s := strings.TrimSpace(items); s != "" {
			return []string{s}
		}
	}
	return nil
}
