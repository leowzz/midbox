package postgres

import (
	"fmt"
	"io/fs"
	"os"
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
	case string:
		return t == "t" || t == "true" || t == "YES" || t == "1"
	default:
		return false
	}
}

func majorVersionToken(version string) string {
	v := strings.TrimSpace(version)
	if idx := strings.IndexByte(v, '.'); idx > 0 {
		return v[:idx]
	}
	return v
}

// resolveVersionDataDir keeps backward compatibility with an existing baseDataDir/active
// when its PG_VERSION matches targetVersion, and isolates incompatible major versions into
// baseDataDir/v<major> so switching PostgreSQL 18 <-> 17 <-> 16 works seamlessly without
// colliding PGDATA formats or losing earlier snapshots.
func resolveVersionDataDir(baseDataDir, targetVersion string) string {
	targetMajor := majorVersionToken(targetVersion)
	if targetMajor == "" {
		return baseDataDir
	}
	raw, err := os.ReadFile(filepath.Join(baseDataDir, "active", "PG_VERSION"))
	if err != nil {
		// Base directory has not been initialized yet; let the first chosen version use it directly.
		return baseDataDir
	}
	existingMajor := majorVersionToken(string(raw))
	if existingMajor == "" || existingMajor == targetMajor {
		return baseDataDir
	}
	return filepath.Join(baseDataDir, "v"+targetMajor)
}
