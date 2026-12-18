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

// resolveVersionDataDir stores each PostgreSQL major version under baseDataDir/v<major>
// (e.g. v18, v17, v16) so every version has a symmetric, isolated active/ + snapshots/
// layout. If a legacy root layout (baseDataDir/active/PG_VERSION) exists from an earlier
// release and is not currently running, it is migrated atomically into baseDataDir/v<legacyMajor>.
func resolveVersionDataDir(baseDataDir, targetVersion string) string {
	targetMajor := majorVersionToken(targetVersion)
	if targetMajor == "" {
		return baseDataDir
	}
	migrateLegacyRootDataDir(baseDataDir)
	return filepath.Join(baseDataDir, "v"+targetMajor)
}

func migrateLegacyRootDataDir(baseDataDir string) {
	legacyActive := filepath.Join(baseDataDir, "active")
	raw, err := os.ReadFile(filepath.Join(legacyActive, "PG_VERSION"))
	if err != nil {
		return
	}
	legacyMajor := majorVersionToken(string(raw))
	if legacyMajor == "" {
		return
	}
	// Do not move a live cluster's active directory while postmaster.pid points to an active process.
	if pidData, err := os.ReadFile(filepath.Join(legacyActive, "postmaster.pid")); err == nil {
		firstLine := strings.TrimSpace(strings.SplitN(string(pidData), "\n", 2)[0])
		if pid, parseErr := strconv.Atoi(firstLine); parseErr == nil && pid > 0 {
			info := inspectExistingPID(pid, legacyActive)
			if info.alive && info.isSamePostgres {
				return
			}
		}
	}

	destDir := filepath.Join(baseDataDir, "v"+legacyMajor)
	if _, err := os.Stat(filepath.Join(destDir, "active", "PG_VERSION")); err == nil {
		return
	}
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return
	}
	for _, sub := range []string{"active", "snapshots", "tls"} {
		src := filepath.Join(baseDataDir, sub)
		dst := filepath.Join(destDir, sub)
		if _, err := os.Stat(src); err != nil {
			continue
		}
		if _, err := os.Stat(dst); err == nil {
			continue
		}
		_ = os.Rename(src, dst)
	}
}
