package postgres

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	pgRuntime "github.com/leo/midbox/internal/runtime"
)

type pgConfKV struct {
	Key   string
	Value string
}

var (
	validPGConfKeyRe = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_.]*$`)
	validLibraryRe   = regexp.MustCompile(`^[a-zA-Z0-9_./$-]+$`)
)

var forbiddenCustomConfKeys = map[string]struct{}{
	"port":             {},
	"listen_addresses": {},
	"data_directory":   {},
	"hba_file":         {},
	"ident_file":       {},
	"ssl_cert_file":    {},
	"ssl_key_file":     {},
}

func parseExtensionList(raw any) ([]string, error) {
	items := rawToStringSlice(raw)
	if len(items) == 0 {
		return nil, nil
	}
	norm := pgRuntime.NormalizeExtensionList(items)
	for _, ext := range norm {
		if err := validatePGIdentName(ext); err != nil {
			return nil, fmt.Errorf("invalid extension name %q: %w", ext, err)
		}
	}
	return norm, nil
}

func parseLibraryList(raw any) ([]string, error) {
	items := rawToStringSlice(raw)
	if len(items) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, item := range items {
		lib := strings.TrimSpace(item)
		if lib == "" {
			continue
		}
		if !validLibraryRe.MatchString(lib) {
			return nil, fmt.Errorf("invalid shared_preload_libraries entry %q", lib)
		}
		if _, dup := seen[lib]; dup {
			continue
		}
		seen[lib] = struct{}{}
		out = append(out, lib)
	}
	return out, nil
}

func rawToStringSlice(raw any) []string {
	if raw == nil {
		return nil
	}
	var parts []string
	switch v := raw.(type) {
	case string:
		for _, tok := range strings.Split(v, ",") {
			if t := strings.TrimSpace(tok); t != "" {
				parts = append(parts, t)
			}
		}
	case []string:
		for _, tok := range v {
			if t := strings.TrimSpace(tok); t != "" {
				parts = append(parts, t)
			}
		}
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok {
				if t := strings.TrimSpace(s); t != "" {
					parts = append(parts, t)
				}
			}
		}
	default:
		for _, tok := range strings.Split(fmt.Sprintf("%v", v), ",") {
			if t := strings.TrimSpace(tok); t != "" {
				parts = append(parts, t)
			}
		}
	}
	return parts
}

func parseCustomConf(raw string) ([]pgConfKV, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	var out []pgConfKV
	normalized := strings.ReplaceAll(trimmed, "\r\n", "\n")
	for _, line := range strings.Split(normalized, "\n") {
		for _, stmt := range strings.Split(line, ";") {
			entry := strings.TrimSpace(stmt)
			if entry == "" || strings.HasPrefix(entry, "#") {
				continue
			}
			eq := strings.IndexByte(entry, '=')
			if eq <= 0 {
				return nil, fmt.Errorf("invalid custom_conf entry %q (expected key = value)", entry)
			}
			key := strings.ToLower(strings.TrimSpace(entry[:eq]))
			val := strings.TrimSpace(entry[eq+1:])
			if !validPGConfKeyRe.MatchString(key) {
				return nil, fmt.Errorf("invalid custom_conf key %q", key)
			}
			if _, blocked := forbiddenCustomConfKeys[key]; blocked {
				return nil, fmt.Errorf("custom_conf key %q is managed by MidBox and cannot be overridden", key)
			}
			if strings.ContainsAny(val, "\r\n") {
				return nil, fmt.Errorf("invalid custom_conf value for %q", key)
			}
			out = append(out, pgConfKV{Key: key, Value: val})
		}
	}
	return out, nil
}

func formatCustomConfValue(val string) string {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return "''"
	}
	// Preserve already-quoted values (strip outer single quotes and re-escape cleanly).
	if len(trimmed) >= 2 && trimmed[0] == '\'' && trimmed[len(trimmed)-1] == '\'' {
		return "'" + escapePGConfString(trimmed[1:len(trimmed)-1]) + "'"
	}
	// Keep bare numbers and booleans unquoted.
	if _, err := strconv.ParseFloat(trimmed, 64); err == nil {
		return trimmed
	}
	switch strings.ToLower(trimmed) {
	case "on", "off", "true", "false", "yes", "no":
		return strings.ToLower(trimmed)
	}
	return "'" + escapePGConfString(trimmed) + "'"
}

type pgStartExtras struct {
	extensions        []string
	sharedPreloadLibs []string
	customConf        []pgConfKV
}

func parsePGStartExtras(opts map[string]any) (pgStartExtras, error) {
	var ex pgStartExtras
	var err error
	if opts != nil {
		ex.extensions, err = parseExtensionList(opts["extensions"])
		if err != nil {
			return ex, err
		}
		ex.sharedPreloadLibs, err = parseLibraryList(opts["shared_preload_libraries"])
		if err != nil {
			return ex, err
		}
		ex.customConf, err = parseCustomConf(optString(opts, "custom_conf", ""))
		if err != nil {
			return ex, err
		}
	}
	return ex, nil
}

func (s *Service) ensureExtensions(ctx context.Context) error {
	s.mu.RLock()
	exts := append([]string(nil), s.extensions...)
	dbName := s.database
	s.mu.RUnlock()

	if len(exts) == 0 {
		return nil
	}
	cfg := s.wireConfig(dbName)
	for _, ext := range exts {
		sql := fmt.Sprintf("CREATE EXTENSION IF NOT EXISTS %s", quoteIdent(ext))
		if _, err := Query(ctx, cfg, sql); err != nil {
			return fmt.Errorf("create extension %q in database %q: %w", ext, dbName, err)
		}
	}
	return nil
}

func (s *Service) overlayConfPaths(resolved *pgRuntime.Resolved, majorToken string) (dynamicLibPath, extControlPath string) {
	if resolved == nil {
		return "", ""
	}
	if resolved.OverlayLibDir != "" && pgRuntime.HasOverlayFiles(resolved.OverlayLibDir) {
		dynamicLibPath = resolved.OverlayLibDir + ":$libdir"
	}
	majorNum, _ := strconv.Atoi(majorToken)
	if majorNum >= 18 && resolved.OverlayShareDir != "" && pgRuntime.HasOverlayFiles(resolved.OverlayShareDir) {
		extControlPath = resolved.OverlayShareDir + ":$system"
	}
	return dynamicLibPath, extControlPath
}

func (s *Service) inspectExtensions(ctx context.Context, database string) (map[string]any, error) {
	s.mu.RLock()
	required := append([]string(nil), s.extensions...)
	rtMgr := s.runtimeMgr
	version := s.version
	resolved := s.resolved
	if database == "" {
		database = s.database
	}
	s.mu.RUnlock()

	if rtMgr == nil {
		rtMgr = pgRuntime.NewManager(pgRuntime.DefaultCacheDir())
	}
	if version == "" {
		version = defaultPGVersion
	}
	overlayNames := make(map[string]pgRuntime.ExtensionInfo)
	binDir := ""
	if resolved != nil {
		binDir = resolved.BinDir
	}
	if rtExts, listErr := rtMgr.ListExtensions(ctx, "postgres", version, binDir); listErr == nil {
		for _, info := range rtExts {
			if info.Source == "overlay" {
				overlayNames[strings.ToLower(info.Name)] = info
			}
		}
	}
	ovShare, ovLib, _ := rtMgr.OverlayDirs("postgres", version)

	const sql = `
SELECT a.name,
       COALESCE(a.default_version, ''),
       COALESCE(e.extversion, ''),
       (e.oid IS NOT NULL) AS installed,
       COALESCE(a.comment, '')
FROM pg_available_extensions a
LEFT JOIN pg_extension e ON e.extname = a.name
ORDER BY a.name`

	res, err := s.runWireQuery(ctx, database, sql, 1000)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(res.Rows))
	items := make([]map[string]any, 0, len(res.Rows))
	for _, row := range res.Rows {
		if len(row) < 5 {
			continue
		}
		name := asString(row[0])
		low := strings.ToLower(name)
		seen[low] = true
		source := "builtin"
		sourceURL := ""
		controlPath := ""
		if ov, isOv := overlayNames[low]; isOv {
			source = "overlay"
			sourceURL = ov.SourceURL
			controlPath = ov.ControlPath
		}
		items = append(items, map[string]any{
			"name":              name,
			"default_version":   asString(row[1]),
			"installed_version": asString(row[2]),
			"installed":         asBool(row[3]),
			"comment":           asString(row[4]),
			"source":            source,
			"source_url":        sourceURL,
			"control_path":      controlPath,
		})
	}
	// Include overlay extensions not yet visible to the running PG instance (e.g. imported before restart).
	for low, ov := range overlayNames {
		if seen[low] {
			continue
		}
		items = append(items, map[string]any{
			"name":              ov.Name,
			"default_version":   ov.Version,
			"installed_version": "",
			"installed":         false,
			"comment":           "",
			"source":            "overlay",
			"source_url":        ov.SourceURL,
			"control_path":      ov.ControlPath,
			"pending_restart":   true,
		})
	}
	if required == nil {
		required = []string{}
	}
	return map[string]any{
		"engine":            "postgres",
		"version":           s.displayVersion(),
		"database":          database,
		"required":          required,
		"overlay_share_dir": ovShare,
		"overlay_lib_dir":   ovLib,
		"extensions":        items,
	}, nil
}

func (s *Service) inspectExtensionEnable(ctx context.Context, database, name string, cascade bool) (map[string]any, error) {
	extName := pgRuntime.NormalizeExtensionName(name)
	if err := validatePGIdentName(extName); err != nil {
		return nil, fmt.Errorf("invalid extension name %q: %w", name, err)
	}
	if strings.TrimSpace(database) == "" {
		s.mu.RLock()
		database = s.database
		s.mu.RUnlock()
	}
	sql := fmt.Sprintf("CREATE EXTENSION IF NOT EXISTS %s", quoteIdent(extName))
	if cascade {
		sql += " CASCADE"
	}
	if _, err := s.runWireQuery(ctx, database, sql, 0); err != nil {
		return nil, err
	}
	return map[string]any{
		"enabled":  extName,
		"database": database,
		"cascade":  cascade,
	}, nil
}

func (s *Service) inspectExtensionDisable(ctx context.Context, database, name string, cascade bool) (map[string]any, error) {
	extName := pgRuntime.NormalizeExtensionName(name)
	if err := validatePGIdentName(extName); err != nil {
		return nil, fmt.Errorf("invalid extension name %q: %w", name, err)
	}
	if strings.TrimSpace(database) == "" {
		s.mu.RLock()
		database = s.database
		s.mu.RUnlock()
	}
	sql := fmt.Sprintf("DROP EXTENSION IF EXISTS %s", quoteIdent(extName))
	if cascade {
		sql += " CASCADE"
	}
	if _, err := s.runWireQuery(ctx, database, sql, 0); err != nil {
		return nil, err
	}
	return map[string]any{
		"disabled": extName,
		"database": database,
		"cascade":  cascade,
	}, nil
}

func (s *Service) inspectExtensionImport(ctx context.Context, overrideVersion, database, name, fromPath string, autoEnable bool) (map[string]any, error) {
	if strings.TrimSpace(fromPath) == "" {
		return nil, fmt.Errorf("from path is required")
	}
	rtMgr, ver := s.resolveExtRuntime(overrideVersion)
	info, err := rtMgr.ImportExtension(ctx, "postgres", ver, name, fromPath)
	if err != nil {
		return nil, err
	}
	enabled, targetDB, enableErr, restartRec := s.tryAutoEnableExtension(ctx, database, info.Name, autoEnable, false)
	out := map[string]any{
		"extension":           info,
		"version":             ver,
		"enabled":             enabled,
		"database":            targetDB,
		"restart_recommended": restartRec,
	}
	if enableErr != "" {
		out["enable_error"] = enableErr
	}
	return out, nil
}

func (s *Service) inspectExtensionsCatalog(ctx context.Context, overrideVersion, binaryDir, query string, includeRemote bool) (*pgRuntime.RemoteExtensionSearchResult, error) {
	rtMgr, ver, binDir := s.resolveExtRuntimeWithBin(overrideVersion, binaryDir)
	return rtMgr.SearchRemoteExtensions(ctx, "postgres", ver, binDir, query, includeRemote)
}

func (s *Service) inspectExtensionInstall(ctx context.Context, overrideVersion, binaryDir, database, name, dist, extVersion, customURL string, autoEnable bool) (map[string]any, error) {
	if strings.TrimSpace(name) == "" {
		return nil, fmt.Errorf("extension name is required")
	}
	rtMgr, ver, binDir := s.resolveExtRuntimeWithBin(overrideVersion, binaryDir)
	res, err := rtMgr.InstallRemoteExtension(ctx, "postgres", ver, binDir, pgRuntime.RemoteExtensionInstallRequest{
		Name:      name,
		Dist:      dist,
		Version:   extVersion,
		CustomURL: customURL,
	})
	if err != nil {
		return nil, err
	}
	enabled, targetDB, enableErr, restartRec := s.tryAutoEnableExtension(ctx, database, res.Extension.Name, autoEnable, res.RequiresPreload)
	out := map[string]any{
		"extension":           res.Extension,
		"version":             res.Version,
		"build_method":        res.BuildMethod,
		"source_url":          res.SourceURL,
		"requires_preload":    res.RequiresPreload,
		"preload_library":     res.PreloadLibrary,
		"enabled":             enabled,
		"database":            targetDB,
		"restart_recommended": restartRec,
	}
	if enableErr != "" {
		out["enable_error"] = enableErr
	}
	return out, nil
}

func (s *Service) tryAutoEnableExtension(ctx context.Context, database, extName string, autoEnable, requiresPreload bool) (enabled bool, targetDB string, enableErr string, restartRecommended bool) {
	if !s.running.Load() {
		return false, "", "", false
	}
	if requiresPreload || !autoEnable {
		return false, "", "", true
	}
	targetDB = strings.TrimSpace(database)
	if targetDB == "" {
		s.mu.RLock()
		targetDB = s.database
		s.mu.RUnlock()
	}
	if _, err := s.inspectExtensionEnable(ctx, targetDB, extName, true); err != nil {
		return false, targetDB, err.Error(), true
	}
	return true, targetDB, "", false
}

func (s *Service) inspectExtensionRemove(overrideVersion, name string) (map[string]any, error) {
	if strings.TrimSpace(name) == "" {
		return nil, fmt.Errorf("extension name is required")
	}
	rtMgr, ver := s.resolveExtRuntime(overrideVersion)
	if err := rtMgr.RemoveExtension("postgres", ver, name); err != nil {
		return nil, err
	}
	return map[string]any{
		"removed": pgRuntime.NormalizeExtensionName(name),
		"version": ver,
	}, nil
}

func (s *Service) resolveExtRuntime(overrideVersion string) (*pgRuntime.Manager, string) {
	rtMgr, ver, _ := s.resolveExtRuntimeWithBin(overrideVersion, "")
	return rtMgr, ver
}

func (s *Service) resolveExtRuntimeWithBin(overrideVersion, overrideBinDir string) (*pgRuntime.Manager, string, string) {
	s.mu.RLock()
	rtMgr := s.runtimeMgr
	ver := s.version
	binDir := ""
	if s.resolved != nil {
		binDir = s.resolved.BinDir
	}
	s.mu.RUnlock()
	if strings.TrimSpace(overrideVersion) != "" {
		ver = strings.TrimSpace(overrideVersion)
	}
	if strings.TrimSpace(overrideBinDir) != "" {
		binDir = strings.TrimSpace(overrideBinDir)
	}
	if ver == "" {
		ver = defaultPGVersion
	}
	if rtMgr == nil {
		rtMgr = pgRuntime.NewManager(pgRuntime.DefaultCacheDir())
	}
	return rtMgr, ver, binDir
}

func (s *Service) inspectExtensionsOffline(version string, opts map[string]any) (map[string]any, error) {
	s.mu.RLock()
	rtMgr := s.runtimeMgr
	if version == "" {
		version = s.version
	}
	s.mu.RUnlock()

	if rtMgr == nil {
		rtMgr = pgRuntime.NewManager(pgRuntime.DefaultCacheDir())
	}
	if version == "" {
		version = defaultPGVersion
	}
	exts, err := rtMgr.ListExtensions(context.Background(), "postgres", version, optString(opts, "binary_dir", ""))
	if err != nil {
		return nil, err
	}
	if exts == nil {
		exts = []pgRuntime.ExtensionInfo{}
	}
	required, _ := parseExtensionList(opts["extensions"])
	if required == nil {
		required = []string{}
	}
	ovShare, ovLib, _ := rtMgr.OverlayDirs("postgres", version)
	return map[string]any{
		"engine":            "postgres",
		"version":           version,
		"required":          required,
		"overlay_share_dir": ovShare,
		"overlay_lib_dir":   ovLib,
		"extensions":        exts,
	}, nil
}

func (s *Service) inspectTerminateConnections(ctx context.Context, database string) (map[string]any, error) {
	whereDB := "pid <> pg_backend_pid() AND backend_type = 'client backend'"
	if strings.TrimSpace(database) != "" {
		whereDB += " AND datname = " + quoteLiteral(strings.TrimSpace(database))
	}
	sql := "SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)) FROM pg_stat_activity WHERE " + whereDB
	res, err := s.runWireQuery(ctx, "postgres", sql, 0)
	if err != nil {
		return nil, err
	}
	var terminated int64
	if len(res.Rows) > 0 && len(res.Rows[0]) > 0 {
		terminated = asInt64(res.Rows[0][0])
	}
	return map[string]any{
		"terminated": terminated,
		"database":   strings.TrimSpace(database),
	}, nil
}
