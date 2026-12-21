package postgres

import (
	"context"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
	pgRuntime "github.com/leo/midbox/internal/runtime"
	"github.com/leo/midbox/internal/snapshot"
)

const (
	defaultQueryLimit = 500
	maxQueryLimit     = 5000
)

// InspectOffline handles read and maintenance inspect actions when the PostgreSQL
// process is stopped (including before the service has ever been started in this session).
func (s *Service) InspectOffline(ctx context.Context, dataDir string, opts map[string]any, action string, params map[string]any) (any, error) {
	if params == nil {
		params = map[string]any{}
	}
	version := optString(opts, "version", "")
	switch action {
	case "runtime.status":
		return s.inspectRuntimeStatusFor(version)
	case "extensions":
		return s.inspectExtensionsOffline(version, opts)
	case "extensions.catalog":
		return s.inspectExtensionsCatalog(ctx, version, optString(opts, "binary_dir", ""), optString(params, "q", ""), optBool(params, "remote", true))
	case "extensions.import":
		return s.inspectExtensionImport(ctx, version, "", optString(params, "name", ""), optString(params, "from", ""), false)
	case "extensions.install":
		return s.inspectExtensionInstall(ctx, version, optString(opts, "binary_dir", ""), "", optString(params, "name", ""), optString(params, "dist", ""), optString(params, "ext_version", ""), optString(params, "url", ""), false)
	case "extensions.remove":
		return s.inspectExtensionRemove(version, optString(params, "name", ""))
	case "snapshots.list":
		return s.inspectSnapshotsListFor(dataDir, version)
	case "snapshots.delete":
		return s.inspectSnapshotsDeleteFor(dataDir, version, optString(params, "name", ""))
	default:
		return nil, fmt.Errorf("postgres service is not running")
	}
}

// Inspect handles console workbench and CLI inspection/management actions.
func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	if params == nil {
		params = map[string]any{}
	}

	switch action {
	case "runtime.status":
		return s.inspectRuntimeStatusFor("")
	case "snapshots.list":
		return s.inspectSnapshotsListFor("", "")
	case "snapshots.delete":
		return s.inspectSnapshotsDeleteFor("", "", optString(params, "name", ""))
	case "extensions.catalog":
		return s.inspectExtensionsCatalog(ctx, optString(params, "version", ""), "", optString(params, "q", ""), optBool(params, "remote", true))
	case "extensions.import":
		return s.inspectExtensionImport(ctx, optString(params, "version", ""), optString(params, "database", ""), optString(params, "name", ""), optString(params, "from", ""), optBool(params, "enable", true))
	case "extensions.install":
		return s.inspectExtensionInstall(ctx, optString(params, "version", ""), "", optString(params, "database", ""), optString(params, "name", ""), optString(params, "dist", ""), optString(params, "ext_version", ""), optString(params, "url", ""), optBool(params, "enable", true))
	case "extensions.remove":
		return s.inspectExtensionRemove(optString(params, "version", ""), optString(params, "name", ""))
	}

	if !s.running.Load() {
		return nil, fmt.Errorf("postgres service is not running")
	}

	switch action {
	case "snapshots.create":
		return s.inspectSnapshotsCreate(ctx,
			optString(params, "name", ""),
			optString(params, "description", ""),
			optBool(params, "overwrite", false),
		)
	case "snapshots.apply":
		return s.inspectSnapshotsApply(ctx, optString(params, "name", ""))
	}

	// Wait if a snapshot operation is currently quiescing/restarting PostgreSQL.
	if err := s.waitForUnquiesced(ctx); err != nil {
		return nil, err
	}
	if !s.running.Load() {
		return nil, fmt.Errorf("postgres service is not running")
	}

	switch action {
	case "overview":
		return s.inspectOverview(ctx)
	case "databases":
		return s.inspectDatabases(ctx)
	case "database.create":
		return s.inspectDatabaseCreate(ctx, optString(params, "name", ""))
	case "database.drop":
		return s.inspectDatabaseDrop(ctx, optString(params, "name", ""))
	case "tables":
		return s.inspectTables(ctx, optString(params, "database", ""), optString(params, "schema", ""))
	case "table.schema":
		return s.inspectTableSchema(ctx,
			optString(params, "database", ""),
			optString(params, "schema", ""),
			optString(params, "table", ""),
		)
	case "table.rows":
		return s.inspectTableRows(ctx,
			optString(params, "database", ""),
			optString(params, "schema", ""),
			optString(params, "table", ""),
			optInt(params, "limit", 100),
			optInt(params, "offset", 0),
			optString(params, "order_by", ""),
			optString(params, "order_dir", "asc"),
			optString(params, "filter", ""),
		)
	case "query":
		return s.inspectQuery(ctx,
			optString(params, "database", ""),
			optString(params, "sql", ""),
			optInt(params, "limit", defaultQueryLimit),
		)
	case "extensions":
		return s.inspectExtensions(ctx, optString(params, "database", ""))
	case "extensions.enable":
		return s.inspectExtensionEnable(ctx, optString(params, "database", ""), optString(params, "name", ""), optBool(params, "cascade", false))
	case "extensions.disable":
		return s.inspectExtensionDisable(ctx, optString(params, "database", ""), optString(params, "name", ""), optBool(params, "cascade", false))
	case "connections.terminate":
		return s.inspectTerminateConnections(ctx, optString(params, "database", ""))
	case "state.digest":
		return s.CaptureStateDigest(ctx)
	case "canary.scan":
		rawCanaries := rawToStringSlice(params["canaries"])
		hits, err := s.ScanCanaries(ctx, rawCanaries, optInt(params, "limit", defaultCanaryScanLim))
		if err != nil {
			return nil, err
		}
		if hits == nil {
			hits = []core.CanaryHit{}
		}
		return map[string]any{"hits": hits, "total_hits": len(hits), "clean": len(hits) == 0}, nil
	case "seed":
		return s.inspectSeed(ctx, optString(params, "database", ""))
	default:
		return nil, fmt.Errorf("unsupported postgres inspect action %q", action)
	}
}

func (s *Service) runWireQuery(ctx context.Context, database, sql string, limit int) (*QueryResult, error) {
	s.totalOps.Add(1)
	res, err := QueryLimit(ctx, s.wireConfig(database), sql, limit)
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	return res, nil
}

func (s *Service) inspectOverview(ctx context.Context) (map[string]any, error) {
	s.mu.RLock()
	opts := s.opts
	database := s.database
	username := s.username
	tlsEnabled := s.tlsEnabled
	resolved := s.resolved
	snapMgr := s.snapMgr
	s.mu.RUnlock()

	version := s.displayVersion()
	runtimeSource := ""
	binDir := ""
	if resolved != nil {
		runtimeSource = resolved.Source
		binDir = resolved.BinDir
	}

	var activeSnapshot string
	var snapshotCount int
	var storageBytes int64
	if snapMgr != nil {
		if snaps, active, err := snapMgr.List(); err == nil {
			activeSnapshot = active
			snapshotCount = len(snaps)
		} else {
			activeSnapshot = snapMgr.ActiveSnapshotName()
		}
		storageBytes = dirSizeBytes(snapMgr.ActiveDir())
		s.storageBytes.Store(storageBytes)
	}

	var dbCount int64
	if res, err := s.runWireQuery(ctx, "postgres",
		`SELECT count(*) FROM pg_database WHERE datistemplate = false`, 0); err == nil && len(res.Rows) > 0 {
		dbCount = asInt64(res.Rows[0][0])
	}

	var tableCount int64
	if cnt, err := s.countUserTables(ctx, database); err == nil {
		tableCount = cnt
	}

	connHost := opts.Host
	if connHost == "" || connHost == "0.0.0.0" || connHost == "::" {
		connHost = "127.0.0.1"
	}
	connStr := fmt.Sprintf("postgresql://%s@%s:%d/%s", username, connHost, opts.Port, database)
	psqlCmd := fmt.Sprintf("psql %q", connStr)

	return map[string]any{
		"version":           version,
		"runtime_source":    runtimeSource,
		"bin_dir":           binDir,
		"database":          database,
		"username":          username,
		"host":              opts.Host,
		"port":              opts.Port,
		"tls_enabled":       tlsEnabled,
		"active_snapshot":   activeSnapshot,
		"snapshot_count":    snapshotCount,
		"database_count":    dbCount,
		"table_count":       tableCount,
		"storage_bytes":     storageBytes,
		"connection_string": connStr,
		"psql_command":      psqlCmd,
	}, nil
}

func (s *Service) inspectDatabaseCreate(ctx context.Context, name string) (map[string]any, error) {
	name = strings.TrimSpace(name)
	if err := validatePGIdentName(name); err != nil {
		return nil, fmt.Errorf("invalid database name %q: %w", name, err)
	}
	if _, err := s.runWireQuery(ctx, "postgres", fmt.Sprintf("CREATE DATABASE %s", quoteIdent(name)), 0); err != nil {
		return nil, err
	}
	return map[string]any{"created": name}, nil
}

func (s *Service) inspectDatabaseDrop(ctx context.Context, name string) (map[string]any, error) {
	name = strings.TrimSpace(name)
	if err := validatePGIdentName(name); err != nil {
		return nil, fmt.Errorf("invalid database name %q: %w", name, err)
	}
	switch strings.ToLower(name) {
	case "postgres", "template0", "template1":
		return nil, fmt.Errorf("cannot drop system database %q", name)
	}

	// Disconnect active sessions targeting the database before dropping it.
	termSQL := fmt.Sprintf(
		`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()`,
		quoteLiteral(name),
	)
	_, _ = s.runWireQuery(ctx, "postgres", termSQL, 0)

	if _, err := s.runWireQuery(ctx, "postgres", fmt.Sprintf("DROP DATABASE %s", quoteIdent(name)), 0); err != nil {
		return nil, err
	}
	return map[string]any{"dropped": name}, nil
}

func (s *Service) inspectQuery(ctx context.Context, database, sql string, limit int) (map[string]any, error) {
	sql = strings.TrimSpace(sql)
	if sql == "" {
		return nil, fmt.Errorf("sql parameter is required")
	}
	if limit <= 0 {
		limit = defaultQueryLimit
	}
	if limit > maxQueryLimit {
		limit = maxQueryLimit
	}

	start := time.Now()
	res, err := s.runWireQuery(ctx, database, sql, limit)
	durationMs := elapsedMs(start)
	if err != nil {
		return nil, err
	}

	return map[string]any{
		"columns":     res.Columns,
		"rows":        res.Rows,
		"row_count":   len(res.Rows),
		"command_tag": res.CommandTag,
		"duration_ms": durationMs,
		"truncated":   res.Truncated,
	}, nil
}

func (s *Service) resolveSnapshotManager(dataDir, overrideVersion string) *snapshot.Manager {
	s.mu.RLock()
	existing := s.snapMgr
	configuredDir := s.opts.DataDir
	configuredVer := s.version
	s.mu.RUnlock()

	if dataDir != "" {
		ver := overrideVersion
		if ver == "" {
			ver = configuredVer
		}
		if ver == "" {
			ver = defaultPGVersion
		}
		versionDir := resolveVersionDataDir(dataDir, ver)
		if existing != nil && filepath.Clean(existing.ActiveDir()) == filepath.Clean(filepath.Join(versionDir, "active")) {
			return existing
		}
		return snapshot.NewManager(versionDir)
	}

	if existing != nil {
		return existing
	}
	if configuredDir != "" {
		ver := overrideVersion
		if ver == "" {
			ver = configuredVer
		}
		if ver == "" {
			ver = defaultPGVersion
		}
		return snapshot.NewManager(resolveVersionDataDir(configuredDir, ver))
	}
	return nil
}

func (s *Service) inspectSnapshotsListFor(dataDir, overrideVersion string) (map[string]any, error) {
	snapMgr := s.resolveSnapshotManager(dataDir, overrideVersion)
	if snapMgr == nil {
		return map[string]any{
			"active_snapshot": "",
			"snapshots":       []snapshot.SnapshotMeta{},
		}, nil
	}

	snaps, active, err := snapMgr.List()
	if err != nil {
		return nil, err
	}
	if snaps == nil {
		snaps = []snapshot.SnapshotMeta{}
	}
	return map[string]any{
		"active_snapshot": active,
		"snapshots":       snaps,
	}, nil
}

func (s *Service) inspectSnapshotsCreate(ctx context.Context, name, description string, overwrite bool) (map[string]any, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, fmt.Errorf("snapshot name is required")
	}

	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	defer s.endQuiesce()

	if !s.running.Load() || s.snapMgr == nil {
		return nil, fmt.Errorf("postgres service is not running")
	}

	ver := s.displayVersion()
	start := time.Now()
	meta, err := s.snapMgr.Create(ctx, name, snapshot.CreateOptions{
		Description: strings.TrimSpace(description),
		Engine:      "postgres",
		Version:     ver,
		Overwrite:   overwrite,
		Hooks:       s.quiesceHooksLocked(),
	})
	if err != nil {
		s.errorCount.Add(1)
		_ = s.recoverProcessAfterSnapshotErrLocked(ctx)
		return nil, err
	}
	s.totalOps.Add(1)

	return map[string]any{
		"snapshot":    meta,
		"duration_ms": elapsedMs(start),
	}, nil
}

func (s *Service) inspectSnapshotsApply(ctx context.Context, name string) (map[string]any, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, fmt.Errorf("snapshot name is required")
	}

	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	defer s.endQuiesce()

	if !s.running.Load() || s.snapMgr == nil {
		return nil, fmt.Errorf("postgres service is not running")
	}

	start := time.Now()
	meta, backupName, err := s.snapMgr.Apply(ctx, name, snapshot.ApplyOptions{
		KeepBackup: true,
		Hooks:      s.quiesceHooksLocked(),
	})
	if err != nil {
		s.errorCount.Add(1)
		_ = s.recoverProcessAfterSnapshotErrLocked(ctx)
		return nil, err
	}
	s.totalOps.Add(1)
	gen := s.snapshotGeneration.Add(1)

	return map[string]any{
		"snapshot":            meta,
		"active_snapshot":     s.snapMgr.ActiveSnapshotName(),
		"snapshot_generation": gen,
		"duration_ms":         elapsedMs(start),
		"backup_name":         backupName,
	}, nil
}

func (s *Service) inspectSnapshotsDeleteFor(dataDir, overrideVersion, name string) (map[string]any, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, fmt.Errorf("snapshot name is required")
	}

	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	snapMgr := s.resolveSnapshotManager(dataDir, overrideVersion)
	if snapMgr == nil {
		return nil, fmt.Errorf("snapshot manager not initialized")
	}
	if err := snapMgr.Delete(name); err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	s.totalOps.Add(1)
	return map[string]any{"deleted": name}, nil
}

func (s *Service) inspectRuntimeStatusFor(overrideVersion string) (map[string]any, error) {
	s.mu.RLock()
	rtMgr := s.runtimeMgr
	version := s.version
	resolved := s.resolved
	s.mu.RUnlock()

	if overrideVersion != "" && overrideVersion != version {
		version = overrideVersion
		resolved = nil
	}
	if rtMgr == nil {
		rtMgr = pgRuntime.NewManager(pgRuntime.DefaultCacheDir())
	}
	if version == "" {
		version = defaultPGVersion
	}
	if resolved == nil {
		if r, err := rtMgr.Status("postgres", version); err == nil {
			resolved = r
		}
	}

	installed, err := rtMgr.ListInstalled("postgres")
	if err != nil || installed == nil {
		installed = []pgRuntime.Resolved{}
	}

	return map[string]any{
		"engine":             "postgres",
		"version":            version,
		"resolved":           resolved,
		"installed":          installed,
		"supported_versions": pgRuntime.SupportedVersions("postgres"),
		"cache_dir":          rtMgr.CacheDir(),
	}, nil
}

func elapsedMs(start time.Time) float64 {
	return math.Round(float64(time.Since(start).Microseconds())/10.0) / 100.0
}
