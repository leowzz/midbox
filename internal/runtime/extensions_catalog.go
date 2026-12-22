package runtime

import (
	"fmt"
	"strings"
)

type curatedExtensionSpec struct {
	Name            string
	DisplayName     string
	Aliases         []string
	Dist            string // PGXN distribution name (if on PGXN)
	FallbackVersion string
	Summary         string
	Category        string // "vector" | "index" | "ops" | "types" | "analytics"
	Homepage        string
	RequiresPreload bool
	PreloadLibrary  string
	// PrebuiltURL returns a direct prebuilt archive URL for (major, goos, goarch) if one exists.
	PrebuiltURL func(major, goos, goarch string) string
}

var curatedPGExtensions = []curatedExtensionSpec{
	{
		Name:            "vector",
		DisplayName:     "pgvector",
		Aliases:         []string{"pgvector", "vector", "embedding", "ai"},
		Dist:            "vector",
		FallbackVersion: "1.0.0",
		Summary:         "Open-source vector similarity search for Postgres (IVFFlat & HNSW indexes for AI embeddings).",
		Category:        "vector",
		Homepage:        "https://github.com/pgvector/pgvector",
		PrebuiltURL: func(major, goos, goarch string) string {
			// Official Windows prebuilts for PG 16/17/18 (lib/vector.dll + share/extension/vector.*).
			if goos == "windows" && goarch == "amd64" && (major == "16" || major == "17" || major == "18") {
				return fmt.Sprintf("https://github.com/andreiramani/pgvector_pgsql_windows/releases/download/1.0.0/vector.v1.0.0-pg%s.zip", major)
			}
			if major != "16" {
				return ""
			}
			target := postgresPlatformArtifacts[goos+"/"+goarch]
			if target != "aarch64-apple-darwin" && target != "x86_64-unknown-linux-gnu" && target != "x86_64-pc-windows-msvc" {
				return ""
			}
			return fmt.Sprintf("https://github.com/portalcorp/pgvector_compiled/releases/download/v0.16.105/pgvector-%s-pg16.tar.gz", target)
		},
	},
	{
		Name:            "vchord",
		DisplayName:     "VectorChord",
		Aliases:         []string{"vectorchord", "vchord", "vector"},
		FallbackVersion: "1.1.1",
		Summary:         "Scalable, low-latency, disk-optimized vector search extension for PostgreSQL (Linux prebuilt).",
		Category:        "vector",
		Homepage:        "https://github.com/tensorchord/VectorChord",
		RequiresPreload: true,
		PreloadLibrary:  "vchord",
		PrebuiltURL: func(major, goos, goarch string) string {
			if goos != "linux" || (major != "16" && major != "17" && major != "18") {
				return ""
			}
			var arch string
			switch goarch {
			case "amd64":
				arch = "x86_64-linux-gnu"
			case "arm64":
				arch = "aarch64-linux-gnu"
			default:
				return ""
			}
			return fmt.Sprintf("https://github.com/tensorchord/VectorChord/releases/download/1.1.1/postgresql-%s-vchord_1.1.1-1_%s.zip", major, arch)
		},
	},
	{
		Name:        "hypopg",
		DisplayName: "HypoPG",
		Aliases:     []string{"hypopg", "hypothetical", "index"},
		Dist:        "hypopg",
		Summary:     "Hypothetical indexes for PostgreSQL: test whether an index improves EXPLAIN plans without building it.",
		Category:    "index",
		Homepage:    "https://github.com/HypoPG/hypopg",
	},
	{
		Name:        "pg_uuidv7",
		DisplayName: "pg_uuidv7",
		Aliases:     []string{"uuidv7", "pg_uuidv7", "uuid"},
		Dist:        "pg_uuidv7",
		Summary:     "Generate time-ordered UUIDv7 values natively inside PostgreSQL.",
		Category:    "types",
		Homepage:    "https://github.com/fboulnois/pg_uuidv7",
	},
	{
		Name:            "pg_cron",
		DisplayName:     "pg_cron",
		Aliases:         []string{"cron", "pg_cron", "scheduler"},
		Dist:            "pg_cron",
		Summary:         "Run periodic jobs directly inside PostgreSQL using standard cron syntax.",
		Category:        "ops",
		Homepage:        "https://github.com/citusdata/pg_cron",
		RequiresPreload: true,
		PreloadLibrary:  "pg_cron",
	},
	{
		Name:        "pg_partman",
		DisplayName: "pg_partman",
		Aliases:     []string{"partman", "pg_partman", "partition"},
		Dist:        "pg_partman",
		Summary:     "Automated time-based and serial-based table partition management for PostgreSQL.",
		Category:    "ops",
		Homepage:    "https://github.com/pgpartman/pg_partman",
	},
	{
		Name:            "pg_stat_kcache",
		DisplayName:     "pg_stat_kcache",
		Aliases:         []string{"stat_kcache", "kcache", "pg_stat_kcache"},
		Dist:            "pg_stat_kcache",
		Summary:         "Collects OS-level CPU and disk I/O statistics per query alongside pg_stat_statements.",
		Category:        "ops",
		Homepage:        "https://github.com/powa-team/pg_stat_kcache",
		RequiresPreload: true,
		PreloadLibrary:  "pg_stat_kcache",
	},
	{
		Name:        "pg_repack",
		DisplayName: "pg_repack",
		Aliases:     []string{"repack", "pg_repack", "vacuum"},
		Dist:        "pg_repack",
		Summary:     "Remove bloat from tables and indexes online with minimal exclusive locks.",
		Category:    "ops",
		Homepage:    "https://github.com/reorg/pg_repack",
	},
	{
		Name:        "pg_ivm",
		DisplayName: "pg_ivm",
		Aliases:     []string{"ivm", "pg_ivm", "materialized"},
		Dist:        "pg_ivm",
		Summary:     "Incremental View Maintenance: keep materialized views automatically up to date.",
		Category:    "analytics",
		Homepage:    "https://github.com/sraoss/pg_ivm",
	},
	{
		Name:        "pg_hashids",
		DisplayName: "pg_hashids",
		Aliases:     []string{"hashids", "pg_hashids"},
		Dist:        "pg_hashids",
		Summary:     "Generate short, unique, non-sequential YouTube-like IDs from integers.",
		Category:    "types",
		Homepage:    "https://github.com/iCyberon/pg_hashids",
	},
	{
		Name:        "semver",
		DisplayName: "pg_semver",
		Aliases:     []string{"semver", "pg_semver"},
		Dist:        "semver",
		Summary:     "Semantic version data type with full comparison and indexing support.",
		Category:    "types",
		Homepage:    "https://github.com/theory/pg-semver",
	},
	{
		Name:        "roaringbitmap",
		DisplayName: "pg_roaringbitmap",
		Aliases:     []string{"roaringbitmap", "pg_roaringbitmap", "bitmap"},
		Dist:        "pg_roaringbitmap",
		Summary:     "Compressed roaring bitmap data type and set operations for fast analytics.",
		Category:    "analytics",
		Homepage:    "https://github.com/ChenHuajun/pg_roaringbitmap",
	},
	{
		Name:        "pgtap",
		DisplayName: "pgTAP",
		Aliases:     []string{"pgtap", "tap", "testing"},
		Dist:        "pgtap",
		Summary:     "Comprehensive TAP-emitting unit testing framework for PostgreSQL.",
		Category:    "ops",
		Homepage:    "https://pgtap.org",
	},
}

func findCuratedPGExtension(name string) (curatedExtensionSpec, bool) {
	norm := NormalizeExtensionName(name)
	for _, spec := range curatedPGExtensions {
		if spec.Name == norm || strings.EqualFold(spec.Dist, norm) {
			return spec, true
		}
		for _, a := range spec.Aliases {
			if strings.EqualFold(a, norm) {
				return spec, true
			}
		}
	}
	return curatedExtensionSpec{}, false
}

func matchesCuratedQuery(spec curatedExtensionSpec, q string) bool {
	if strings.Contains(strings.ToLower(spec.Name), q) ||
		strings.Contains(strings.ToLower(spec.DisplayName), q) ||
		strings.Contains(strings.ToLower(spec.Summary), q) ||
		strings.Contains(strings.ToLower(spec.Category), q) {
		return true
	}
	for _, a := range spec.Aliases {
		if strings.Contains(strings.ToLower(a), q) {
			return true
		}
	}
	return false
}
