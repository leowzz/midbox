package runtime

import (
	"fmt"
	"regexp"
	"strings"
)

const (
	DefaultMySQLBaseURL = "https://cdn.mysql.com/archives"
)

type mysqlArtifactSpec struct {
	DefaultVersion string
	FileTemplate   string // %s receives fullVersion
}

// Verified permanent Oracle MySQL Community Server CDN archive artifacts
// (https://cdn.mysql.com/archives/mysql-<series>/<file>), supporting direct
// HTTP Range resume without redirects.
//
// Notes:
//   - 8.4 LTS and 8.0 use Linux `-minimal.tar.xz` on amd64 (~61-66 MiB vs ~900 MiB full).
//   - 5.7.31 is the final official macOS tarball published by Oracle for the 5.7 series;
//     on darwin/arm64 it runs via Rosetta 2. Oracle did not publish Linux arm64 5.7 binaries.
var mysqlSeriesArtifacts = map[string]map[string]mysqlArtifactSpec{
	"8.4": {
		"darwin/arm64":  {DefaultVersion: "8.4.8", FileTemplate: "mysql-%s-macos15-arm64.tar.gz"},
		"darwin/amd64":  {DefaultVersion: "8.4.8", FileTemplate: "mysql-%s-macos15-x86_64.tar.gz"},
		"linux/amd64":   {DefaultVersion: "8.4.8", FileTemplate: "mysql-%s-linux-glibc2.28-x86_64-minimal.tar.xz"},
		"linux/arm64":   {DefaultVersion: "8.4.8", FileTemplate: "mysql-%s-linux-glibc2.28-aarch64.tar.xz"},
		"windows/amd64": {DefaultVersion: "8.4.8", FileTemplate: "mysql-%s-winx64.zip"},
	},
	"8.0": {
		"darwin/arm64":  {DefaultVersion: "8.0.44", FileTemplate: "mysql-%s-macos15-arm64.tar.gz"},
		"darwin/amd64":  {DefaultVersion: "8.0.44", FileTemplate: "mysql-%s-macos15-x86_64.tar.gz"},
		"linux/amd64":   {DefaultVersion: "8.0.44", FileTemplate: "mysql-%s-linux-glibc2.17-x86_64-minimal.tar.xz"},
		"linux/arm64":   {DefaultVersion: "8.0.44", FileTemplate: "mysql-%s-linux-glibc2.28-aarch64.tar.xz"},
		"windows/amd64": {DefaultVersion: "8.0.44", FileTemplate: "mysql-%s-winx64.zip"},
	},
	"5.7": {
		"darwin/arm64":  {DefaultVersion: "5.7.31", FileTemplate: "mysql-%s-macos10.14-x86_64.tar.gz"},
		"darwin/amd64":  {DefaultVersion: "5.7.31", FileTemplate: "mysql-%s-macos10.14-x86_64.tar.gz"},
		"linux/amd64":   {DefaultVersion: "5.7.44", FileTemplate: "mysql-%s-linux-glibc2.12-x86_64.tar.gz"},
		"windows/amd64": {DefaultVersion: "5.7.44", FileTemplate: "mysql-%s-winx64.zip"},
	},
}

var (
	mysqlVersionLineRe = regexp.MustCompile(`\bVer\s+(\d+\.\d+\.\d+(?:[-+][0-9A-Za-z._-]+)?)`)
	mysqlFallbackVerRe = regexp.MustCompile(`\b(\d+\.\d+\.\d+)\b`)
)

func mysqlDefaultSeries() string {
	return "8.4"
}

func mysqlRequiredBinaries(goos string) []string {
	return []string{
		binaryName("mysqld", goos),
	}
}

// parseMySQLSeries normalizes a requested or detected MySQL version string
// into one of the supported major.minor series slots: "8.4", "8.0", or "5.7".
// Shorthand "8" resolves to "8.4" (LTS) and "5" resolves to "5.7".
func parseMySQLSeries(raw string) (string, error) {
	v := strings.TrimPrefix(strings.TrimSpace(raw), "v")
	if v == "" {
		return mysqlDefaultSeries(), nil
	}
	if strings.ContainsAny(v, `/\`) || strings.Contains(v, "..") {
		return "", fmt.Errorf("%w: mysql %q", ErrUnsupportedVersion, raw)
	}
	switch v {
	case "8":
		return "8.4", nil
	case "5":
		return "5.7", nil
	}

	// Strip optional suffix like -log / -debug / -community.
	core := v
	if idx := strings.IndexAny(core, "-+"); idx > 0 {
		core = core[:idx]
	}
	parts := strings.Split(core, ".")
	if len(parts) < 2 || len(parts) > 3 {
		return "", fmt.Errorf("%w: mysql %q (supported: %s)",
			ErrUnsupportedVersion, raw, strings.Join(SupportedVersions(EngineMySQL), ", "))
	}
	for _, p := range parts {
		if p == "" {
			return "", fmt.Errorf("%w: mysql %q", ErrUnsupportedVersion, raw)
		}
		for i := 0; i < len(p); i++ {
			if p[i] < '0' || p[i] > '9' {
				return "", fmt.Errorf("%w: mysql %q", ErrUnsupportedVersion, raw)
			}
		}
	}

	series := parts[0] + "." + parts[1]
	if _, ok := mysqlSeriesArtifacts[series]; !ok {
		return "", fmt.Errorf("%w: mysql %q (supported: %s)",
			ErrUnsupportedVersion, raw, strings.Join(SupportedVersions(EngineMySQL), ", "))
	}
	return series, nil
}

func resolveMySQLVersion(requested, goos, goarch string) (series, fullVersion string, spec mysqlArtifactSpec, err error) {
	trimmed := strings.TrimPrefix(strings.TrimSpace(requested), "v")
	series, err = parseMySQLSeries(trimmed)
	if err != nil {
		return "", "", mysqlArtifactSpec{}, err
	}

	platforms := mysqlSeriesArtifacts[series]
	platformKey := goos + "/" + goarch
	spec, ok := platforms[platformKey]
	if !ok {
		if series == "5.7" && platformKey == "linux/arm64" {
			return "", "", mysqlArtifactSpec{}, fmt.Errorf("%w: mysql 5.7 has no official Oracle linux/arm64 binary (use version 8.4 or 8.0, or configure binary_dir/download_url)",
				ErrUnsupportedPlatform)
		}
		return "", "", mysqlArtifactSpec{}, fmt.Errorf("%w: mysql %s on %s", ErrUnsupportedPlatform, series, platformKey)
	}

	if semverFullRe.MatchString(trimmed) {
		return series, trimmed, spec, nil
	}
	return series, spec.DefaultVersion, spec, nil
}

// resolveMySQLDownloadURL builds the download URL for a MySQL Community Server archive.
// overrideURL may be:
//   - empty: uses customBaseURL (MIDBOX_MYSQL_BASE_URL) or DefaultMySQLBaseURL
//   - a direct archive URL ending in .tar.gz/.tgz/.tar.xz/.txz/.zip/.jar
//     (supports {version}, {major}, {series}, {os}, {arch}, {file})
//   - a mirror base URL prefix (appends /{fileName})
func resolveMySQLDownloadURL(customBaseURL, overrideURL, goos, goarch, requestedVersion string) (series, fullVersion, downloadURL string, err error) {
	series, fullVersion, spec, err := resolveMySQLVersion(requestedVersion, goos, goarch)
	if err != nil {
		// Allow explicit direct archive override even on platforms without a default Oracle artifact
		// (e.g. custom linux/arm64 MySQL 5.7 build via download_url).
		override := strings.TrimSpace(overrideURL)
		if override != "" && isDirectArchiveURL(override) {
			if parsedSeries, sErr := parseMySQLSeries(requestedVersion); sErr == nil {
				ver := strings.TrimPrefix(strings.TrimSpace(requestedVersion), "v")
				if !semverFullRe.MatchString(ver) {
					ver = parsedSeries
				}
				expanded := strings.NewReplacer(
					"{version}", ver,
					"{major}", parsedSeries,
					"{series}", parsedSeries,
					"{os}", goos,
					"{arch}", goarch,
				).Replace(override)
				return parsedSeries, ver, expanded, nil
			}
		}
		return "", "", "", err
	}

	fileName := fmt.Sprintf(spec.FileTemplate, fullVersion)

	override := strings.TrimSpace(overrideURL)
	if override != "" {
		expanded := strings.NewReplacer(
			"{version}", fullVersion,
			"{major}", series,
			"{series}", series,
			"{os}", goos,
			"{arch}", goarch,
			"{file}", fileName,
		).Replace(override)
		if isDirectArchiveURL(expanded) {
			return series, fullVersion, expanded, nil
		}
		base := strings.TrimRight(expanded, "/")
		return series, fullVersion, fmt.Sprintf("%s/%s", base, fileName), nil
	}

	base := strings.TrimRight(strings.TrimSpace(customBaseURL), "/")
	if base == "" {
		base = DefaultMySQLBaseURL
	}
	return series, fullVersion, fmt.Sprintf("%s/mysql-%s/%s", base, series, fileName), nil
}

// parseMySQLVersionOutput parses output from `mysqld --version`, e.g.:
//
//	"mysqld  Ver 8.4.8 for macos15 on arm64 (MySQL Community Server - GPL)"
//	"mysqld  Ver 5.7.44 for Linux on x86_64 (MySQL Community Server (GPL))"
//
// MariaDB binaries are explicitly rejected so they do not masquerade as MySQL.
func parseMySQLVersionOutput(output string) (full string, series string, ok bool) {
	text := strings.TrimSpace(output)
	if text == "" {
		return "", "", false
	}
	if idx := strings.IndexByte(text, '\n'); idx >= 0 {
		text = strings.TrimSpace(text[:idx])
	}
	if strings.Contains(strings.ToLower(text), "mariadb") {
		return "", "", false
	}

	match := mysqlVersionLineRe.FindStringSubmatch(text)
	if len(match) < 2 {
		match = mysqlFallbackVerRe.FindStringSubmatch(text)
	}
	if len(match) < 2 {
		return "", "", false
	}

	full = match[1]
	// Strip build tag suffixes like "-log" for series matching.
	cleanFull := full
	if idx := strings.IndexAny(cleanFull, "-+"); idx > 0 {
		cleanFull = cleanFull[:idx]
	}
	series, err := parseMySQLSeries(cleanFull)
	if err != nil || series == "" {
		return "", "", false
	}
	return cleanFull, series, true
}

func wellKnownMySQLBinDirs(series, goos string) []string {
	switch goos {
	case "darwin":
		dirs := make([]string, 0, 5)
		if series != "" {
			dirs = append(dirs,
				"/opt/homebrew/opt/mysql@"+series+"/bin",
				"/usr/local/opt/mysql@"+series+"/bin",
			)
		}
		dirs = append(dirs,
			"/opt/homebrew/opt/mysql/bin",
			"/usr/local/opt/mysql/bin",
			"/usr/local/mysql/bin",
		)
		return dirs
	case "linux":
		return []string{
			"/usr/local/mysql/bin",
			"/usr/sbin",
			"/usr/bin",
		}
	default:
		return nil
	}
}
