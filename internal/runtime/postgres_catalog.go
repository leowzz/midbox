package runtime

import (
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

// Verified GitHub Releases versions for theseus-rs/postgresql-binaries across
// darwin-arm64, darwin-amd64, linux-amd64, linux-arm64, windows-amd64, and windows-arm64.
var postgresLatestByMajor = map[string]string{
	"18": "18.7.0",
	"17": "17.12.0",
	"16": "16.16.0",
}

var postgresPlatformArtifacts = map[string]string{
	"darwin/arm64":  "aarch64-apple-darwin",
	"darwin/amd64":  "x86_64-apple-darwin",
	"linux/amd64":   "x86_64-unknown-linux-gnu",
	"linux/arm64":   "aarch64-unknown-linux-gnu",
	"windows/amd64": "x86_64-pc-windows-msvc",
	"windows/arm64": "aarch64-pc-windows-msvc",
}

var (
	pgVersionLineRe = regexp.MustCompile(`(\d+(?:\.\d+){0,2}(?:(?:alpha|beta|rc)\d+)?)`)
	semverFullRe    = regexp.MustCompile(`^\d+\.\d+\.\d+$`)
)

func postgresDefaultMajor() string {
	return "18"
}

func postgresRequiredBinaries(goos string) []string {
	return []string{
		binaryName("postgres", goos),
		binaryName("initdb", goos),
	}
}

func resolvePostgresVersion(requested string) (major string, full string, err error) {
	trimmed := strings.TrimSpace(requested)
	if trimmed == "" {
		major = postgresDefaultMajor()
		return major, postgresLatestByMajor[major], nil
	}

	major, err = parseMajorVersion(trimmed)
	if err != nil {
		return "", "", err
	}

	latest, ok := postgresLatestByMajor[major]
	if !ok {
		return "", "", fmt.Errorf("%w: postgres %q (supported: %s)",
			ErrUnsupportedVersion, requested, strings.Join(SupportedVersions(EnginePostgres), ", "))
	}

	if semverFullRe.MatchString(trimmed) {
		return major, trimmed, nil
	}
	return major, latest, nil
}

func postgresArtifactURL(baseURL, goos, goarch, requestedVersion string) (major, fullVersion, downloadURL string, err error) {
	return resolvePostgresDownloadURL(baseURL, "", goos, goarch, requestedVersion)
}

// resolvePostgresDownloadURL builds the download URL for a PostgreSQL runtime archive.
// overrideURL may be:
//   - empty: uses defaultBaseURL (GitHub Releases theseus-rs/postgresql-binaries by default)
//   - a direct archive URL ending in .tar.gz/.tgz/.tar.xz/.txz/.zip/.jar (supports {version}/{major}/{target}/{os}/{arch})
//   - a mirror base URL prefix (appends /{fullVersion}/postgresql-{fullVersion}-{target}.tar.gz)
func resolvePostgresDownloadURL(defaultBaseURL, overrideURL, goos, goarch, requestedVersion string) (major, fullVersion, downloadURL string, err error) {
	major, fullVersion, err = resolvePostgresVersion(requestedVersion)
	if err != nil {
		return "", "", "", err
	}

	platformKey := goos + "/" + goarch
	target, ok := postgresPlatformArtifacts[platformKey]
	if !ok {
		return "", "", "", fmt.Errorf("%w: %s", ErrUnsupportedPlatform, platformKey)
	}

	override := strings.TrimSpace(overrideURL)
	if override != "" {
		expanded := strings.NewReplacer(
			"{version}", fullVersion,
			"{major}", major,
			"{target}", target,
			"{os}", goos,
			"{arch}", goarch,
		).Replace(override)
		if isDirectArchiveURL(expanded) {
			return major, fullVersion, expanded, nil
		}
		base := strings.TrimRight(expanded, "/")
		downloadURL = fmt.Sprintf("%s/%s/postgresql-%s-%s.tar.gz", base, fullVersion, fullVersion, target)
		return major, fullVersion, downloadURL, nil
	}

	base := strings.TrimRight(strings.TrimSpace(defaultBaseURL), "/")
	if base == "" {
		base = DefaultRuntimeBaseURL
	}
	downloadURL = fmt.Sprintf("%s/%s/postgresql-%s-%s.tar.gz", base, fullVersion, fullVersion, target)
	return major, fullVersion, downloadURL, nil
}

func isDirectArchiveURL(rawURL string) bool {
	return detectArchiveExtFromURL(rawURL) != ""
}

func detectArchiveExtFromURL(rawURL string) string {
	pathPart := rawURL
	if parsed, err := url.Parse(rawURL); err == nil && parsed.Path != "" {
		pathPart = parsed.Path
	} else {
		if idx := strings.IndexAny(pathPart, "?#"); idx >= 0 {
			pathPart = pathPart[:idx]
		}
	}
	lower := strings.ToLower(pathPart)
	for _, ext := range []string{".tar.gz", ".tgz", ".tar.xz", ".txz", ".zip", ".jar"} {
		if strings.HasSuffix(lower, ext) {
			return ext
		}
	}
	return ""
}

func archiveExtOrDefault(rawURL string) string {
	if ext := detectArchiveExtFromURL(rawURL); ext != "" {
		return ext
	}
	return ".tar.gz"
}

// parsePostgresVersionOutput parses output from `postgres --version`, e.g.
// "postgres (PostgreSQL) 18.7" or "postgres (PostgreSQL) 17.4 (Homebrew)".
func parsePostgresVersionOutput(output string) (full string, major string, ok bool) {
	text := strings.TrimSpace(output)
	if text == "" {
		return "", "", false
	}
	// Focus on the first line in case warnings follow.
	if idx := strings.IndexByte(text, '\n'); idx >= 0 {
		text = strings.TrimSpace(text[:idx])
	}
	match := pgVersionLineRe.FindStringSubmatch(text)
	if len(match) < 2 {
		return "", "", false
	}
	full = match[1]
	major, err := parseMajorVersion(full)
	if err != nil || major == "" {
		return "", "", false
	}
	return full, major, true
}
