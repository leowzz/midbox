package runtime

import (
	"fmt"
	"regexp"
	"strings"
)

// Verified Maven Central versions for io.zonky.test.postgres:embedded-postgres-binaries-*
// across darwin-arm64v8, darwin-amd64, linux-amd64, linux-arm64v8, and windows-amd64.
var postgresLatestByMajor = map[string]string{
	"18": "18.7.0",
	"17": "17.12.0",
	"16": "16.16.0",
}

var postgresPlatformArtifacts = map[string]string{
	"darwin/arm64":  "darwin-arm64v8",
	"darwin/amd64":  "darwin-amd64",
	"linux/amd64":   "linux-amd64",
	"linux/arm64":   "linux-arm64v8",
	"windows/amd64": "windows-amd64",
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
	major, fullVersion, err = resolvePostgresVersion(requestedVersion)
	if err != nil {
		return "", "", "", err
	}

	platformKey := goos + "/" + goarch
	artifactSuffix, ok := postgresPlatformArtifacts[platformKey]
	if !ok {
		return "", "", "", fmt.Errorf("%w: %s", ErrUnsupportedPlatform, platformKey)
	}

	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		base = DefaultMavenBaseURL
	}

	artifactID := "embedded-postgres-binaries-" + artifactSuffix
	downloadURL = fmt.Sprintf("%s/io/zonky/test/postgres/%s/%s/%s-%s.jar",
		base, artifactID, fullVersion, artifactID, fullVersion)
	return major, fullVersion, downloadURL, nil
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
