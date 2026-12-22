package runtime

import (
	"fmt"
	"regexp"
	"strings"
)

const (
	DefaultLiveKitReleaseBaseURL = "https://github.com/livekit/livekit/releases/download"
	DefaultLiveKitBottleBaseURL  = "https://ghcr.io/v2/homebrew/core/livekit/blobs"
)

type livekitBottleSpec struct {
	Version string
	SHA256  string
}

// Verified LiveKit Server releases across linux/windows (GitHub Releases) and
// macOS (official Homebrew Core bottles, cellar :any_skip_relocation, zero runtime deps).
var livekitLatestByMajor = map[string]string{
	"1": "1.14.1",
}

var livekitDarwinBottles = map[string]livekitBottleSpec{
	"darwin/arm64": {
		Version: "1.14.1",
		SHA256:  "52b4edad3b8c1aef3a4b7be343de5e86b91ff6ae57e2d18fd7a7bab852f8fab3",
	},
	"darwin/amd64": {
		Version: "1.12.0",
		SHA256:  "9001d3c4e0cc3c18da992d8f192a2095b509b501edc1722d23e9434cbb1e7ea3",
	},
}

var livekitSupportedPlatforms = map[string]bool{
	"darwin/arm64":  true,
	"darwin/amd64":  true,
	"linux/amd64":   true,
	"linux/arm64":   true,
	"windows/amd64": true,
	"windows/arm64": true,
}

var livekitVersionLineRe = regexp.MustCompile(`v?(\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?)`)

func livekitDefaultMajor() string {
	return "1"
}

func livekitRequiredBinaries(goos string) []string {
	return []string{
		binaryName("livekit-server", goos),
	}
}

func resolveLiveKitVersion(requested string) (major string, full string, explicit bool, err error) {
	trimmed := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(requested), "v"))
	if trimmed == "" {
		major = livekitDefaultMajor()
		return major, livekitLatestByMajor[major], false, nil
	}

	major, err = parseMajorVersion(trimmed)
	if err != nil {
		return "", "", false, err
	}
	latest, ok := livekitLatestByMajor[major]
	if !ok {
		return "", "", false, fmt.Errorf("%w: livekit %q (supported: %s)",
			ErrUnsupportedVersion, requested, strings.Join(SupportedVersions(EngineLiveKit), ", "))
	}
	if semverFullRe.MatchString(trimmed) {
		return major, trimmed, true, nil
	}
	return major, latest, false, nil
}

func livekitArchiveExt(goos string) string {
	if goos == "windows" {
		return ".zip"
	}
	return ".tar.gz"
}

// resolveLiveKitDownloadURL resolves the download URL for livekit-server:
//   - overrideURL: explicit direct archive URL or mirror base prefix (supports {version}/{major}/{os}/{arch}/{ext})
//   - customBaseURL: manager-level override (MIDBOX_LIVEKIT_BASE_URL or SetBaseURL in tests)
//   - default: official GitHub Releases for linux/windows, and official Homebrew Core OCI bottles for macOS
func resolveLiveKitDownloadURL(customBaseURL, overrideURL, goos, goarch, requestedVersion string) (major, fullVersion, downloadURL string, err error) {
	major, fullVersion, explicitVer, err := resolveLiveKitVersion(requestedVersion)
	if err != nil {
		return "", "", "", err
	}

	platformKey := goos + "/" + goarch
	if !livekitSupportedPlatforms[platformKey] {
		return "", "", "", fmt.Errorf("%w: %s", ErrUnsupportedPlatform, platformKey)
	}

	ext := livekitArchiveExt(goos)
	override := strings.TrimSpace(overrideURL)
	if override != "" {
		expanded := strings.NewReplacer(
			"{version}", fullVersion,
			"{major}", major,
			"{os}", goos,
			"{arch}", goarch,
			"{ext}", ext,
		).Replace(override)
		if isDirectArchiveURL(expanded) {
			return major, fullVersion, expanded, nil
		}
		base := strings.TrimRight(expanded, "/")
		downloadURL = fmt.Sprintf("%s/v%s/livekit_%s_%s_%s%s", base, fullVersion, fullVersion, goos, goarch, ext)
		return major, fullVersion, downloadURL, nil
	}

	if base := strings.TrimRight(strings.TrimSpace(customBaseURL), "/"); base != "" {
		downloadURL = fmt.Sprintf("%s/v%s/livekit_%s_%s_%s%s", base, fullVersion, fullVersion, goos, goarch, ext)
		return major, fullVersion, downloadURL, nil
	}

	if goos == "darwin" {
		bottle, ok := livekitDarwinBottles[platformKey]
		if !ok {
			return "", "", "", fmt.Errorf("%w: %s", ErrUnsupportedPlatform, platformKey)
		}
		if explicitVer && fullVersion != bottle.Version {
			return "", "", "", fmt.Errorf("%w: macOS prebuilt LiveKit bottle is pinned to %s (requested %s); pass download_url or install via 'brew install livekit'",
				ErrUnsupportedVersion, bottle.Version, fullVersion)
		}
		downloadURL = fmt.Sprintf("%s/sha256:%s", DefaultLiveKitBottleBaseURL, bottle.SHA256)
		return major, bottle.Version, downloadURL, nil
	}

	downloadURL = fmt.Sprintf("%s/v%s/livekit_%s_%s_%s%s", DefaultLiveKitReleaseBaseURL, fullVersion, fullVersion, goos, goarch, ext)
	return major, fullVersion, downloadURL, nil
}

// parseLiveKitVersionOutput parses output from `livekit-server --version`, e.g.
// "livekit-server version 1.14.1".
func parseLiveKitVersionOutput(output string) (full string, major string, ok bool) {
	text := strings.TrimSpace(output)
	if text == "" {
		return "", "", false
	}
	if idx := strings.IndexByte(text, '\n'); idx >= 0 {
		text = strings.TrimSpace(text[:idx])
	}
	match := livekitVersionLineRe.FindStringSubmatch(text)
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
