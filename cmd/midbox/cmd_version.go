package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"runtime"
	"runtime/debug"
	"strings"
)

type versionInfo struct {
	Version   string `json:"version"`
	Commit    string `json:"commit"`
	BuildTime string `json:"build_time"`
	GoVersion string `json:"go_version"`
	Platform  string `json:"platform"`
}

func currentVersionInfo() versionInfo {
	bi, _ := debug.ReadBuildInfo()
	return resolveVersionInfo(version, commit, buildTime, bi)
}

func resolveVersionInfo(ver, cmt, built string, bi *debug.BuildInfo) versionInfo {
	v := strings.TrimSpace(ver)
	c := strings.TrimSpace(cmt)
	bt := strings.TrimSpace(built)
	goVer := runtime.Version()

	if bi != nil {
		if bi.GoVersion != "" {
			goVer = bi.GoVersion
		}
		var vcsRev, vcsTime string
		var vcsModified bool
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				vcsRev = strings.TrimSpace(s.Value)
			case "vcs.time":
				vcsTime = strings.TrimSpace(s.Value)
			case "vcs.modified":
				vcsModified = s.Value == "true"
			}
		}
		if c == "" && vcsRev != "" {
			if len(vcsRev) > 7 {
				vcsRev = vcsRev[:7]
			}
			if vcsModified {
				vcsRev += "-dirty"
			}
			c = vcsRev
		}
		if bt == "" && vcsTime != "" {
			bt = vcsTime
		}
	}

	if c == "" {
		c = "unknown"
	}
	if bt == "" {
		bt = "unknown"
	}
	return versionInfo{
		Version:   v,
		Commit:    c,
		BuildTime: bt,
		GoVersion: goVer,
		Platform:  runtime.GOOS + "/" + runtime.GOARCH,
	}
}

func (v versionInfo) String() string {
	return fmt.Sprintf("midbox v%s (commit: %s, built: %s, %s %s)",
		v.Version, v.Commit, v.BuildTime, v.GoVersion, v.Platform)
}

func cmdVersion(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("version", flag.ContinueOnError)
	jsonOut := fs.Bool("json", false, "Emit version and build metadata as JSON")
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printVersionHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	info := currentVersionInfo()
	if *jsonOut {
		return writePrettyJSON(streams.out, info)
	}
	_, _ = fmt.Fprintln(streams.out, info.String())
	return nil
}

func printVersionHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox version [--json]

Print MidBox version and build metadata (commit, build time, Go runtime, platform).

Flags:
  --json  Emit version and build metadata as JSON
`)
}
