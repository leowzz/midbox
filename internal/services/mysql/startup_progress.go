package mysql

import (
	"fmt"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
	rt "github.com/leo/midbox/internal/runtime"
)

var (
	_ core.StartupProgressProvider = (*Service)(nil)
	_ core.StartupCacheDiscarder   = (*Service)(nil)
)

func (s *Service) beginStartupPhase(phase, version string, percent float64, canPause bool) {
	s.setStartupProgress(&core.StartupProgress{
		Phase:     phase,
		Version:   version,
		Percent:   percent,
		CanPause:  canPause,
		CanCancel: true,
		UpdatedAt: time.Now().UTC(),
	})
}

func (s *Service) setStartupProgress(p *core.StartupProgress) {
	s.startupMu.Lock()
	defer s.startupMu.Unlock()
	if p == nil {
		s.startupProg = nil
		return
	}
	cp := *p
	s.startupProg = &cp
}

func (s *Service) onRuntimeProgress(ev rt.ProgressEvent) {
	phase := string(ev.Phase)
	canPause := ev.Phase == rt.PhaseConnecting || ev.Phase == rt.PhaseDownloading
	canCancel := ev.Phase == rt.PhaseConnecting || ev.Phase == rt.PhaseDownloading || ev.Phase == rt.PhaseExtracting
	ver := ev.FullVersion
	if ver == "" {
		ver = ev.Version
	}
	s.setStartupProgress(&core.StartupProgress{
		Phase:            phase,
		URL:              ev.URL,
		Version:          ver,
		DownloadedBytes:  ev.DownloadedBytes,
		TotalBytes:       ev.TotalBytes,
		Percent:          ev.Percent,
		SpeedBytesPerSec: ev.SpeedBytesPerSec,
		ETASeconds:       ev.ETASeconds,
		Resumed:          ev.Resumed,
		CanPause:         canPause,
		CanCancel:        canCancel,
		UpdatedAt:        ev.UpdatedAt,
	})
}

func (s *Service) markStartupFailed(_ string, err error) {
	s.startupMu.Lock()
	prev := s.startupProg
	s.startupMu.Unlock()

	if err == nil {
		s.setStartupProgress(nil)
		return
	}
	if prev != nil && prev.URL != "" {
		cp := *prev
		cp.Phase = "error"
		cp.SpeedBytesPerSec = 0
		cp.ETASeconds = 0
		cp.CanPause = false
		cp.CanRetry = true
		cp.CanResume = cp.DownloadedBytes > 0
		cp.CanCancel = true
		cp.Error = err.Error()
		cp.UpdatedAt = time.Now().UTC()
		s.setStartupProgress(&cp)
		return
	}
	s.setStartupProgress(nil)
}

func archiveFilenameFromURL(rawURL, series string) string {
	if parsed, err := url.Parse(strings.TrimSpace(rawURL)); err == nil && parsed.Path != "" {
		if base := path.Base(parsed.Path); base != "" && base != "/" && base != "." {
			return base
		}
	}
	return fmt.Sprintf("mysql-%s.tar.gz", series)
}

func enrichStartupGuidance(prog *core.StartupProgress, rtMgr *rt.Manager, version, customURL string) {
	if prog == nil || rtMgr == nil {
		return
	}
	series, _, resolvedURL, targetDir, err := rtMgr.ResolveDownloadInfo(rt.EngineMySQL, version, customURL)
	if err != nil {
		return
	}
	if prog.URL == "" {
		prog.URL = resolvedURL
	}
	if prog.CacheDir == "" {
		prog.CacheDir = targetDir
	}
	if prog.ImportCommand == "" {
		fileName := archiveFilenameFromURL(prog.URL, series)
		prog.ImportCommand = fmt.Sprintf("midbox runtime import mysql --version %s --from ~/Downloads/%s", series, fileName)
	}
}

// StartupProgress implements core.StartupProgressProvider.
func (s *Service) StartupProgress(_ string, opts map[string]any) *core.StartupProgress {
	if s.running.Load() {
		return nil
	}
	targetVersion := optString(opts, "version", defaultMySQLVersion)
	customURL := strings.TrimSpace(optString(opts, "download_url", ""))
	targetSeries := seriesToken(targetVersion)

	s.mu.RLock()
	rtMgr := s.runtimeMgr
	s.mu.RUnlock()
	if rtMgr == nil {
		rtMgr = rt.NewManager(rt.DefaultCacheDir())
	}

	s.startupMu.RLock()
	live := s.startupProg
	var liveCopy *core.StartupProgress
	if live != nil {
		cp := *live
		liveCopy = &cp
	}
	s.startupMu.RUnlock()

	if liveCopy != nil && (targetSeries == "" || seriesToken(liveCopy.Version) == "" || seriesToken(liveCopy.Version) == targetSeries) {
		enrichStartupGuidance(liveCopy, rtMgr, targetVersion, customURL)
		return liveCopy
	}

	partial, err := rtMgr.InspectPartialWithURL(rt.EngineMySQL, targetVersion, customURL)
	if err != nil || partial == nil || partial.DownloadedBytes <= 0 {
		return nil
	}
	ver := partial.FullVersion
	if ver == "" {
		ver = partial.MajorVersion
	}
	prog := &core.StartupProgress{
		Phase:           "paused",
		URL:             partial.URL,
		Version:         ver,
		DownloadedBytes: partial.DownloadedBytes,
		TotalBytes:      partial.TotalBytes,
		Percent:         partial.Percent,
		CanPause:        false,
		CanResume:       true,
		CanCancel:       true,
		UpdatedAt:       partial.UpdatedAt,
	}
	enrichStartupGuidance(prog, rtMgr, targetVersion, customURL)
	return prog
}

// DiscardStartupCache implements core.StartupCacheDiscarder.
func (s *Service) DiscardStartupCache(_ string, opts map[string]any) error {
	s.setStartupProgress(nil)

	targetVersion := optString(opts, "version", defaultMySQLVersion)
	s.mu.RLock()
	rtMgr := s.runtimeMgr
	s.mu.RUnlock()
	if rtMgr == nil {
		rtMgr = rt.NewManager(rt.DefaultCacheDir())
	}
	return rtMgr.DiscardPartial(rt.EngineMySQL, targetVersion)
}
