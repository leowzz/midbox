package livekit

import (
	"fmt"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
	lkRuntime "github.com/leo/midbox/internal/runtime"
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

func (s *Service) onRuntimeProgress(ev lkRuntime.ProgressEvent) {
	phase := string(ev.Phase)
	canPause := ev.Phase == lkRuntime.PhaseConnecting || ev.Phase == lkRuntime.PhaseDownloading
	canCancel := ev.Phase == lkRuntime.PhaseConnecting || ev.Phase == lkRuntime.PhaseDownloading || ev.Phase == lkRuntime.PhaseExtracting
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

func (s *Service) markStartupFailed(version string, err error) {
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

func archiveFilenameFromURL(rawURL, major string) string {
	if parsed, err := url.Parse(strings.TrimSpace(rawURL)); err == nil && parsed.Path != "" {
		if base := path.Base(parsed.Path); base != "" && base != "/" && base != "." && !strings.HasPrefix(base, "sha256:") {
			return base
		}
	}
	return fmt.Sprintf("livekit-%s.tar.gz", major)
}

func enrichStartupGuidance(prog *core.StartupProgress, rtMgr *lkRuntime.Manager, version, customURL string) {
	if prog == nil || rtMgr == nil {
		return
	}
	major, _, resolvedURL, targetDir, err := rtMgr.ResolveDownloadInfo(lkRuntime.EngineLiveKit, version, customURL)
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
		fileName := archiveFilenameFromURL(prog.URL, major)
		prog.ImportCommand = fmt.Sprintf("midbox runtime import livekit --version %s --from ~/Downloads/%s", major, fileName)
	}
}

// StartupProgress implements core.StartupProgressProvider.
func (s *Service) StartupProgress(_ string, opts map[string]any) *core.StartupProgress {
	if s.running.Load() {
		return nil
	}
	targetVersion := optString(opts, "version", defaultLKVersion)
	customURL := strings.TrimSpace(optString(opts, "download_url", ""))

	s.mu.RLock()
	rtMgr := s.runtimeMgr
	s.mu.RUnlock()
	if rtMgr == nil {
		rtMgr = lkRuntime.NewManager(lkRuntime.DefaultCacheDir())
	}

	s.startupMu.RLock()
	live := s.startupProg
	var liveCopy *core.StartupProgress
	if live != nil {
		cp := *live
		liveCopy = &cp
	}
	s.startupMu.RUnlock()

	if liveCopy != nil {
		enrichStartupGuidance(liveCopy, rtMgr, targetVersion, customURL)
		return liveCopy
	}

	partial, err := rtMgr.InspectPartialWithURL(lkRuntime.EngineLiveKit, targetVersion, customURL)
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
	targetVersion := optString(opts, "version", defaultLKVersion)
	s.mu.RLock()
	rtMgr := s.runtimeMgr
	s.mu.RUnlock()
	if rtMgr == nil {
		rtMgr = lkRuntime.NewManager(lkRuntime.DefaultCacheDir())
	}
	return rtMgr.DiscardPartial(lkRuntime.EngineLiveKit, targetVersion)
}
