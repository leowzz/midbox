package core

import (
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leo/midbox/internal/config"
)

type mockDownloadState struct {
	mu           sync.Mutex
	partialBytes int64
	totalBytes   int64
	discardCalls int
	allowFinish  atomic.Bool
	inStartCh    chan struct{}
}

type mockManagedService struct {
	shared  *mockDownloadState
	mu      sync.RWMutex
	running bool
	prog    *StartupProgress
}

func (m *mockManagedService) Meta() ServiceMeta {
	return ServiceMeta{
		Type:           "mocknative",
		DisplayName:    "Mock Native",
		Category:       "database",
		Engine:         "Managed Mock",
		Protocol:       "Mock Wire",
		DefaultHost:    "127.0.0.1",
		DefaultPort:    15432,
		ManagedRuntime: true,
	}
}

func (m *mockManagedService) Start(ctx context.Context, _ StartOptions) error {
	m.shared.mu.Lock()
	if m.shared.partialBytes == 0 {
		m.shared.partialBytes = 4096
	}
	downloaded := m.shared.partialBytes
	total := m.shared.totalBytes
	m.shared.mu.Unlock()

	m.mu.Lock()
	m.prog = &StartupProgress{
		Phase:            "downloading",
		URL:              "https://example.invalid/runtime.jar",
		Version:          "17.12.0",
		DownloadedBytes:  downloaded,
		TotalBytes:       total,
		Percent:          float64(downloaded) * 100 / float64(total),
		SpeedBytesPerSec: 1024 * 1024,
		CanPause:         true,
		CanCancel:        true,
	}
	m.mu.Unlock()

	select {
	case m.shared.inStartCh <- struct{}{}:
	default:
	}

	if m.shared.allowFinish.Load() {
		m.shared.mu.Lock()
		m.shared.partialBytes = 0
		m.shared.mu.Unlock()
		m.mu.Lock()
		m.prog = nil
		m.running = true
		m.mu.Unlock()
		return nil
	}

	<-ctx.Done()
	m.mu.Lock()
	m.prog = nil
	m.mu.Unlock()
	return ctx.Err()
}

func (m *mockManagedService) Stop(_ context.Context) error {
	m.mu.Lock()
	m.running = false
	m.mu.Unlock()
	return nil
}

func (m *mockManagedService) Metrics() ServiceMetrics {
	return ServiceMetrics{}
}

func (m *mockManagedService) StartupProgress(_ string, _ map[string]any) *StartupProgress {
	m.mu.RLock()
	running := m.running
	prog := m.prog
	m.mu.RUnlock()
	if running {
		return nil
	}
	if prog != nil {
		cp := *prog
		return &cp
	}
	m.shared.mu.Lock()
	partial := m.shared.partialBytes
	total := m.shared.totalBytes
	m.shared.mu.Unlock()
	if partial > 0 {
		return &StartupProgress{
			Phase:           "paused",
			URL:             "https://example.invalid/runtime.jar",
			Version:         "17.12.0",
			DownloadedBytes: partial,
			TotalBytes:      total,
			Percent:         float64(partial) * 100 / float64(total),
			CanResume:       true,
			CanCancel:       true,
		}
	}
	return nil
}

func (m *mockManagedService) DiscardStartupCache(_ string, _ map[string]any) error {
	m.shared.mu.Lock()
	m.shared.partialBytes = 0
	m.shared.discardCalls++
	m.shared.mu.Unlock()
	m.mu.Lock()
	m.prog = nil
	m.mu.Unlock()
	return nil
}

func TestSupervisorAsyncStartPauseCancelAndResume(t *testing.T) {
	tmp := t.TempDir()
	cfgMgr, err := config.Load(filepath.Join(tmp, "midbox.json"))
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	shared := &mockDownloadState{
		totalBytes: 10000,
		inStartCh:  make(chan struct{}, 4),
	}
	reg := NewRegistry()
	reg.Register(func() Service { return &mockManagedService{shared: shared} })

	sup := NewSupervisor(cfgMgr, reg, nil, "test")
	defer sup.Shutdown(context.Background())

	findSnap := func() ServiceSnapshot {
		t.Helper()
		list, err := sup.ListServices("default")
		if err != nil {
			t.Fatalf("ListServices: %v", err)
		}
		for _, s := range list {
			if s.Meta.Type == "mocknative" {
				return s
			}
		}
		t.Fatal("mocknative not found")
		return ServiceSnapshot{}
	}

	// 1. Start async -> immediately transitions to starting and reports live progress.
	already, err := sup.StartServiceAsync("default", "mocknative")
	if err != nil || already {
		t.Fatalf("StartServiceAsync = (%v, %v), want (false, nil)", already, err)
	}
	select {
	case <-shared.inStartCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Start to begin")
	}

	snap := findSnap()
	if snap.State != StateStarting || snap.StartupProgress == nil || snap.StartupProgress.Phase != "downloading" {
		t.Fatalf("expected starting downloading snapshot, got state=%s prog=%+v", snap.State, snap.StartupProgress)
	}
	if snap.StartupProgress.URL == "" || snap.StartupProgress.SpeedBytesPerSec <= 0 {
		t.Fatalf("expected URL and speed in startup progress, got %+v", snap.StartupProgress)
	}

	// 2. Pause -> cleanly stopped (not error) with paused StartupProgress preserved.
	if err := sup.PauseServiceStart("default", "mocknative"); err != nil {
		t.Fatalf("PauseServiceStart: %v", err)
	}
	snap = findSnap()
	if snap.State != StateStopped || snap.LastError != "" {
		t.Fatalf("expected stopped without error after pause, got state=%s err=%q", snap.State, snap.LastError)
	}
	if snap.StartupProgress == nil || snap.StartupProgress.Phase != "paused" || !snap.StartupProgress.CanResume {
		t.Fatalf("expected paused resumable progress, got %+v", snap.StartupProgress)
	}

	// 3. Cancel while paused -> discards partial cache and clears StartupProgress.
	if err := sup.CancelServiceStart("default", "mocknative"); err != nil {
		t.Fatalf("CancelServiceStart: %v", err)
	}
	snap = findSnap()
	if snap.State != StateStopped || snap.StartupProgress != nil {
		t.Fatalf("expected clean stopped state after cancel, got state=%s prog=%+v", snap.State, snap.StartupProgress)
	}
	shared.mu.Lock()
	discards := shared.discardCalls
	shared.mu.Unlock()
	if discards == 0 {
		t.Fatal("expected DiscardStartupCache to be invoked on cancel")
	}

	// 4. Resume / Start to completion -> running with StartupProgress cleared.
	shared.allowFinish.Store(true)
	if _, err := sup.StartServiceAsync("default", "mocknative"); err != nil {
		t.Fatalf("StartServiceAsync (resume): %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		snap = findSnap()
		if snap.State == StateRunning {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if snap.State != StateRunning || snap.StartupProgress != nil {
		t.Fatalf("expected running without startup progress, got state=%s prog=%+v", snap.State, snap.StartupProgress)
	}
}

type mockFastEmbeddedService struct {
	svcType string
	port    int
	running atomic.Bool
}

func (m *mockFastEmbeddedService) Meta() ServiceMeta {
	return ServiceMeta{
		Type:        m.svcType,
		DisplayName: m.svcType,
		Category:    "cache",
		Engine:      "Embedded",
		Protocol:    "Fast",
		DefaultHost: "127.0.0.1",
		DefaultPort: m.port,
	}
}

func (m *mockFastEmbeddedService) Start(_ context.Context, _ StartOptions) error {
	m.running.Store(true)
	return nil
}

func (m *mockFastEmbeddedService) Stop(_ context.Context) error {
	m.running.Store(false)
	return nil
}

func (m *mockFastEmbeddedService) Metrics() ServiceMetrics {
	return ServiceMetrics{}
}

func TestStartAllServicesAsyncDoesNotBlockFastServicesAndAllowsStopAll(t *testing.T) {
	tmp := t.TempDir()
	cfgMgr, err := config.Load(filepath.Join(tmp, "midbox.json"))
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	shared := &mockDownloadState{
		totalBytes: 10000,
		inStartCh:  make(chan struct{}, 2),
	}
	reg := NewRegistry()
	// "mocknative" sorts before "zfast" — ensures slow managed service cannot block later services.
	reg.Register(func() Service { return &mockManagedService{shared: shared} })
	reg.Register(func() Service { return &mockFastEmbeddedService{svcType: "zfast", port: 16379} })

	sup := NewSupervisor(cfgMgr, reg, nil, "test")
	defer sup.Shutdown(context.Background())

	startAt := time.Now()
	started, starting, errs, err := sup.StartAllServicesAsync(context.Background(), "default")
	if err != nil {
		t.Fatalf("StartAllServicesAsync: %v", err)
	}
	if time.Since(startAt) > time.Second {
		t.Fatalf("StartAllServicesAsync blocked for %v; expected immediate return", time.Since(startAt))
	}
	if len(errs) != 0 {
		t.Fatalf("unexpected start-all errors: %v", errs)
	}
	if len(started) != 1 || started[0] != "zfast" {
		t.Fatalf("started = %v, want [zfast]", started)
	}
	if len(starting) != 1 || starting[0] != "mocknative" {
		t.Fatalf("starting = %v, want [mocknative]", starting)
	}

	select {
	case <-shared.inStartCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for mocknative async start")
	}

	// StopAllServices must stop both the running fast service and the downloading managed service immediately.
	stopped, stopErrs, err := sup.StopAllServices(context.Background(), "default")
	if err != nil || len(stopErrs) != 0 {
		t.Fatalf("StopAllServices = (%v, %v, %v)", stopped, stopErrs, err)
	}
	if len(stopped) != 2 {
		t.Fatalf("expected 2 stopped services, got %v", stopped)
	}

	list, err := sup.ListServices("default")
	if err != nil {
		t.Fatalf("ListServices: %v", err)
	}
	for _, s := range list {
		if s.State != StateStopped {
			t.Fatalf("expected %s stopped after StopAll, got %s", s.Meta.Type, s.State)
		}
	}
}
