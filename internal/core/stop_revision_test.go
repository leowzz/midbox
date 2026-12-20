package core

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/leo/midbox/internal/config"
)

func TestStopConfirmationScope(t *testing.T) {
	cfg, err := config.Load(filepath.Join(t.TempDir(), "midbox.json"))
	if err != nil {
		t.Fatal(err)
	}
	const project = "default"
	reg := NewRegistry()
	reg.Register(func() Service { return &mockFastEmbeddedService{svcType: "alpha", port: 16401} })
	reg.Register(func() Service { return &mockFastEmbeddedService{svcType: "beta", port: 16402} })
	sup := NewSupervisor(cfg, reg, nil, "test")
	defer sup.Shutdown(context.Background())
	revision := func() string {
		t.Helper()
		gen, ok := sup.ProjectGeneration(project)
		list, err := sup.ListServices(project)
		if !ok || err != nil {
			t.Fatal(ok, err)
		}
		return StopRevision(project, gen, list)
	}
	for _, name := range []string{"alpha", "beta"} {
		before := revision()
		if err := sup.StartService(t.Context(), project, name); err != nil {
			t.Fatal(err)
		}
		if stopped, _, err := sup.StopAllServicesIfCurrent(t.Context(), project, before); !errors.Is(err, ErrStopScopeChanged) || len(stopped) > 0 {
			t.Fatal(err, stopped)
		}
	}

	current := revision()
	if err := sup.StopService(t.Context(), project, "alpha"); err != nil {
		t.Fatal(err)
	}
	if err := sup.StartService(t.Context(), project, "alpha"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := sup.StopAllServicesIfCurrent(t.Context(), project, current); !errors.Is(err, ErrStopScopeChanged) {
		t.Fatal("accepted a stale instance", err)
	}
	stopped, errs, err := sup.StopAllServicesIfCurrent(t.Context(), project, revision())
	if err != nil || len(errs) > 0 || len(stopped) != 2 {
		t.Fatal(err, errs, stopped)
	}
}

func TestStopConfirmationRejectsReplacedStartup(t *testing.T) {
	cfg, err := config.Load(filepath.Join(t.TempDir(), "midbox.json"))
	if err != nil {
		t.Fatal(err)
	}
	const project, name = "default", "mocknative"
	shared := &mockDownloadState{totalBytes: 10000, inStartCh: make(chan struct{}, 1)}
	reg := NewRegistry()
	reg.Register(func() Service { return &mockManagedService{shared: shared} })
	sup := NewSupervisor(cfg, reg, nil, "test")
	defer sup.Shutdown(context.Background())
	start := func() ServiceSnapshot {
		t.Helper()
		if already, err := sup.StartServiceAsync(project, name); already || err != nil {
			t.Fatal(already, err)
		}
		select {
		case <-shared.inStartCh:
		case <-time.After(3 * time.Second):
			t.Fatal("startup timeout")
		}
		list, err := sup.ListServices(project)
		if err != nil || len(list) != 1 || list[0].State != StateStarting {
			t.Fatal(list, err)
		}
		return list[0]
	}
	gen, _ := sup.ProjectGeneration(project)
	first := start()
	initial := StopRevision(project, gen, []ServiceSnapshot{first})
	if err := sup.StopService(t.Context(), project, name); err != nil {
		t.Fatal(err)
	}
	second := start()
	if err := sup.setEnabled(project, name, true); err != nil {
		t.Fatal(err)
	}
	if _, _, err := sup.StopAllServicesIfCurrent(t.Context(), project, initial); !errors.Is(err, ErrStopScopeChanged) {
		t.Fatal("accepted a replacement startup", err)
	}
	// Reproduce replacement after the set check but before the worker gets the lock.
	if err := sup.stopInstance(t.Context(), project, name, true, &first); !errors.Is(err, ErrStopScopeChanged) {
		t.Fatal("worker accepted a replacement", err)
	}
	if err := sup.setEnabledIfCurrent(project, name, false, &managedInstance{id: first.instanceID}); !errors.Is(err, ErrStopScopeChanged) {
		t.Fatal("late disable accepted", err)
	}
	current, err := sup.ListServices(project)
	if err != nil || len(current) != 1 || current[0].State != StateStarting || !current[0].Enabled || current[0].instanceID != second.instanceID {
		t.Fatal("replacement was cancelled or disabled", current, err)
	}
	if err := sup.StopService(t.Context(), project, name); err != nil {
		t.Fatal(err)
	}
}
