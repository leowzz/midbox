package postgres

import (
	"context"
	"os"
	"path/filepath"

	"github.com/leo/midbox/internal/snapshot"
)

func (s *Service) beginQuiesce() {
	s.mu.Lock()
	if !s.quiesced {
		s.quiesced = true
		s.quiesceDone = make(chan struct{})
	}
	s.mu.Unlock()
	s.closeTelemetryClient()
}

func (s *Service) endQuiesce() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.quiesced {
		s.quiesced = false
		if s.quiesceDone != nil {
			close(s.quiesceDone)
			s.quiesceDone = nil
		}
	}
}

func (s *Service) waitForUnquiesced(ctx context.Context) error {
	for {
		s.mu.RLock()
		quiesced := s.quiesced
		doneCh := s.quiesceDone
		s.mu.RUnlock()
		if !quiesced || doneCh == nil {
			return nil
		}
		select {
		case <-doneCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// recoverProcessAfterSnapshotErrLocked restarts PostgreSQL if a snapshot operation failed
// after Hooks.Before stopped the process (e.g., after snapshot.Manager restored activeDir).
func (s *Service) recoverProcessAfterSnapshotErrLocked(ctx context.Context) error {
	s.mu.RLock()
	procRunning := s.proc != nil
	logger := s.logger
	s.mu.RUnlock()
	if procRunning {
		return nil
	}
	recoverCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), pgStartReadyTimeout)
	defer cancel()
	err := s.bootProcessLocked(recoverCtx)
	if err != nil && logger != nil {
		logger.Error("postgres.snapshot_recover", "failed to restart PostgreSQL after snapshot error", map[string]any{
			"error": err.Error(),
		})
	}
	return err
}

// quiesceHooksLocked returns QuiesceHooks for callers ALREADY holding s.lifecycleMu.
func (s *Service) quiesceHooksLocked() snapshot.QuiesceHooks {
	return snapshot.QuiesceHooks{
		Before: func(ctx context.Context) error {
			s.beginQuiesce()
			err := s.shutdownProcessLocked(ctx)
			// Remove any leftover postmaster.pid (e.g. after SIGKILL or Windows kill)
			// so snapshots never capture a stale PID file.
			s.mu.RLock()
			snapMgr := s.snapMgr
			s.mu.RUnlock()
			if snapMgr != nil {
				_ = os.Remove(filepath.Join(snapMgr.ActiveDir(), "postmaster.pid"))
			}
			return err
		},
		After: func(ctx context.Context) error {
			afterCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), pgStartReadyTimeout)
			defer cancel()
			err := s.bootProcessLocked(afterCtx)
			if err == nil {
				s.endQuiesce()
				s.mu.RLock()
				snapMgr := s.snapMgr
				s.mu.RUnlock()
				if snapMgr != nil {
					s.storageBytes.Store(dirSizeBytes(snapMgr.ActiveDir()))
				}
			}
			return err
		},
	}
}
