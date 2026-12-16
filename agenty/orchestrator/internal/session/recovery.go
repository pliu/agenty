package session

import (
	"context"
	"time"
)

const maxStartupFailures = 5

// LostReadiness ends a continuous healthy interval. The grace period
// suspends routing and cannot count towards resetting the crash backoff.
func (s *ReconcileState) LostReadiness(at time.Time) {
	if ready, err := time.Parse(time.RFC3339Nano, s.Run.ReadyAt); err == nil && at.Sub(ready) >= time.Minute {
		s.RestartCount = 0
	}
	s.Run.ReadyAt = ""
}

// interrupted computes the complete transition at the observation time.
// Permanent setup failures go directly to Retire, outside the crash budget.
func (s ReconcileState) interrupted(at time.Time) ReconcileState {
	stamp := at.UTC().Format(time.RFC3339Nano)
	if s.Run.ReadyAt == "" && s.State != StateReady {
		s.StartupFailures++
	} else {
		s.LostReadiness(at)
	}
	if s.StartupFailures >= maxStartupFailures {
		s.State, s.DesiredState = StateStopping, DesiredStopped
		s.Reason = "Worker exited repeatedly before becoming ready. Check worker logs and credentials, then start again."
		s.RestartCount, s.RecoveryStarted = 0, ""
		s.Run.finishAt(RunStartupFailed, stamp)
		return s
	}
	s.State, s.Reason = StateRecovering, "Worker interrupted"
	s.Run.finishAt(RunInterrupted, stamp)
	if s.RecoveryStarted == "" {
		s.RecoveryStarted = s.Run.FinishedAt
	}
	s.RestartCount++
	return s
}

func (svc *Lifecycle) Interrupt(ctx context.Context, s ReconcileState, uid string, at time.Time) error {
	if !s.WantsRecovery() {
		return nil
	}
	next := s.interrupted(at)
	if uid != "" {
		next.Run.WorkerID = uid
	}
	_, err := svc.transition(ctx, s, next, Interrupted)
	return err
}

// The first replacement is immediate. Bound the rate of repeated crashes,
// including across coordinator restarts, using the saved interruption time.
func (s ReconcileState) RestartDelay(now time.Time) time.Duration {
	if s.RestartCount < 2 {
		return 0
	}
	finished, err := time.Parse(time.RFC3339Nano, s.Run.FinishedAt)
	if err != nil {
		return 0
	}
	delay := min(time.Minute, time.Second<<min(6, s.RestartCount-1))
	return finished.Add(delay).Sub(now)
}

// Restart begins a distinct worker lifetime only after the interrupted run has
// been committed and its worker has disappeared. A racing Stop or Delete wins.
func (s *Lifecycle) Restart(ctx context.Context, current ReconcileState) error {
	if current.State != StateRecovering || !current.WantsRecovery() {
		return nil
	}
	before := current
	current.start()
	_, err := s.transition(ctx, before, current, "")
	return err
}

func (s ReconcileState) WantsRecovery() bool {
	return s.Mode == ModeInteractive && s.DesiredState == DesiredRunning
}
