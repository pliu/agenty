package controller

import (
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

type action uint8

const (
	noChange action = iota
	recordWorker
	waitForReady
	retireWorker
	recoverWorker
	sendPrompt
)

type decision struct {
	action  action
	outcome session.RunStatus
	reason  string
}

func startupRemaining(s session.Session, now time.Time, timeout time.Duration) time.Duration {
	if timeout <= 0 {
		timeout = DefaultStartupTimeout
	}
	started, err := time.Parse(time.RFC3339Nano, s.Run.StartedAt)
	if err != nil {
		return timeout
	}
	return started.Add(timeout).Sub(now)
}

func startupExpired(s session.Session, now time.Time, timeout time.Duration) bool {
	return startupRemaining(s, now, timeout) <= 0
}

func (d decision) needsLive(s session.Session, w runtime.Worker) bool {
	return d.action == retireWorker || d.action == recoverWorker || d.action == recordWorker ||
		d.action == waitForReady && s.Run.Address != "" || w.ID != s.Run.WorkerID
}

func (d decision) nextCheck(s session.Session, w runtime.Worker, now time.Time, timeout time.Duration) time.Duration {
	if d.action == waitForReady {
		return w.UnreadySince.Add(30 * time.Second).Sub(now)
	}
	if w.State == runtime.Starting && d.action == noChange {
		return startupRemaining(s, now, timeout)
	}
	return 0
}

// decide is pure. Reconciliation verifies destructive decisions against the
// live worker and applies the resulting transition with a revision check.
func decide(s session.Session, w runtime.Worker, now time.Time, timeout time.Duration) decision {
	if w.Outcome == session.RunStartupFailed {
		return decision{retireWorker, w.Outcome, "Worker provider failed to initialize"}
	}
	if s.WantsRecovery() && (w.Deleting || w.Outcome != "" || w.Exited) {
		return decision{action: recoverWorker}
	}
	if s.Mode == session.ModeOneShot && w.Outcome != "" {
		return decision{retireWorker, w.Outcome, ""}
	}
	if s.Mode == session.ModeOneShot && (w.Exited || w.Deleting) {
		return decision{retireWorker, session.RunInterrupted, "Worker lost before reporting an outcome"}
	}
	switch w.State {
	case runtime.Starting:
		if s.State == session.StateReady {
			if !w.UnreadySince.IsZero() && now.Sub(w.UnreadySince) < 30*time.Second {
				return decision{action: waitForReady}
			}
			if s.WantsRecovery() {
				return decision{action: recoverWorker}
			}
			return decision{retireWorker, session.RunFailed, "Worker lost readiness"}
		}
		if startupExpired(s, now, timeout) {
			return decision{retireWorker, session.RunFailed, "Worker startup timed out"}
		}
	case runtime.Failed:
		return decision{retireWorker, session.RunFailed, w.Reason}
	}
	if s.State != string(w.State) || s.Reason != w.Reason || s.Run.WorkerID != w.ID || s.Run.Address != w.Address {
		return decision{action: recordWorker}
	}
	if w.State == runtime.Ready && s.Run.Pending != "" {
		return decision{action: sendPrompt}
	}
	return decision{action: noChange}
}
