package controller

import (
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

const readinessGrace = 30 * time.Second

type action uint8

const (
	noChange action = iota
	recordWorker
	waitForReady
	retireWorker
	recoverWorker
	sendPrompt
	provision
	stopPod
	deleteVolume
	restart
	saveExit
	transition
	publishReader
	blockedReader
)

type decision struct {
	action   action
	outcome  session.RunStatus
	reason   string
	state    string
	uid      string
	reader   session.Reader
	evidence session.Observation
	recheck  time.Duration
}

func startupRemaining(s session.ReconcileState, now time.Time, timeout time.Duration) time.Duration {
	if timeout <= 0 {
		timeout = DefaultStartupTimeout
	}
	started, err := time.Parse(time.RFC3339Nano, s.Run.StartedAt)
	if err != nil {
		return timeout
	}
	return started.Add(timeout).Sub(now)
}

func startupExpired(s session.ReconcileState, now time.Time, timeout time.Duration) bool {
	return startupRemaining(s, now, timeout) <= 0
}

func decideActive(s session.ReconcileState, w runtime.Worker, now time.Time, timeout time.Duration) decision {
	if w.Outcome == session.RunStartupFailed {
		return decision{action: retireWorker, outcome: w.Outcome, reason: "Worker provider failed to initialize"}
	}
	if s.WantsRecovery() && (w.Deleting || w.Outcome != "" || w.Exited) {
		return decision{action: recoverWorker}
	}
	if s.Mode == session.ModeOneShot && w.Outcome != "" {
		return decision{action: retireWorker, outcome: w.Outcome}
	}
	if s.Mode == session.ModeOneShot && (w.Exited || w.Deleting) {
		return decision{action: retireWorker, outcome: session.RunInterrupted, reason: "Worker lost before reporting an outcome"}
	}
	switch w.State {
	case runtime.Starting:
		if s.State == session.StateReady {
			if !w.UnreadySince.IsZero() && now.Sub(w.UnreadySince) < readinessGrace {
				return decision{action: waitForReady}
			}
			if s.WantsRecovery() {
				return decision{action: recoverWorker}
			}
			return decision{action: retireWorker, outcome: session.RunFailed, reason: "Worker lost readiness"}
		}
		if startupExpired(s, now, timeout) {
			return decision{action: retireWorker, outcome: session.RunFailed, reason: "Worker startup timed out"}
		}
	case runtime.Failed:
		return decision{action: retireWorker, outcome: session.RunFailed, reason: w.Reason}
	}
	if s.State != string(w.State) || s.Reason != w.Reason || s.Run.WorkerID != w.ID || s.Run.Address != w.Address {
		return decision{action: recordWorker}
	}
	if w.State == runtime.Ready && s.Run.Pending != "" {
		return decision{action: sendPrompt}
	}
	return decision{action: noChange}
}

// The first replacement is immediate. Bound the rate of repeated crashes,
// including across coordinator restarts, using the saved interruption time.
func restartDelay(s session.ReconcileState, now time.Time) time.Duration {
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

// decide has no clock, database or Kubernetes dependencies. All deadlines
// are relative to the observation time supplied by the caller.
func decide(s session.ReconcileState, obs observation, now time.Time, timeout time.Duration) decision {
	if s.Reader.ID != "" {
		return decideReader(s, obs, now)
	}
	if obs.identity == obsolete {
		return decision{action: stopPod, uid: obs.other.UID}
	}
	w := obs.worker
	switch s.State {
	case session.StateStopped, session.StateFailed, session.StateCleanup:
		if s.ResourceKey == "" {
			return decision{}
		}
		if obs.identity == current {
			return stop(w)
		}
		if s.State == session.StateCleanup && (obs.identity == absent || obs.identity == foreign) {
			return decision{action: deleteVolume}
		}
		return decision{}
	}
	if obs.identity != current && obs.identity != absent {
		return conflict(s, obs.identity)
	}
	switch s.State {
	case session.StateRecovering, session.StateStopping, session.StateDeleting:
		if obs.identity == current {
			if w.ExitRecorded && !s.Run.ExitRecorded {
				return decision{action: saveExit, evidence: session.Observation{FinalTurnID: w.FinalTurnID}}
			}
			return stop(w)
		}
		if s.State == session.StateDeleting {
			return decision{action: deleteVolume}
		}
		if s.State == session.StateRecovering {
			if delay := restartDelay(s, now); delay > 0 {
				return decision{recheck: delay}
			}
			return decision{action: restart}
		}
		missing := s.Run.Status == session.RunCancelled && !s.Run.ExitRecorded && s.Run.ReadyAt != ""
		return decision{action: transition, state: session.StateStopped, reason: s.Reason, evidence: session.Observation{MissingEvidence: missing}}
	case session.StateStarting, session.StateReady:
		if obs.identity == absent {
			return decideMissing(s, now, timeout)
		}
		d := decideActive(s, w, now, timeout)
		d.evidence = session.Observation{Failure: w.Failure, FinalTurnID: w.FinalTurnID}
		switch {
		case d.action == waitForReady:
			d.recheck = w.UnreadySince.Add(readinessGrace).Sub(now)
			if s.Run.Address == "" {
				d.action = noChange
			}
		case d.action == noChange && w.State == runtime.Starting:
			d.recheck = startupRemaining(s, now, timeout)
		case d.action == retireWorker && w.State == runtime.Starting && w.Failure == "":
			d.evidence.Failure = session.Timeout
		}
		return d
	}
	return decision{}
}

func stop(w runtime.Worker) decision {
	if w.Deleting || w.ID == "" {
		return decision{}
	}
	return decision{action: stopPod, uid: w.ID}
}

func decideMissing(s session.ReconcileState, now time.Time, timeout time.Duration) decision {
	if s.Run.WorkerID != "" {
		if s.Mode == session.ModeOneShot {
			return decision{action: transition, state: session.StateStopped, reason: "Run interrupted"}
		}
		if s.WantsRecovery() {
			return decision{action: recoverWorker}
		}
		return decision{action: transition, state: session.StateFailed, reason: "Worker pod was removed"}
	}
	if startupExpired(s, now, timeout) {
		return decision{action: transition, state: session.StateFailed, reason: "Worker could not be created in time", evidence: session.Observation{Failure: session.Timeout}}
	}
	return decision{action: provision}
}

func conflict(s session.ReconcileState, id identity) decision {
	switch s.State {
	case session.StateStopping:
		return decision{action: transition, state: session.StateFailed, reason: "Stop blocked by worker identity mismatch. Verify and remove the conflicting pod before retrying."}
	case session.StateDeleting:
		if id == foreign {
			return decision{action: deleteVolume}
		}
		const reason = "Delete blocked by worker identity mismatch. Verify and remove the conflicting pod to continue."
		if s.Reason == reason {
			return decision{}
		}
		return decision{action: transition, state: session.StateDeleting, reason: reason}
	default:
		return decision{action: transition, state: session.StateFailed, reason: "Worker identity changed. Verify the conflicting pod before restarting."}
	}
}
