package session

import (
	"context"
	"time"
)

// Observation accompanies one controller write. The accounting evidence is
// compared with the latest report inside the revision transaction.
type Observation struct {
	Failure         FailureCode
	FinalTurnID     int64
	MissingEvidence bool
}

type Lifecycle struct {
	store        LifecycleStore
	observation  Observation
	OnTransition func(before, after Session, failure FailureCode)
}

func NewLifecycle(store LifecycleStore) *Lifecycle { return &Lifecycle{store: store} }

// WithObservation returns a copy local to this reconciliation.
func (s Lifecycle) WithObservation(o Observation) *Lifecycle {
	s.observation = o
	return &s
}

func (s *Lifecycle) GetForReconcile(ctx context.Context, id string) (Session, error) {
	return s.store.GetForReconcile(ctx, id)
}

func (s *Lifecycle) save(ctx context.Context, next Session) (bool, error) {
	return s.store.SaveObservation(ctx, next, s.observation)
}

func (s *Lifecycle) transition(ctx context.Context, before, after Session) (bool, error) {
	ok, err := s.save(ctx, after)
	if ok && err == nil && before.State != after.State && s.OnTransition != nil {
		s.OnTransition(before, after, s.observation.Failure)
	}
	return ok, err
}

// A pod from another lifetime is disposable only if we recorded its exact
// identity and finished that run. Unknown resources require intervention.
func (svc *Lifecycle) Obsolete(ctx context.Context, s Session, runID, uid string, verified bool) (bool, error) {
	if runID == "" || uid == "" || runID == s.Run.ID {
		return false, nil
	}
	return svc.store.FinishedWorker(ctx, s.ID, runID, uid, verified)
}

func (svc *Lifecycle) Observe(ctx context.Context, s Session, state, reason, uid, address string) error {
	s.Run.Address = address
	return svc.Transition(ctx, s, state, reason, uid)
}

func (svc *Lifecycle) Retire(ctx context.Context, s Session, outcome RunStatus, reason, uid string) error {
	if outcome == RunIdle && s.Run.Pending != "" {
		outcome, reason = RunFailed, "Worker timed out before accepting the queued prompt"
	}
	return svc.apply(ctx, s, StateStopping, reason, uid, outcome)
}

const maxStartupFailures = 5

func (svc Lifecycle) Interrupt(ctx context.Context, s Session, uid string) error {
	if started, err := time.Parse(time.RFC3339Nano, s.Run.ReadyAt); err == nil && time.Since(started) >= time.Minute {
		s.RestartCount = 0
	}
	svc.observation.Failure = Interrupted
	if s.Run.ReadyAt == "" {
		s.StartupFailures++
	}
	if s.StartupFailures >= maxStartupFailures {
		return svc.Retire(ctx, s, RunStartupFailed, "Worker exited repeatedly before becoming ready. Check worker logs and credentials, then start again.", uid)
	}
	return svc.Transition(ctx, s, StateRecovering, "Worker interrupted", uid)
}

// BindVolume persists the first claim identity before a worker can mount it.
func (svc *Lifecycle) BindVolume(ctx context.Context, s *Session, uid string) (bool, error) {
	if s.VolumeID != "" {
		return s.VolumeID == uid, nil
	}
	s.VolumeID = uid
	ok, err := svc.save(ctx, *s)
	if ok && err == nil {
		s.Revision++
	}
	return ok, err
}

func (svc *Lifecycle) RecordExit(ctx context.Context, s Session) error {
	_, err := svc.save(ctx, s)
	return err
}

func (svc *Lifecycle) PublishReader(ctx context.Context, s Session, reader Reader) error {
	if s.Reader == reader {
		return nil
	}
	s.Reader = reader
	_, err := svc.save(ctx, s)
	return err
}

func (s *Lifecycle) Remove(ctx context.Context, session Session) error {
	if session.State != StateDeleting {
		return nil
	}
	_, err := s.store.Delete(ctx, session.ID, session.Revision)
	return err
}

func (s *Lifecycle) Transition(ctx context.Context, session Session, state, reason, uid string) error {
	return s.apply(ctx, session, state, reason, uid, "")
}

// Apply the run outcome and session transition once, in the same revision.
// A blocked delete retains its target until ownership can be verified.
func (s *Lifecycle) apply(ctx context.Context, session Session, state, reason, uid string, outcome RunStatus) error {
	before := session
	if session.DesiredState == DesiredDeleted && state != StateDeleting {
		return nil
	}
	session.State, session.Reason = state, reason
	if state != StateRecovering && state != StateStarting {
		session.RecoveryStarted = ""
	}
	if uid != "" {
		session.Run.WorkerID = uid
	}
	switch state {
	case StateReady:
		session.StartupFailures = 0
		if session.Run.ReadyAt == "" {
			session.Run.ReadyAt = now()
		}
		if session.Run.Pending == "" {
			session.Run.Status = RunRunning
		}
	case StateFailed:
		if outcome == "" {
			outcome = RunFailed
		}
	case StateRecovering:
		session.Run.Finish(RunInterrupted)
		if session.RecoveryStarted == "" {
			session.RecoveryStarted = session.Run.FinishedAt
		}
		session.RestartCount++
	case StateStopping, StateStopped:
		if outcome == "" {
			outcome = RunInterrupted
		}
	}
	if outcome != "" {
		session.DesiredState = DesiredStopped
		session.RestartCount = 0
		if session.Run.FinishedAt == "" {
			session.Run.Finish(outcome)
		}
	}
	_, err := s.transition(ctx, before, session)
	return err
}

// Restart begins a distinct worker lifetime only after the interrupted run has
// been committed and its worker has disappeared. A racing Stop or Delete wins.
func (s *Lifecycle) Restart(ctx context.Context, current Session) error {
	if current.State != StateRecovering || !current.WantsRecovery() {
		return nil
	}
	before := current
	current.start()
	_, err := s.transition(ctx, before, current)
	return err
}

func (s Session) WantsRecovery() bool {
	return s.Mode == ModeInteractive && s.DesiredState == DesiredRunning
}
