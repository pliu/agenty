package controller

import (
	"context"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

const DefaultStartupTimeout = 3 * time.Minute

type Reconciler struct {
	Sessions       *session.Lifecycle
	Runtime        runtime.WorkerRuntime
	Sender         Sender
	StartupTimeout time.Duration
	next           time.Duration
	Check          func(context.Context, string) error
}

// Recheck ownership just before an external side effect. Read-only scans
// of healthy workers need no extra round trip to the database.
func (r *Reconciler) check(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Check == nil {
		return errors.New("cannot act without a controller fence")
	}
	return r.Check(ctx, id)
}

func (r *Reconciler) Reconcile(ctx context.Context, s session.Session) error {
	_, err := r.Step(ctx, s, false)
	return err
}

// Each reconciliation owns its deadline. A zero delay means wait for
// a watch notification or the periodic live scan.
func (r Reconciler) Step(ctx context.Context, s session.Session, live bool) (time.Duration, error) {
	err := r.reconcile(ctx, s, live)
	return r.next, err
}

// Periodic scans check live state even if the watch still shows Ready.
// Event-driven work normally uses the informer. Only live observations
// authorize recovery, teardown, first adoption and dispatch retries.
func (r *Reconciler) observeWorker(ctx context.Context, s session.Session, live bool, now time.Time) (*runtime.Worker, error) {
	if live || s.Run.WorkerID == "" || s.Run.Status == session.RunDispatching ||
		(s.State != session.StateStarting && s.State != session.StateReady) {
		return r.Runtime.Refresh(ctx, s)
	}
	w, err := r.Runtime.Observe(ctx, s)
	if err != nil {
		return nil, err
	}
	if w != nil {
		d := decide(s, *w, now, r.StartupTimeout)
		if !d.needsLive(s, *w) {
			return w, nil
		}
	}
	return r.Runtime.Refresh(ctx, s)
}

func (r *Reconciler) reconcile(ctx context.Context, s session.Session, live bool) error {
	now := time.Now()
	if s.Reader.ID != "" {
		return r.reader(ctx, s, now)
	}
	w, err := r.observeWorker(ctx, s, live, now)
	var other *runtime.OtherRun
	if errors.As(err, &other) && other.Verified && other.Reader && other.UID != "" {
		if err := r.check(ctx, s.ID); err != nil {
			return err
		}
		return r.Runtime.Stop(ctx, s, other.UID)
	}
	if other != nil {
		obsolete, checkErr := r.Sessions.Obsolete(ctx, s, other.RunID, other.UID, other.Verified)
		if checkErr != nil {
			return checkErr
		}
		if obsolete {
			if err := r.check(ctx, s.ID); err != nil {
				return err
			}
			return r.Runtime.Stop(ctx, s, other.UID)
		}
		err = runtime.ErrIdentity
	}
	if s.State == session.StateCleanup || s.State == session.StateStopped || s.State == session.StateFailed {
		return r.cleanLateCreate(ctx, s, w, err)
	}
	if errors.Is(err, runtime.ErrIdentity) || errors.Is(err, runtime.ErrForeignWorker) {
		switch s.State {
		case session.StateStopping:
			return r.Sessions.Transition(ctx, s, session.StateFailed, "Stop blocked by worker identity mismatch. Verify and remove the conflicting pod before retrying.", "")
		case session.StateDeleting:
			if errors.Is(err, runtime.ErrForeignWorker) {
				return r.deleteState(ctx, s)
			}
			const reason = "Delete blocked by worker identity mismatch. Verify and remove the conflicting pod to continue."
			if s.Reason == reason {
				return nil
			}
			return r.Sessions.Transition(ctx, s, session.StateDeleting, reason, "")
		default:
			return r.Sessions.Transition(ctx, s, session.StateFailed, "Worker identity changed. Verify the conflicting pod before restarting.", "")
		}
	}
	if err != nil {
		return err
	}
	switch s.State {
	case session.StateRecovering, session.StateStopping, session.StateDeleting:
		if w != nil {
			if w.ExitRecorded && !s.Run.ExitRecorded {
				recordExit(&s, w)
				return r.Sessions.WithObservation(session.Observation{FinalTurnID: w.FinalTurnID}).RecordExit(ctx, s)
			}
			if w.Deleting {
				return nil
			}
			if err := r.check(ctx, s.ID); err != nil {
				return err
			}
			return r.Runtime.Stop(ctx, s, w.ID)
		}
		if s.Run.Status == session.RunCancelled && !s.Run.ExitRecorded && s.Run.ReadyAt != "" {
			r.Sessions = r.Sessions.WithObservation(session.Observation{MissingEvidence: true})
		}
		switch s.State {
		case session.StateRecovering:
			if delay := restartDelay(s); delay > 0 {
				r.next = delay
				return nil
			}
			return r.Sessions.Restart(ctx, s)
		case session.StateDeleting:
			return r.deleteState(ctx, s)
		}
		return r.Sessions.Transition(ctx, s, session.StateStopped, s.Reason, "")
	case session.StateStarting, session.StateReady:
		if w == nil {
			return r.ensure(ctx, s)
		}
		return r.observe(ctx, s, w, now)
	default:
		return nil
	}
}

func (r *Reconciler) deleteState(ctx context.Context, s session.Session) error {
	if err := r.check(ctx, s.ID); err != nil {
		return err
	}
	gone, err := r.Runtime.DeleteState(ctx, s)
	if err != nil || !gone {
		r.next = 2 * time.Second
		return err
	}
	return r.Sessions.Remove(ctx, s)
}

func (r *Reconciler) ensure(ctx context.Context, s session.Session) error {
	if s.Run.WorkerID != "" {
		if s.Mode == session.ModeOneShot {
			return r.Sessions.Transition(ctx, s, session.StateStopped, "Run interrupted", "")
		}
		if s.WantsRecovery() {
			return r.Sessions.Interrupt(ctx, s, s.Run.WorkerID)
		}
		return r.Sessions.Transition(ctx, s, session.StateFailed, "Worker pod was removed", "")
	}
	if startupExpired(s, time.Now(), r.StartupTimeout) {
		return r.Sessions.WithObservation(session.Observation{Failure: session.Timeout}).Transition(ctx, s, session.StateFailed, "Worker could not be created in time", "")
	}
	rejected := func(err error) error {
		var rejection *runtime.Rejected
		if errors.As(err, &rejection) {
			return r.Sessions.WithObservation(session.Observation{Failure: rejection.Failure}).Transition(ctx, s, session.StateFailed, rejection.Reason, "")
		}
		return err
	}
	if err := r.check(ctx, s.ID); err != nil {
		return err
	}
	volume, err := r.Runtime.EnsureVolume(ctx, s)
	if err != nil {
		return rejected(err)
	}
	// Persist the volume identity before any worker can mount it.
	if ok, err := r.Sessions.BindVolume(ctx, &s, volume); err != nil || !ok {
		return err
	}
	if err := r.check(ctx, s.ID); err != nil {
		return err
	}
	w, err := r.Runtime.Ensure(ctx, s)
	if err != nil {
		return rejected(err)
	}
	if w == nil {
		r.next = 2 * time.Second
		return nil
	}
	return r.observe(ctx, s, w, time.Now())
}

// The first replacement is immediate. Bound the rate of repeated crashes,
// including across coordinator restarts, using the saved interruption time.
func restartDelay(s session.Session) time.Duration {
	if s.RestartCount < 2 {
		return 0
	}
	finished, err := time.Parse(time.RFC3339Nano, s.Run.FinishedAt)
	if err != nil {
		return 0
	}
	delay := min(time.Minute, time.Second<<min(6, s.RestartCount-1))
	return time.Until(finished.Add(delay))
}

func (r *Reconciler) observe(ctx context.Context, s session.Session, w *runtime.Worker, now time.Time) error {
	recordExit(&s, w)
	o := session.Observation{Failure: w.Failure, FinalTurnID: w.FinalTurnID}
	d := decide(s, *w, now, r.StartupTimeout)
	r.next = d.nextCheck(s, *w, now, r.StartupTimeout)
	if d.action == retireWorker && w.State == runtime.Starting && o.Failure == "" {
		o.Failure = session.Timeout
	}
	r.Sessions = r.Sessions.WithObservation(o)
	switch d.action {
	case retireWorker:
		return r.Sessions.Retire(ctx, s, d.outcome, d.reason, w.ID)
	case recoverWorker:
		return r.Sessions.Interrupt(ctx, s, w.ID)
	case waitForReady:
		if s.Run.Address != "" {
			return r.Sessions.Observe(ctx, s, s.State, s.Reason, w.ID, "")
		}
	case recordWorker:
		return r.Sessions.Observe(ctx, s, string(w.State), w.Reason, w.ID, w.Address)
	case sendPrompt:
		return r.dispatch(ctx, s, w.Address)
	}
	return nil
}

func recordExit(s *session.Session, w *runtime.Worker) {

	s.Run.ExitRecorded = w.ExitRecorded
	if s.Mode == session.ModeOneShot && s.Run.WorkerID != "" && s.Run.WorkerID == w.ID && s.Run.TurnID == 0 && w.AdmittedTurnID > 0 {
		s.Run.TurnID = w.AdmittedTurnID
	}
}

// The original create can complete after a lease handoff. Refresh enforces
// session, run and UID (or the preallocated creation identity before binding).
func (r *Reconciler) cleanLateCreate(ctx context.Context, s session.Session, w *runtime.Worker, err error) error {
	if err != nil && !errors.Is(err, runtime.ErrForeignWorker) && !errors.Is(err, runtime.ErrIdentity) {
		return err
	}
	if s.ResourceKey == "" {
		return nil
	}
	if w != nil && w.ID != "" {
		if w.Deleting {
			return nil
		}
		if err := r.check(ctx, s.ID); err != nil {
			return err
		}
		return r.Runtime.Stop(ctx, s, w.ID)
	}
	if s.State == session.StateCleanup && (err == nil || errors.Is(err, runtime.ErrForeignWorker)) {
		if err := r.check(ctx, s.ID); err != nil {
			return err
		}
		_, err = r.Runtime.DeleteState(ctx, s)
		return err
	}
	return nil
}
