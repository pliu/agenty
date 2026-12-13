package controller

import (
	"context"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

const DefaultStartupTimeout = 3 * time.Minute

// Sender returns a durable turn receipt. Transient errors can be retried with the same run ID.
type Sender interface {
	Send(ctx context.Context, address, workerID, runID, text string) (int64, error)
}

type Reconciler struct {
	Sessions       *session.Service
	Runtime        runtime.WorkerRuntime
	Sender         Sender
	StartupTimeout time.Duration
	RetryAfter     func(string, time.Duration)
	Check          func(context.Context, string) error
}

// Recheck ownership just before an external side effect. Read-only scans
// of healthy workers need no extra round trip to the database.
func (r *Reconciler) check(ctx context.Context, id string) error {
	if r.Check != nil {
		return r.Check(ctx, id)
	}
	return ctx.Err()
}

func (r *Reconciler) Reconcile(ctx context.Context, s session.Session) error {
	w, err := r.Runtime.Observe(ctx, s)
	var other *runtime.OtherRun
	if errors.As(err, &other) {
		obsolete, checkErr := r.Sessions.Obsolete(ctx, s, other.RunID, other.UID)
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
	if errors.Is(err, runtime.ErrIdentity) || errors.Is(err, runtime.ErrForeignWorker) {
		switch s.State {
		case session.StateStopping:
			return r.Sessions.Transition(ctx, s, session.StateFailed, "Worker identity changed during stop, refusing to delete an unverified pod", "")
		case session.StateDeleting:
			if errors.Is(err, runtime.ErrForeignWorker) {
				return r.deleteState(ctx, s)
			}
			return r.Sessions.Transition(ctx, s, session.StateFailed, "Worker identity changed during deletion", "")
		default:
			return r.Sessions.Transition(ctx, s, session.StateFailed, "Worker identity changed", "")
		}
	}
	if err != nil {
		return err
	}
	switch s.State {
	case session.StateRecovering, session.StateStopping, session.StateDeleting:
		if w != nil {
			if w.Deleting {
				return nil
			}
			if err := r.check(ctx, s.ID); err != nil {
				return err
			}
			return r.Runtime.Stop(ctx, s, w.ID)
		}
		switch s.State {
		case session.StateRecovering:
			if restartDelay(s) > 0 {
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
		return r.observe(ctx, s, w)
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
	if r.startupExpired(s) {
		return r.Sessions.Transition(ctx, s, session.StateFailed, "Worker could not be created in time", "")
	}
	rejected := func(err error) error {
		var rejection *runtime.Rejected
		if errors.As(err, &rejection) {
			return r.Sessions.Transition(ctx, s, session.StateFailed, rejection.Reason, "")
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
	if s.VolumeID == "" {
		s.VolumeID = volume
		ok, err := r.Sessions.Save(ctx, s)
		if err != nil || !ok {
			return err
		}
		s.Revision++
	}
	if err := r.check(ctx, s.ID); err != nil {
		return err
	}
	w, err := r.Runtime.Ensure(ctx, s)
	if err != nil {
		return rejected(err)
	}
	if w == nil {
		return nil
	}
	return r.observe(ctx, s, w)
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

func (r *Reconciler) startupExpired(s session.Session) bool {
	timeout := r.StartupTimeout
	if timeout <= 0 {
		timeout = DefaultStartupTimeout
	}
	started, err := time.Parse(time.RFC3339Nano, s.Run.StartedAt)
	return err == nil && time.Since(started) >= timeout
}

func (r *Reconciler) observe(ctx context.Context, s session.Session, w *runtime.Worker) error {
	if w.Outcome == session.RunStartupFailed {
		return r.Sessions.Retire(ctx, s, w.Outcome, "Worker provider failed to initialize", w.ID)
	}
	if s.WantsRecovery() && (w.Deleting || w.Outcome != "" || w.Exited) {
		return r.Sessions.Interrupt(ctx, s, w.ID)
	}
	if s.Mode == session.ModeOneShot && w.Outcome != "" {
		return r.Sessions.Retire(ctx, s, w.Outcome, "", w.ID)
	}
	state, reason := w.State, w.Reason
	if state == session.StateStarting {
		switch {
		case s.State == session.StateReady:
			// A transient readiness failure can precede a terminal outcome.
			if !w.UnreadySince.IsZero() && time.Since(w.UnreadySince) < 30*time.Second {
				if s.Run.Address != "" {
					if err := r.Sessions.Observe(ctx, s, s.State, s.Reason, w.ID, ""); err != nil {
						return err
					}
				}
				if r.RetryAfter != nil {
					r.RetryAfter(s.ID, 5*time.Second)
				}
				return nil
			}
			if s.WantsRecovery() {
				return r.Sessions.Interrupt(ctx, s, w.ID)
			}
			state, reason = session.StateFailed, "Worker lost readiness"
		case r.startupExpired(s):
			state, reason = session.StateFailed, "Worker startup timed out"
		}
	}
	if state == session.StateFailed {
		return r.Sessions.Retire(ctx, s, session.RunFailed, reason, w.ID)
	}
	if s.State != state || s.Reason != reason || s.Run.WorkerID != w.ID || s.Run.Address != w.Address {
		return r.Sessions.Observe(ctx, s, state, reason, w.ID, w.Address)
	}
	if state == session.StateReady && s.Run.Pending != "" {
		return r.dispatch(ctx, s, w.Address)
	}
	return nil
}

// The prompt stays in the durable queue until the worker commits its turn.
func (r *Reconciler) dispatch(ctx context.Context, s session.Session, address string) error {
	if err := r.check(ctx, s.ID); err != nil {
		return err
	}
	err := r.Sessions.Dispatch(ctx, &s, func(call context.Context) (int64, error) {
		return r.Sender.Send(call, address, s.Run.WorkerID, s.Run.ID, s.Run.Pending)
	})
	if errors.Is(err, session.ErrEndpointChanged) {
		// Bypass the informer on a routing conflict. Never send to a replacement.
		observed, lookupErr := r.Runtime.Refresh(ctx, s)
		if lookupErr != nil && !errors.Is(lookupErr, runtime.ErrIdentity) && !errors.Is(lookupErr, runtime.ErrForeignWorker) {
			var other *runtime.OtherRun
			if !errors.As(lookupErr, &other) {
				return lookupErr
			}
		}
		if observed != nil && observed.ID == s.Run.WorkerID && observed.State == session.StateReady && observed.Address != address {
			return r.Sessions.Observe(ctx, s, observed.State, observed.Reason, observed.ID, observed.Address)
		}
		return r.Sessions.Retire(ctx, s, session.RunFailed, "Worker identity could not be verified", s.Run.WorkerID)
	}
	if errors.Is(err, session.ErrRejected) {
		return r.Sessions.Retire(ctx, s, session.RunFailed, "Worker rejected the queued prompt", s.Run.WorkerID)
	}
	return err
}
