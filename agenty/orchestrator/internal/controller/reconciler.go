package controller

import (
	"context"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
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
}

func (r *Reconciler) Reconcile(ctx context.Context, s session.Session) error {
	w, err := r.Runtime.Observe(ctx, s)
	if errors.Is(err, runtime.ErrIdentity) || errors.Is(err, runtime.ErrForeignWorker) {
		switch s.State {
		case session.StateStopping:
			return r.Sessions.Transition(ctx, s, session.StateStopped, s.Reason, "")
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
	case session.StateStopping, session.StateDeleting:
		if w != nil {
			if w.Deleting {
				return nil
			}
			return r.Runtime.Stop(ctx, s, w.ID)
		}
		if s.State == session.StateDeleting {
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
	w, err := r.Runtime.Ensure(ctx, s)
	if err != nil {
		return rejected(err)
	}
	if w == nil {
		return nil
	}
	return r.observe(ctx, s, w)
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
	if s.Mode == session.ModeOneShot && w.Outcome != "" {
		s.Run.Finish(w.Outcome)
		return r.Sessions.Transition(ctx, s, session.StateStopping, "", w.ID)
	}
	state, reason := w.State, w.Reason
	if state == session.StateStarting {
		switch {
		case s.State == session.StateReady:
			// A transient readiness failure can precede a terminal outcome.
			if !w.UnreadySince.IsZero() && time.Since(w.UnreadySince) < 30*time.Second {
				if r.RetryAfter != nil {
					r.RetryAfter(s.ID, 5*time.Second)
				}
				return nil
			}
			state, reason = session.StateFailed, "Worker lost readiness"
		case r.startupExpired(s):
			state, reason = session.StateFailed, "Worker startup timed out"
		}
	}
	if s.Mode == session.ModeOneShot && state == session.StateFailed {
		s.Run.Finish("failed")
		return r.Sessions.Transition(ctx, s, session.StateStopping, reason, w.ID)
	}
	if s.State != state || s.Reason != reason || s.Run.WorkerID != w.ID {
		return r.Sessions.Transition(ctx, s, state, reason, w.ID)
	}
	if state == session.StateReady && s.Run.Pending != "" {
		return r.dispatch(ctx, s, w.Address)
	}
	return nil
}

// The prompt stays in the durable queue until the worker commits its turn.
func (r *Reconciler) dispatch(ctx context.Context, s session.Session, address string) error {
	if s.Run.Status == "queued" {
		s.Run.Status = "dispatching"
		ok, err := r.Sessions.Save(ctx, s)
		if err != nil || !ok {
			return err
		}
		s.Revision++
	}
	turn, err := r.Sender.Send(ctx, address, s.Run.WorkerID, s.Run.ID, s.Run.Pending)
	if errors.Is(err, worker.ErrRejected) {
		s.Run.Finish("failed")
		return r.Sessions.Transition(ctx, s, session.StateStopping, "Worker rejected the queued prompt", s.Run.WorkerID)
	}
	if err != nil {
		return err
	}
	s.Run.Pending = ""
	s.Run.TurnID = turn
	s.Run.Status = "running"
	_, err = r.Sessions.Save(ctx, s)
	return err
}
