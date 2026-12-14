package controller

import (
	"context"
	"errors"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Sender returns a durable turn receipt. Transient errors can be retried with the same run ID.
type Sender interface {
	Send(ctx context.Context, address, workerID, runID, text string) (int64, error)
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
		if observed != nil && observed.ID == s.Run.WorkerID && observed.State == runtime.Ready && observed.Address != address {
			return r.Sessions.Observe(ctx, s, string(observed.State), observed.Reason, observed.ID, observed.Address)
		}
		return r.Sessions.Retire(ctx, s, session.RunFailed, "Worker identity could not be verified", s.Run.WorkerID)
	}
	if errors.Is(err, session.ErrRejected) {
		return r.Sessions.Retire(ctx, s, session.RunFailed, "Worker rejected the queued prompt", s.Run.WorkerID)
	}
	return err
}
