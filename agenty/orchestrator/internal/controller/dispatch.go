package controller

import (
	"context"
	"errors"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Sender returns a durable turn receipt. Transient errors can be retried with the same run ID.
type Sender interface {
	Send(ctx context.Context, endpoint session.Endpoint, runID, text string) (int64, error)
}

// The prompt stays in the durable queue until the worker commits its turn.
func (r *Reconciler) dispatch(ctx context.Context, s session.ReconcileState) error {
	if err := r.check(ctx, s.ID); err != nil {
		return err
	}
	err := r.Sessions.Dispatch(ctx, &s, func(call context.Context) (int64, error) {
		return r.Sender.Send(call, session.Endpoint{Address: s.Run.Address, WorkerID: s.Run.WorkerID}, s.Run.ID, s.Run.Pending)
	})
	if errors.Is(err, session.ErrEndpointChanged) {
		obs, lookupErr := r.refresh(ctx, workerRef(s))
		if lookupErr != nil {
			return lookupErr
		}
		d := decideReroute(obs, s.Run.Address)
		_, err = r.execute(ctx, s, obs, d)
		return err
	}
	if errors.Is(err, session.ErrRejected) {
		return r.Sessions.Retire(ctx, s, session.RunFailed, "Worker rejected the queued prompt", s.Run.WorkerID, session.Observation{})
	}
	return err
}

func decideReroute(obs observation, address string) decision {
	if obs.identity == current && obs.worker.State == runtime.Ready && obs.worker.Address != address {
		return decision{action: recordWorker}
	}
	return decision{action: retireWorker, outcome: session.RunFailed, reason: "Worker identity could not be verified"}
}
