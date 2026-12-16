package controller

import (
	"context"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Persist the volume identity before a worker can mount it.
func (r *Reconciler) provision(ctx context.Context, s session.ReconcileState) (time.Duration, error) {
	ref := workerRef(s)
	rejected := func(err error) (time.Duration, error) {
		var rejection *runtime.Rejected
		if !errors.As(err, &rejection) {
			return 0, err
		}
		return 0, r.Sessions.Transition(ctx, s, session.StateFailed, rejection.Reason, "", rejection.Failure)
	}
	if err := r.check(ctx, s.ID); err != nil {
		return 0, err
	}
	uid, err := r.Runtime.EnsureVolume(ctx, volumeRef(s))
	if err != nil {
		return rejected(err)
	}
	if ok, err := r.Sessions.BindVolume(ctx, &s, uid); err != nil || !ok {
		return 0, err
	}
	if err := r.check(ctx, s.ID); err != nil {
		return 0, err
	}
	spec := runtime.WorkerSpec{WorkerRef: ref, Mode: s.Mode, Policy: s.Policy, Model: s.Model}
	w, err := r.Runtime.Ensure(ctx, spec)
	if err != nil {
		return rejected(err)
	}
	if w == nil {
		return 2 * time.Second, nil
	}
	obs := observation{identity: current, worker: *w}
	return r.execute(ctx, s, obs, decide(s, obs, time.Now(), r.StartupTimeout))
}
