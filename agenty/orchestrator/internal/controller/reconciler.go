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
	DeleteHistory  func(context.Context, string) error
	Sessions       *session.Lifecycle
	Runtime        runtime.WorkerRuntime
	Sender         Sender
	StartupTimeout time.Duration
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

// Only stable observations and initial dispatch can use a cached pod.
// Adoption, teardown, recovery and dispatch retries require a live read.
func (r *Reconciler) Step(ctx context.Context, s session.ReconcileState, live bool) (time.Duration, error) {
	ref := workerRef(s)
	if !live && ref.WorkerID != "" && s.Run.Status != session.RunDispatching && s.State == session.StateReady {
		w, err := r.Runtime.Observe(ctx, ref)
		obs, err := classify(ref, w, err)
		if err != nil {
			return 0, err
		}
		if obs.identity == current && obs.worker.State == runtime.Ready {
			d := decide(s, obs, time.Now(), r.StartupTimeout)
			if d.action == noChange || d.action == sendPrompt {
				return r.execute(ctx, s, obs, d)
			}
		}
	}
	obs, err := r.observeLive(ctx, s, ref)
	if err != nil {
		return 0, err
	}
	return r.execute(ctx, s, obs, decide(s, obs, time.Now(), r.StartupTimeout))
}

func (r *Reconciler) execute(ctx context.Context, s session.ReconcileState, obs observation, d decision) (time.Duration, error) {
	w := obs.worker
	if obs.identity == current && hasNewReceipt(s, w) {
		s.Run.TurnID = w.AdmittedTurnID
	}
	svc := r.Sessions
	switch d.action {
	case noChange:
		return d.recheck, nil
	case transition:
		return 0, svc.Transition(ctx, s, d.state, d.reason, "", d.failure)
	case recordWorker:
		return 0, svc.Observe(ctx, s, string(w.State), w.Reason, w.ID, w.Address, d.failure)
	case waitForReady:
		s.LostReadiness(w.UnreadySince)
		return d.recheck, svc.Observe(ctx, s, s.State, s.Reason, w.ID, "", d.failure)
	case recoverWorker:
		if !w.UnreadySince.IsZero() {
			s.LostReadiness(w.UnreadySince)
		}
		return 0, svc.Interrupt(ctx, s, w.ID, d.observedAt)
	case retireWorker:
		return 0, svc.Retire(ctx, s, d.outcome, d.reason, w.ID, d.failure)
	case saveReceipt:
		return 0, svc.RecordReceipt(ctx, s)
	case restart:
		return 0, svc.Restart(ctx, s)
	case sendPrompt:
		return 0, r.dispatch(ctx, s)
	case stopPod:
		if err := r.check(ctx, s.ID); err != nil {
			return 0, err
		}
		return 0, r.Runtime.Stop(ctx, s.ID, d.uid)
	case deleteVolume:
		if err := r.check(ctx, s.ID); err != nil {
			return 0, err
		}
		gone, err := r.Runtime.DeleteState(ctx, volumeRef(s))
		if s.State == session.StateCleanup {
			return 0, err
		}
		var rejected *runtime.Rejected
		if errors.As(err, &rejected) {
			if s.Reason != rejected.Reason {
				err = svc.Transition(ctx, s, session.StateDeleting, rejected.Reason, "", rejected.Failure)
				if err != nil {
					return 0, err
				}
			}
			// Only pods are watched. Retry after the claim metadata is repaired.
			return 15 * time.Second, nil
		}
		if err != nil {
			return 0, err
		}
		if !gone {
			return 2 * time.Second, nil
		}
		// Keep the deleting session until both stores are clean. This step
		// is safe to repeat after an outage or a controller handoff.
		if r.DeleteHistory == nil {
			return 0, errors.New("history cleanup is not configured")
		}
		if err := r.DeleteHistory(ctx, s.ID); err != nil {
			return 0, err
		}
		return 0, svc.Remove(ctx, s)
	case provision:
		return r.provision(ctx, s)
	default:
		return 0, errors.New("unknown controller action")
	}
}
