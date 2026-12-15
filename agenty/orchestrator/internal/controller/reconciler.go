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

func (r *Reconciler) Reconcile(ctx context.Context, s session.ReconcileState) error {
	_, err := r.Step(ctx, s, false)
	return err
}

func recordExit(s *session.ReconcileState, w *runtime.Worker) {
	s.Run.ExitRecorded = w.ExitRecorded
	if s.Mode == session.ModeOneShot && s.Run.WorkerID != "" && s.Run.WorkerID == w.ID && s.Run.TurnID == 0 && w.AdmittedTurnID > 0 {
		s.Run.TurnID = w.AdmittedTurnID
	}
}

// Only stable observations and initial dispatch can use a cached pod.
// Adoption, teardown, recovery and dispatch retries require a live read.
func (r *Reconciler) Step(ctx context.Context, s session.ReconcileState, live bool) (time.Duration, error) {
	ref := workerRef(s)
	if !live && !ref.Reader && ref.WorkerID != "" && s.Run.Status != session.RunDispatching && (s.State == session.StateReady || s.State == session.StateStarting) {
		w, err := r.Runtime.Observe(ctx, ref)
		obs, err := classify(ref, w, err)
		if err != nil {
			return 0, err
		}
		if obs.identity == current {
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
	if obs.identity == current && s.Reader.ID == "" {
		recordExit(&s, &w)
	}
	svc := r.Sessions
	switch d.action {
	case noChange:
		return d.recheck, nil
	case transition:
		return 0, svc.Transition(ctx, s, d.state, d.reason, "", d.evidence)
	case recordWorker:
		return 0, svc.Observe(ctx, s, string(w.State), w.Reason, w.ID, w.Address, d.evidence)
	case waitForReady:
		return d.recheck, svc.Observe(ctx, s, s.State, s.Reason, w.ID, "", d.evidence)
	case recoverWorker:
		return 0, svc.Interrupt(ctx, s, w.ID, d.evidence, d.observedAt)
	case retireWorker:
		return 0, svc.Retire(ctx, s, d.outcome, d.reason, w.ID, d.evidence)
	case saveExit:
		return 0, svc.RecordExit(ctx, s, d.evidence)
	case restart:
		return 0, svc.Restart(ctx, s)
	case publishReader:
		return d.recheck, svc.PublishReader(ctx, s, d.reader)
	case blockedReader:
		return 0, runtime.ErrIdentity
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
				err = svc.Transition(ctx, s, session.StateDeleting, rejected.Reason, "", session.Observation{Failure: rejected.Failure})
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
		return 0, svc.Remove(ctx, s)
	case provision:
		return r.provision(ctx, s)
	default:
		return 0, errors.New("unknown controller action")
	}
}
