package controller

import (
	"context"
	"errors"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

type identity uint8

const (
	absent identity = iota
	current
	mismatch
	foreign
	otherRun
	obsolete
)

type observation struct {
	identity identity
	worker   runtime.Worker
	other    *runtime.OtherRun
}

func classify(ref runtime.WorkerRef, w *runtime.Worker, err error) (observation, error) {
	var other *runtime.OtherRun
	switch {
	case errors.As(err, &other):
		return observation{identity: otherRun, other: other}, nil
	case errors.Is(err, runtime.ErrIdentity):
		return observation{identity: mismatch}, nil
	case errors.Is(err, runtime.ErrForeignWorker):
		return observation{identity: foreign}, nil
	case err != nil:
		return observation{}, err
	case w == nil:
		return observation{}, nil
	case ref.WorkerID != "" && ref.WorkerID != w.ID:
		return observation{identity: mismatch}, nil
	default:
		return observation{identity: current, worker: *w}, nil
	}
}

func (r *Reconciler) refresh(ctx context.Context, ref runtime.WorkerRef) (observation, error) {
	w, err := r.Runtime.Refresh(ctx, ref)
	return classify(ref, w, err)
}

// An unrecognized lifetime requires a durable proof before it can be removed.
func (r *Reconciler) observeLive(ctx context.Context, s session.ReconcileState, ref runtime.WorkerRef) (observation, error) {
	obs, err := r.refresh(ctx, ref)
	if err != nil || obs.identity != otherRun || ref.Reader {
		return obs, err
	}
	other := obs.other
	known := other.Reader && other.Verified && other.UID != ""
	if !known {
		known, err = r.Sessions.Obsolete(ctx, s, other.RunID, other.UID, other.Verified)
	}
	if known {
		obs.identity = obsolete
	}
	return obs, err
}

func workerRef(s session.ReconcileState) runtime.WorkerRef {
	ref := runtime.WorkerRef{ID: s.ID, ResourceKey: s.ResourceKey, RunID: s.Run.ID, WorkerID: s.Run.WorkerID, Provider: s.Provider}
	if s.Reader.ID != "" {
		ref.Reader = true
		ref.RunID = s.Reader.ID
		ref.WorkerID = s.Reader.WorkerID
	}
	return ref
}

func volumeRef(s session.ReconcileState) runtime.VolumeRef {
	return runtime.VolumeRef{ID: s.ID, ResourceKey: s.ResourceKey, VolumeID: s.VolumeID}
}
