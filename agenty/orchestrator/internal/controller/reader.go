package controller

import (
	"context"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Reuse the deterministic pod name so the agent and the reader cannot
// concurrently mount the claim. Start, Submit and Delete preempt the reader.
func (r *Reconciler) reader(ctx context.Context, s session.Session, now time.Time) error {
	view := s
	view.Run = session.Run{ID: s.Reader.ID, WorkerID: s.Reader.WorkerID}
	w, err := r.Runtime.Refresh(ctx, view)
	clear := func() error { return r.Sessions.PublishReader(ctx, s, session.Reader{}) }
	var other *runtime.OtherRun
	if errors.Is(err, runtime.ErrIdentity) && s.Reader.WorkerID != "" {
		// Never forget a known UID and subsequently adopt a replacement.
		if s.Reader.Address != "" {
			reader := s.Reader
			reader.Address = ""
			return r.Sessions.PublishReader(ctx, s, reader)
		}
		return err
	}
	if errors.As(err, &other) || errors.Is(err, runtime.ErrIdentity) || errors.Is(err, runtime.ErrForeignWorker) {
		// Leave unverified pods to normal lifecycle reconciliation.
		return clear()
	}
	if err != nil {
		return err
	}
	until, _ := time.Parse(time.RFC3339Nano, s.Reader.Until)
	if s.State != session.StateStopped || !now.Before(until) || (w != nil && (w.Deleting || w.Exited || w.State == runtime.Failed)) {
		if w == nil {
			return clear()
		}
		if w.Deleting {
			return nil
		}
		if err := r.check(ctx, s.ID); err != nil {
			return err
		}
		return r.Runtime.Stop(ctx, view, w.ID)
	}
	r.next = until.Sub(now)
	if w == nil {
		if s.Reader.WorkerID != "" || s.VolumeID == "" {
			return clear()
		}
		if err := r.check(ctx, s.ID); err != nil {
			return err
		}
		uid, err := r.Runtime.EnsureVolume(ctx, view)
		var rejected *runtime.Rejected
		if errors.As(err, &rejected) || err == nil && uid != s.VolumeID {
			return clear()
		}
		if err != nil {
			return err
		}
		if err := r.check(ctx, s.ID); err != nil {
			return err
		}
		w, err = r.Runtime.Ensure(ctx, view)
		if errors.As(err, &rejected) {
			return clear()
		}
		if err != nil {
			return err
		}
		if w == nil {
			r.next = 2 * time.Second
			return nil
		}
	}
	reader := s.Reader
	reader.WorkerID, reader.Address = w.ID, ""
	if w.State == runtime.Ready {
		reader.Address = w.Address
	}
	return r.Sessions.PublishReader(ctx, s, reader)
}
