package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
)

func TestRenamePreservesAdmissionAndOriginalOptions(t *testing.T) {
	ctx := t.Context()
	svc, db := testSessions(t, testdb.URL(t))
	options := session.Options{Provider: "codex", Title: "first", Mode: session.ModeOneShot}
	s, err := svc.Create(ctx, options, "key")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Submit(ctx, s.ID, "req", "job"); err != nil {
		t.Fatal(err)
	}
	s, err = svc.Get(ctx, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.Observe(ctx, s.ReconcileState, session.StateReady, "", "uid", "addr", session.Observation{}); err != nil {
		t.Fatal(err)
	}
	s, err = svc.Get(ctx, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	renamed, err := svc.SetTitle(ctx, s.ID, "changed", false)
	if err != nil || renamed.Revision != s.Revision {
		t.Fatal(renamed, err)
	}
	if err = svc.Dispatch(ctx, &s.ReconcileState, func(context.Context) (int64, error) { return 43, nil }); err != nil {
		t.Fatal(err)
	}
	actual, err := svc.Get(ctx, s.ID)
	if err != nil || actual.Run.Pending != "" || actual.Run.TurnID != 43 || actual.Title != "changed" || actual.Revision != s.Revision {
		t.Fatal(actual, err)
	}
	if _, err = svc.Create(ctx, options, "key"); err != nil {
		t.Fatal(err)
	}
	options.Title = "changed"
	if _, err = svc.Create(ctx, options, "key"); !errors.Is(err, session.ErrIdempotencyConflict) {
		t.Fatal(err)
	}
	deleted, err := svc.MarkDeleting(ctx, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.Remove(ctx, deleted.ReconcileState); err != nil {
		t.Fatal(err)
	}
	scoped, err := db.Fence(ctx, session.Shard(s.ID), func(context.Context, int) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Get(ctx, s.ID); !errors.Is(err, session.ErrNotFound) {
		t.Fatal(err)
	}
	marker, err := scoped.GetForReconcile(ctx, s.ID)
	if err != nil || marker.ResourceKey != s.ResourceKey || marker.State != session.StateCleanup || marker.Run.WorkerID != "uid" {
		t.Fatal(marker, err)
	}
}

func TestCancelledDispatch(t *testing.T) {
	ctx := t.Context()
	dsn := testdb.URL(t)
	svc, _ := testSessions(t, dsn)
	peer, _ := testSessions(t, dsn)
	for _, action := range []string{"stop", "delete"} {
		s, err := svc.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeOneShot}, "")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = svc.Submit(ctx, s.ID, "key", "task"); err != nil {
			t.Fatal(err)
		}
		s, err = svc.Get(ctx, s.ID)
		if err != nil {
			t.Fatal(err)
		}
		if err = svc.Observe(ctx, s.ReconcileState, session.StateReady, "", "pod", "addr", session.Observation{}); err != nil {
			t.Fatal(err)
		}
		s, err = svc.Get(ctx, s.ID)
		if err != nil {
			t.Fatal(err)
		}
		attempts := 0
		lost := errors.New("lost response")
		send := func(context.Context) (int64, error) { attempts++; return 0, lost }
		if err = svc.Dispatch(ctx, &s.ReconcileState, send); !errors.Is(err, lost) {
			t.Fatal(err)
		}
		if action == "stop" {
			_, err = peer.Stop(ctx, s.ID)
		} else {
			_, err = peer.MarkDeleting(ctx, s.ID)
		}
		if err != nil {
			t.Fatal(err)
		}
		if err = svc.Dispatch(ctx, &s.ReconcileState, send); err != nil || attempts != 1 {
			t.Fatalf("sent after %s, attempts=%d err=%v", action, attempts, err)
		}
	}
}
