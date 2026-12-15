package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
)

func TestFenceBlocksEvenFreshReadsByPreviousOwner(t *testing.T) {
	ctx := t.Context()
	dsn := testdb.URL(t)
	api, db := testSessions(t, dsn)
	_, peer := testSessions(t, dsn)
	s, err := api.Create(ctx, session.Options{Provider: "claude", Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	shard := session.Shard(s.ID)
	valid := func(context.Context, int) error { return nil }
	old, err := db.Fence(ctx, shard, valid)
	if err != nil {
		t.Fatal(err)
	}
	current, err := peer.Fence(ctx, shard, valid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Fence(ctx, shard, func(context.Context, int) error { return ErrFenced }); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if err := current.Check(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := api.SetTitle(ctx, s.ID, "fresh", false); err != nil {
		t.Fatal(err)
	}
	fresh, err := old.GetForReconcile(ctx, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Check(ctx, s.ID); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if ok, err := old.SaveObservation(ctx, fresh, session.Observation{}); ok || !errors.Is(err, ErrFenced) {
		t.Fatal(ok, err)
	}
	if ok, err := old.Delete(ctx, s.ID, fresh.Revision); ok || !errors.Is(err, ErrFenced) {
		t.Fatal(ok, err)
	}
	if ok, err := current.SaveObservation(ctx, fresh, session.Observation{}); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if ok, err := current.Delete(ctx, s.ID, fresh.Revision+1); !ok || err != nil {
		t.Fatal(ok, err)
	}
}

func TestShardAssignmentAndFencesSurviveReopen(t *testing.T) {
	ctx := t.Context()
	dsn := testdb.URL(t)
	svc, _ := testSessions(t, dsn)
	s, err := svc.Create(ctx, session.Options{Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	_, reopened := testSessions(t, dsn)
	var count int
	if err := reopened.db.QueryRowContext(ctx, "SELECT count(*) FROM shard_fences").Scan(&count); err != nil || count != session.ShardCount {
		t.Fatal(count, err)
	}
	var shard int
	if err = reopened.db.QueryRowContext(ctx, "SELECT shard_id FROM sessions WHERE id=$1", s.ID).Scan(&shard); err != nil || shard != session.Shard(s.ID) {
		t.Fatal(shard, err)
	}
}
