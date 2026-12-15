package postgres

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
)

func testSessions(t *testing.T, dsn string) (*testdb.Services, *Store) {
	t.Helper()
	db, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return testdb.Both(db, db), db
}

func TestSessionCreationIsIdempotentAcrossRestart(t *testing.T) {
	ctx := context.Background()
	dsn := testdb.URL(t)
	s, db := testSessions(t, dsn)
	const calls = 6
	type result struct {
		sess session.Session
		err  error
	}
	results := make(chan result, calls)
	var group sync.WaitGroup
	for range calls {
		group.Go(func() {
			sess, err := s.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeInteractive}, "duplicate")
			results <- result{sess, err}
		})
	}
	group.Wait()
	close(results)

	var id string
	for item := range results {
		if item.err != nil {
			t.Fatal(item.err)
		}
		if id != "" && id != item.sess.ID {
			t.Fatalf("duplicate request created a second session: %s", item.sess.ID)
		}
		id = item.sess.ID
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	s, _ = testSessions(t, dsn)

	sess, err := s.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeInteractive}, "duplicate")
	if err != nil || sess.ID != id {
		t.Fatalf("session was not restored: %+v, %v", sess, err)
	}
	if _, err := s.Create(ctx, session.Options{Provider: "claude", Mode: session.ModeInteractive}, "duplicate"); !errors.Is(err, session.ErrIdempotencyConflict) {
		t.Fatalf("expected an idempotency conflict, got %v", err)
	}
}

func TestConcurrentSubmissionsAndStop(t *testing.T) {
	ctx := context.Background()
	s, _ := testSessions(t, testdb.URL(t))
	sess, err := s.Create(ctx, session.Options{Provider: "claude", Mode: session.ModeOneShot, Policy: session.PolicyAsk}, "")
	if err != nil {
		t.Fatal(err)
	}
	var group sync.WaitGroup
	for range 10 {
		group.Go(func() {
			if _, err := s.Submit(ctx, sess.ID, "same", "task"); err != nil {
				t.Error(err)
			}
		})
	}
	group.Wait()
	if runs, err := s.Runs(ctx, sess.ID); err != nil || len(runs) != 1 {
		t.Fatal("duplicate run")
	}
	if _, err := s.Submit(ctx, sess.ID, "next", "task"); !errors.Is(err, session.ErrBusy) {
		t.Fatal(err)
	}
	cancelled, err := s.Stop(ctx, sess.ID)
	if err != nil || cancelled.Run.Status != "cancelled" || cancelled.Run.Pending != "" || cancelled.Policy != session.PolicyAsk {
		t.Fatalf("stop: %+v %v", cancelled, err)
	}
}
