package coordinator

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
)

func TestSessionCreationIsIdempotentAcrossRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sessions.sqlite3")
	s, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	const calls = 6
	type result struct {
		session Session
		err     error
	}
	results := make(chan result, calls)
	var group sync.WaitGroup
	for range calls {
		group.Go(func() {
			session, err := s.create(ctx, "codex", "", "duplicate")
			results <- result{session, err}
		})
	}
	group.Wait()
	close(results)

	var id string
	for item := range results {
		if item.err != nil {
			t.Fatal(item.err)
		}
		if id != "" && id != item.session.ID {
			t.Fatalf("duplicate request created a second session: %s", item.session.ID)
		}
		id = item.session.ID
	}
	if err := s.db.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()

	session, err := s.create(ctx, "codex", "", "duplicate")
	if err != nil || session.ID != id {
		t.Fatalf("session was not restored: %+v, %v", session, err)
	}
	if _, err := s.create(ctx, "claude", "", "duplicate"); !errors.Is(err, errIdempotencyConflict) {
		t.Fatalf("expected an idempotency conflict, got %v", err)
	}
}

func TestStopWinsOverStalePodUpdate(t *testing.T) {
	ctx := context.Background()
	s, err := openStore(filepath.Join(t.TempDir(), "sessions.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()

	session, err := s.create(ctx, "claude", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.stop(ctx, session.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.transition(ctx, session, ready, "", "pod-uid"); err != nil {
		t.Fatal(err)
	}
	actual, err := s.get(ctx, session.ID)
	if err != nil || actual.State != stopping {
		t.Fatalf("stale update resurrected a stopping session: %+v, %v", actual, err)
	}
}
