package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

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
	shards := []int{session.Shard(s.ID)}
	valid := func(context.Context, []int) error { return nil }
	old, err := db.Fence(ctx, shards, valid)
	if err != nil {
		t.Fatal(err)
	}
	current, err := peer.Fence(ctx, shards, valid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Fence(ctx, shards, func(context.Context, []int) error { return ErrFenced }); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if err := current.Check(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := api.SetTitle(ctx, s.ID, "fresh", false); err != nil {
		t.Fatal(err)
	}
	fresh, err := old.Get(ctx, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Check(ctx, s.ID); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if ok, err := old.CompareAndSwap(ctx, fresh); ok || !errors.Is(err, ErrFenced) {
		t.Fatal(ok, err)
	}
	if ok, err := old.Delete(ctx, s.ID, fresh.Revision); ok || !errors.Is(err, ErrFenced) {
		t.Fatal(ok, err)
	}
	if ok, err := current.CompareAndSwap(ctx, fresh); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if ok, err := current.Delete(ctx, s.ID, fresh.Revision+1); !ok || err != nil {
		t.Fatal(ok, err)
	}
}

func TestDistributedNotificationsAndFilteredScan(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dsn := testdb.URL(t)
	api, db := testSessions(t, dsn)
	_, peer := testSessions(t, dsn)
	s, err := api.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	shard := session.Shard(s.ID)
	// The shard is stored independently of DB connection and process.
	ids, err := peer.ActiveIDs(ctx, []int{shard})
	if err != nil || len(ids) != 1 || ids[0] != s.ID {
		t.Fatal(ids, err)
	}
	ids, err = peer.ActiveIDs(ctx, []int{(shard + 1) % session.ShardCount})
	if err != nil || len(ids) != 0 {
		t.Fatal(ids, err)
	}
	listen := func(shards []int) chan string {
		events := make(chan string, 128)
		ready := make(chan struct{}, 1)
		done := make(chan error, 1)
		go func() {
			done <- peer.Listen(ctx, shards, func(id string) { events <- id }, func() { ready <- struct{}{} })
		}()
		select {
		case <-ready:
		case err := <-done:
			t.Fatal(err)
		case <-time.After(5 * time.Second):
			t.Fatal("subscription timeout")
		}
		t.Cleanup(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("listener leaked")
			}
		})
		return events
	}
	updates := listen(nil)
	owned := listen([]int{shard})
	expect := func(ch chan string) {
		timeout := time.After(3 * time.Second)
		for {
			select {
			case id := <-ch:
				if id == s.ID {
					return
				}
			case <-timeout:
				t.Fatal("missing change")
			}
		}
	}
	if err := api.Transition(ctx, s, session.StateReady, "", "worker"); err != nil {
		t.Fatal(err)
	}
	expect(updates)
	expect(owned)
	if ok, err := db.AdvanceReport(ctx, s.ID, s.Run.ID, "worker", 1, session.CostUpdate{}); !ok || err != nil {
		t.Fatal(ok, err)
	}
	expect(updates)
	select {
	case id := <-owned:
		if id == s.ID {
			t.Fatal("cost update triggered reconciliation")
		}
	case <-time.After(50 * time.Millisecond):
	}
}
