package api

import (
	"context"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

var viewer = profile.Principal{Issuer: "issuer", Subject: "a"}

type summaryCounter struct {
	removed bool
	session.SessionStore
	reads int
	fail  int
}

func (s *summaryCounter) Summary(ctx context.Context, id string) (session.Summary, error) {
	s.reads++
	if s.reads <= s.fail {
		return session.Summary{}, context.DeadlineExceeded
	}
	if s.removed {
		return session.Summary{}, session.ErrNotFound
	}
	return session.Summary{ID: id, Access: session.Access{Binding: session.Binding{Issuer: "issuer", Subject: "a", Profile: "test", Identity: "delegated"}, Mode: session.ModeInteractive, Policy: session.PolicyAsk}}, nil
}

func TestUpdatesFetchOncePerChange(t *testing.T) {
	updates := Updates{}
	store := &summaryCounter{}
	svc := session.New(store)
	updates.Publish(t.Context(), svc, "idle")
	first, closeFirst := updates.subscribe(viewer)
	defer closeFirst()
	second, closeSecond := updates.subscribe(viewer)
	defer closeSecond()
	updates.Publish(t.Context(), svc, "shared")
	if store.reads != 1 || len(first) != 1 || len(second) != 1 || <-first != <-second {
		t.Fatal(store.reads)
	}
	updates.Reset()
	if _, ok := <-first; ok {
		t.Fatal("subscriber survived reset")
	}
}

func TestFailedSummaryForcesFreshSnapshot(t *testing.T) {
	updates := Updates{}
	store := &summaryCounter{fail: 1}
	ch, unsubscribe := updates.subscribe(viewer)
	defer unsubscribe()
	updates.Publish(t.Context(), store, "failed")
	if store.reads != 1 {
		t.Fatalf("expected one lookup, got %d", store.reads)
	}
	select {
	case _, open := <-ch:
		if open {
			t.Fatal("published a failed lookup")
		}
	default:
		t.Fatal("stream still open after failed lookup")
	}
	next, closeNext := updates.subscribe(viewer)
	defer closeNext()
	updates.Publish(t.Context(), store, "next")
	if len(next) != 1 || (<-next).value.(session.Summary).ID != "next" {
		t.Fatal("lost update after reconnect")
	}
}

func TestUpdatesFilterBeforeQueueing(t *testing.T) {
	var u Updates
	store := &summaryCounter{}
	for _, user := range []profile.Principal{{Issuer: "issuer", Subject: "b"}, {Issuer: "other", Subject: "a"}} {
		ch, closeSub := u.subscribe(user)
		u.snapshot(ch, nil)
		for range 65 {
			u.Publish(t.Context(), store, "foreign")
		}
		select {
		case <-ch:
			t.Fatal("unrelated changes reached or closed the queue")
		default:
		}
		closeSub()
	}
}

func TestRemovalDuringSnapshot(t *testing.T) {
	var u Updates
	ch, unsubscribe := u.subscribe(viewer)
	defer unsubscribe()
	store := &summaryCounter{removed: true}
	u.Publish(t.Context(), store, "mine")
	u.Publish(t.Context(), store, "other")
	u.snapshot(ch, []session.Summary{{ID: "mine"}})
	if len(ch) != 1 || <-ch != (update{"removed", "mine"}) {
		t.Fatal("incorrect removals")
	}
}
