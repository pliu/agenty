package api

import (
	"context"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

type summaryCounter struct {
	session.SessionStore
	reads int
	fail  int
}

func (s *summaryCounter) Summary(ctx context.Context, id string) (session.Summary, error) {
	s.reads++
	if s.reads <= s.fail {
		return session.Summary{}, context.DeadlineExceeded
	}
	return session.Summary{ID: id}, nil
}

func TestUpdatesFetchOncePerChange(t *testing.T) {
	updates := Updates{}
	store := &summaryCounter{}
	svc := session.New(store)
	updates.Publish(t.Context(), svc, "idle")
	first, closeFirst := updates.subscribe()
	defer closeFirst()
	second, closeSecond := updates.subscribe()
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
	ch, unsubscribe := updates.subscribe()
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
	next, closeNext := updates.subscribe()
	defer closeNext()
	updates.Publish(t.Context(), store, "next")
	if len(next) != 1 || (<-next).value.(session.Summary).ID != "next" {
		t.Fatal("lost update after reconnect")
	}
}
