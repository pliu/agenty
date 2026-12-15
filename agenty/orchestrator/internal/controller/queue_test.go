package controller

import (
	"context"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func TestQueueDepthIncludesSlotWaiters(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	q := NewQueue(session.Shard("s"))
	q.Slots = make(chan struct{})
	done := make(chan struct{})
	go func() { defer close(done); q.Run(ctx, Reconciler{}, nil) }()
	q.Enqueue("s")
	deadline := time.Now().Add(time.Second)
	for q.waiting.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if q.waiting.Load() != 1 || q.Depth() != 1 {
		t.Fatal("missing waiter", q.Depth())
	}
	cancel()
	<-done
	if q.Depth() != 0 {
		t.Fatal("leaked waiter")
	}
}
