package main

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/controller"
	"github.com/pliu/agenty/agenty/orchestrator/internal/metrics"
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime/kubernetes"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

type controllerPool struct {
	deleteHistory func(context.Context, string) error
	lifetime      context.Context
	subscriptions chan session.WorkSubscription
	factory       *kubernetes.Factory
	timeout       time.Duration
	store         session.ControllerStore
	verify        func(context.Context, int) error
	client        *worker.Client
	monitor       *metrics.Controller
	current       *[session.ShardCount]atomic.Pointer[controller.Queue]
	slots         chan struct{}
}

// All resources in an assignment share a cancellation boundary. Never reuse
// informer cache entries or delayed work after lease loss.
func (p controllerPool) serve(parent context.Context, shard int, synced func()) error {
	ctx, cancel := context.WithCancel(parent)
	q := controller.NewQueue(shard)
	q.Slots = p.slots
	q.OnProcessed = p.monitor.Reconciled
	q.OnSynced = sync.OnceFunc(synced)
	p.current[shard].Store(q)
	defer p.current[shard].Store(nil)
	defer q.Close()
	var group sync.WaitGroup
	defer group.Wait()
	defer cancel()
	workers, err := p.factory.Runtime(shard, q.Enqueue)
	if err != nil {
		return err
	}
	group.Go(func() { workers.Run(ctx) })
	if !workers.WaitForSync(ctx) {
		return nil
	}
	scoped, err := p.store.Fence(ctx, shard, p.verify)
	if err != nil {
		return err
	}
	sessions := session.NewLifecycle(scoped)
	sessions.OnTransition = p.monitor.Transition
	reconciler := controller.Reconciler{DeleteHistory: p.deleteHistory, Sessions: sessions, Check: scoped.Check, Runtime: workers, StartupTimeout: p.timeout, Sender: p.client}
	// Publish only after the fence and informer are ready. The listener
	// schedules the initial scan once LISTEN has succeeded.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case p.subscriptions <- session.WorkSubscription{Shard: shard, Target: q}:
	}
	defer func() {
		select {
		case p.subscriptions <- session.WorkSubscription{Shard: shard}:
		case <-p.lifetime.Done():
		}
	}()
	q.Run(ctx, reconciler, p.store.ActiveIDs)
	return ctx.Err()
}
