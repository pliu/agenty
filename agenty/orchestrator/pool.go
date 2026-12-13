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
	config  kubernetes.Config
	timeout time.Duration
	store   session.ControllerStore
	verify  func(context.Context, []int) error
	client  *worker.Client
	monitor *metrics.Metrics
	current *atomic.Pointer[controller.Queue]
}

// All resources in an assignment share a cancellation boundary. Never reuse
// informer cache entries or delayed work after lease loss.
func (p controllerPool) serve(parent context.Context, shards []int, synced func()) error {
	ctx, cancel := context.WithCancel(parent)
	q := controller.NewQueue(shards)
	q.OnProcessed = p.monitor.Reconciled
	q.OnSynced = sync.OnceFunc(synced)
	p.current.Store(q)
	defer p.current.Store(nil)
	defer q.Close()
	var group sync.WaitGroup
	defer group.Wait()
	defer cancel()
	workers, err := kubernetes.New(p.config, shards, q.Enqueue)
	if err != nil {
		return err
	}
	group.Go(func() { workers.Run(ctx) })
	if !workers.WaitForSync(ctx) {
		return nil
	}
	scoped, err := p.store.Fence(ctx, shards, p.verify)
	if err != nil {
		return err
	}
	sessions := session.New(p.monitor.Instrument(scoped))
	sessions.OnTransition = p.monitor.Transition
	reconciler := controller.Reconciler{Sessions: sessions, Check: scoped.Check, Runtime: workers, StartupTimeout: p.timeout, Sender: p.client}
	group.Go(func() { q.Run(ctx, reconciler, p.store.ActiveIDs) })
	return p.store.Listen(ctx, shards, q.Enqueue, func(connected bool) {
		if connected {
			q.Rescan()
		}
	})
}
