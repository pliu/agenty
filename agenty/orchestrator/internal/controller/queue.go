package controller

import (
	"context"
	"errors"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"k8s.io/client-go/util/workqueue"
)

const Concurrency = 4

type Queue struct {
	Slots       chan struct{} // shared across owned shards
	OnSynced    func()
	OnProcessed func(elapsed time.Duration, retry, failed bool)
	shard       int
	live        sync.Map // IDs requiring a live check on the next scan
	waiting     atomic.Int64
	rescan      chan struct{}
	queue       workqueue.TypedRateLimitingInterface[string]
}

func NewQueue(shard int) *Queue {
	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	return &Queue{queue: q, shard: shard, rescan: make(chan struct{}, 1)}
}

func (a *Queue) Depth() int { return a.queue.Len() + int(a.waiting.Load()) }
func (a *Queue) Enqueue(id string) {
	if a.shard == session.Shard(id) {
		a.queue.Add(id)
	}
}

func (a *Queue) Rescan() {
	select {
	case a.rescan <- struct{}{}:
	default:
	}
}
func (a *Queue) Close() { a.queue.ShutDown() }

func (a *Queue) Run(ctx context.Context, r Reconciler, scan func(context.Context, int) ([]string, error)) {
	r.RetryAfter = a.queue.AddAfter
	var group sync.WaitGroup
	defer group.Wait()
	defer a.Close()
	for range Concurrency {
		group.Go(func() {
			for ctx.Err() == nil {
				id, shutdown := a.queue.Get()
				if shutdown {
					return
				}
				if a.Slots != nil {
					a.waiting.Add(1)
					select {
					case a.Slots <- struct{}{}:
						a.waiting.Add(-1)
					case <-ctx.Done():
						a.waiting.Add(-1)
						a.queue.Done(id)
						return
					}
				}
				a.process(ctx, &r, id)
				if a.Slots != nil {
					<-a.Slots
				}
			}
		})
	}
	// The listener requests the first scan as soon as LISTEN is active.
	timer := time.NewTimer(time.Minute)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-a.rescan:
		case <-timer.C:
		}
		ids, err := scan(ctx, a.shard)
		if err != nil {
			log.Printf("list active sessions: %v", err)
			timer.Reset(5 * time.Second)
			continue
		}
		for _, id := range ids {
			a.live.Store(id, true)
			a.Enqueue(id)
		}
		if a.OnSynced != nil {
			a.OnSynced()
		}
		timer.Reset(time.Minute)
	}
}

func (a *Queue) process(ctx context.Context, r *Reconciler, id string) {
	defer a.queue.Done(id)
	start, retry := time.Now(), a.queue.NumRequeues(id) > 0
	call, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, live := a.live.LoadAndDelete(id)
	sess, err := r.Sessions.Get(call, id)
	if err == nil && sess.Active() {
		err = r.reconcile(call, sess, live)
		// Check deadlines and asynchronous volume deletion even without worker events.
		if err == nil && (sess.State != session.StateReady || sess.Run.Pending != "") {
			a.queue.AddAfter(id, 2*time.Second)
		}
	}
	failed := err != nil && !errors.Is(err, session.ErrNotFound) && ctx.Err() == nil
	if a.OnProcessed != nil {
		a.OnProcessed(time.Since(start), retry, failed)
	}
	if failed {
		log.Printf("reconcile session %s: %v", id, err)
		if live {
			a.live.Store(id, true)
		}
		a.queue.AddRateLimited(id)
		return
	}
	a.queue.Forget(id)
}
