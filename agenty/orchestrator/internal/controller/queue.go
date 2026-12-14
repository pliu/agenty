package controller

import (
	"context"
	"errors"
	"log"
	"slices"
	"sync"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"k8s.io/client-go/util/workqueue"
)

const Concurrency = 4

type Queue struct {
	Slots       chan struct{} // shared across owned shards
	OnSynced    func()
	OnProcessed func(elapsed time.Duration, retry, failed bool)
	shards      []int
	rescan      chan struct{}
	queue       workqueue.TypedRateLimitingInterface[string]
}

func NewQueue(shards []int) *Queue {
	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	return &Queue{queue: q, shards: shards, rescan: make(chan struct{}, 1)}
}

func (a *Queue) Depth() int { return a.queue.Len() }
func (a *Queue) Enqueue(id string) {
	if slices.Contains(a.shards, session.Shard(id)) {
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

func (a *Queue) Run(ctx context.Context, r Reconciler, scan func(context.Context, []int) ([]string, error)) {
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
					select {
					case a.Slots <- struct{}{}:
					case <-ctx.Done():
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
		ids, err := scan(ctx, a.shards)
		if err != nil {
			log.Printf("list active sessions: %v", err)
			timer.Reset(5 * time.Second)
			continue
		}
		for _, id := range ids {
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
	sess, err := r.Sessions.Get(call, id)
	if err == nil && sess.Active() {
		err = r.Reconcile(call, sess)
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
		a.queue.AddRateLimited(id)
		return
	}
	a.queue.Forget(id)
}
