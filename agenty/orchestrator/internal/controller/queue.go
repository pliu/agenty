package controller

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"k8s.io/client-go/util/workqueue"
)

type Queue struct {
	OnProcessed func(elapsed time.Duration, retry, failed bool)
	queue       workqueue.TypedRateLimitingInterface[string]
}

func NewQueue() *Queue {
	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	return &Queue{queue: q}
}

func (a *Queue) Depth() int        { return a.queue.Len() }
func (a *Queue) Enqueue(id string) { a.queue.Add(id) }
func (a *Queue) Close()            { a.queue.ShutDown() }

func (a *Queue) Run(ctx context.Context, r Reconciler) {
	r.RetryAfter = a.queue.AddAfter
	var group sync.WaitGroup
	defer group.Wait()
	defer a.Close()
	for range 4 {
		group.Go(func() {
			for {
				id, shutdown := a.queue.Get()
				if shutdown {
					return
				}
				a.process(ctx, &r, id)
			}
		})
	}
	// Recover work after a restart, then periodically repair missed events.
	for {
		active, err := r.Sessions.List(ctx, session.StateStarting, session.StateRecovering, session.StateReady, session.StateStopping, session.StateDeleting)
		delay := time.Minute
		if err != nil {
			log.Printf("list active sessions: %v", err)
			delay = 5 * time.Second
		}
		for _, sess := range active {
			a.queue.Add(sess.ID)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (a *Queue) process(ctx context.Context, r *Reconciler, id string) {
	defer a.queue.Done(id)
	start, retry := time.Now(), a.queue.NumRequeues(id) > 0
	call, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	sess, err := r.Sessions.Get(call, id)
	if err == nil {
		switch sess.State {
		case session.StateStarting, session.StateRecovering, session.StateStopping, session.StateDeleting, session.StateReady:
			err = r.Reconcile(call, sess)
			// Check deadlines and asynchronous volume deletion even without worker events.
			if err == nil && (sess.State != session.StateReady || sess.Run.Pending != "") {
				a.queue.AddAfter(id, 2*time.Second)
			}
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
