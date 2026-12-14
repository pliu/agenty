package coordination

import (
	"context"
	"errors"
	"log"
	"slices"
	"sync/atomic"
	"time"
)

type assignment struct {
	cancel   context.CancelFunc
	deadline *time.Timer
	done     chan struct{}
	synced   atomic.Bool
}

type assignments struct {
	active  map[int]*assignment
	changed chan struct{}
	serve   Serve
	startup time.Duration
}

func newAssignments(serve Serve, startup time.Duration) *assignments {
	return &assignments{active: make(map[int]*assignment), changed: make(chan struct{}, 1), serve: serve, startup: startup}
}

func (g *assignments) notify() {
	select {
	case g.changed <- struct{}{}:
	default:
	}
}

func (g *assignments) start(ctx context.Context, shard int) *assignment {
	active, cancel := context.WithCancel(ctx)
	a := &assignment{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer g.notify()
		defer close(a.done)
		limit := time.AfterFunc(g.startup, cancel)
		defer limit.Stop()
		err := g.serve(active, shard, func() {
			if limit.Stop() && active.Err() == nil {
				a.synced.Store(true)
				g.notify()
			}
		})
		if err != nil && !errors.Is(err, context.Canceled) && ctx.Err() == nil {
			log.Printf("shard %d stopped: %v", shard, err)
		}
	}()
	return a
}

func (g *assignments) synced(shards []int) bool {
	for _, i := range shards {
		if a := g.active[i]; a == nil || !a.synced.Load() {
			return false
		}
	}
	return true
}

func (g *assignments) update(ctx context.Context, shards []int, deadline time.Time) {
	// Cancel all lost shards first so one slow drain cannot extend another lease.
	var draining []*assignment
	for i, a := range g.active {
		renewed := a.deadline.Stop()
		if !renewed || !slices.Contains(shards, i) {
			a.cancel()
			draining = append(draining, a)
			delete(g.active, i)
		} else {
			a.deadline = time.AfterFunc(time.Until(deadline), a.cancel)
		}
	}
	for _, a := range draining {
		<-a.done
	}
	for _, i := range shards {
		if g.active[i] != nil || ctx.Err() != nil || !time.Now().Before(deadline) {
			continue
		}
		a := g.start(ctx, i)
		a.deadline = time.AfterFunc(time.Until(deadline), a.cancel)
		g.active[i] = a
	}
}

func (g *assignments) stop() { g.update(context.Background(), nil, time.Time{}) }

// Report failed assignments individually. Keep healthy siblings running
// until the next normal renewal. No failed queue is ever reused.
func (g *assignments) wait(ctx context.Context, tick <-chan time.Time, ready func(bool), failed func(int)) {
	healthy := true
	for {
		all := healthy
		for id, a := range g.active {
			select {
			case <-a.done:
				a.deadline.Stop()
				a.cancel()
				delete(g.active, id)
				failed(id)
				healthy, all = false, false
				continue
			default:
			}
			all = all && a.synced.Load()
		}
		ready(all)
		select {
		case <-ctx.Done():
			return
		case <-tick:
			return
		case <-g.changed:
		}
	}
}
