package api

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Slow subscribers resynchronize from a snapshot instead of blocking writers.
type Updates struct {
	mu        sync.Mutex
	listeners map[chan update]struct{}
}

func (u *Updates) subscribe() (<-chan update, func()) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.listeners == nil {
		u.listeners = make(map[chan update]struct{})
	}
	ch := make(chan update, 64)
	u.listeners[ch] = struct{}{}
	return ch, func() {
		u.mu.Lock()
		delete(u.listeners, ch)
		u.mu.Unlock()
	}
}

// Reset forces a fresh session snapshot after the database listener reconnects.
func (u *Updates) Reset() {
	u.mu.Lock()
	defer u.mu.Unlock()
	for ch := range u.listeners {
		delete(u.listeners, ch)
		close(ch)
	}
}

type update struct {
	kind  string
	value any
}

// A single listener serializes changes per API replica. Capture the audience
// before reading so a new subscriber cannot receive a pre-snapshot lookup.
func (u *Updates) Publish(ctx context.Context, svc interface {
	Summary(context.Context, string) (session.Summary, error)
}, id string) {
	u.mu.Lock()
	audience := make([]chan update, 0, len(u.listeners))
	for ch := range u.listeners {
		audience = append(audience, ch)
	}
	u.mu.Unlock()
	if len(audience) == 0 {
		return
	}
	// The browser reconnects with a fresh snapshot after a failed lookup.
	call, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	s, err := svc.Summary(call, id)
	event := update{"session", s}
	if errors.Is(err, session.ErrNotFound) {
		event = update{"removed", id}
		err = nil
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	for _, ch := range audience {
		if _, ok := u.listeners[ch]; !ok {
			continue
		}
		if err != nil {
			delete(u.listeners, ch)
			close(ch)
			continue
		}
		select {
		case ch <- event:
		default:
			delete(u.listeners, ch)
			close(ch)
		}
	}
}
