package api

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Slow subscribers resynchronize from a snapshot instead of blocking writers.
type Updates struct {
	mu        sync.Mutex
	listeners map[chan update]*subscriber
}

type subscriber struct {
	user  profile.Principal
	known map[string]bool
	// Deletions have no owner. During snapshot loading we cannot tell yet
	// whether a deleted row was visible when the query ran.
	pendingDeletes map[string]bool
}

func (u *Updates) subscribe(user profile.Principal) (chan update, func()) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.listeners == nil {
		u.listeners = make(map[chan update]*subscriber)
	}
	ch := make(chan update, 64)
	u.listeners[ch] = &subscriber{user: user, known: make(map[string]bool), pendingDeletes: make(map[string]bool)}
	return ch, func() {
		u.mu.Lock()
		delete(u.listeners, ch)
		u.mu.Unlock()
	}
}

func (u *Updates) snapshot(ch chan update, items []session.Summary) {
	u.mu.Lock()
	defer u.mu.Unlock()
	sub := u.listeners[ch]
	if sub == nil {
		return
	}
	for _, item := range items {
		sub.known[item.ID] = true
	}
	for id := range sub.pendingDeletes {
		if sub.known[id] {
			delete(sub.known, id)
			if !u.enqueue(ch, update{"removed", id}) {
				return
			}
		}
	}
	sub.pendingDeletes = nil
}

// Called with u.mu held. A full queue forces a new snapshot.
func (u *Updates) enqueue(ch chan update, event update) bool {
	select {
	case ch <- event:
		return true
	default:
		delete(u.listeners, ch)
		close(ch)
		return false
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
	removed := errors.Is(err, session.ErrNotFound)
	u.mu.Lock()
	defer u.mu.Unlock()
	for _, ch := range audience {
		sub := u.listeners[ch]
		if sub == nil {
			continue
		}
		switch {
		case removed:
			if sub.pendingDeletes != nil {
				sub.pendingDeletes[id] = true
			} else if sub.known[id] {
				delete(sub.known, id)
				u.enqueue(ch, update{"removed", id})
			}
		case err != nil:
			// The missed change could be a new session for any subscriber.
			delete(u.listeners, ch)
			close(ch)
		case profile.Visible(sub.user, s.Access):
			sub.known[id] = true
			u.enqueue(ch, update{"session", s})
		}
	}
}
