package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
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
func (u *Updates) Publish(ctx context.Context, svc *session.Service, id string) {
	u.mu.Lock()
	audience := make([]chan update, 0, len(u.listeners))
	for ch := range u.listeners {
		audience = append(audience, ch)
	}
	u.mu.Unlock()
	if len(audience) == 0 {
		return
	}
	call, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	s, err := svc.Summary(call, id)
	event := update{"session", s}
	if errors.Is(err, session.ErrNotFound) {
		event = update{"removed", id}
	} else if err != nil {
		u.Reset()
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	for _, ch := range audience {
		if _, ok := u.listeners[ch]; !ok {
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

func (a *App) sessionEvents(w http.ResponseWriter, r *http.Request) {
	updates, unsubscribe := a.Updates.subscribe()
	defer unsubscribe()
	items, err := a.Sessions.List(r.Context())
	if err != nil {
		requestError(w, err)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	controller := http.NewResponseController(w)
	send := func(event string, value any) bool {
		data, err := json.Marshal(value)
		if err != nil {
			return false
		}
		if _, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, data); err != nil {
			return false
		}
		return controller.Flush() == nil
	}
	if !send("snapshot", items) {
		return
	}
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			if _, err := fmt.Fprint(w, ": heartbeat\n\n"); err != nil || controller.Flush() != nil {
				return
			}
		case event, ok := <-updates:
			if !ok || !send(event.kind, event.value) {
				return
			}
		}
	}
}
