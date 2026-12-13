package api

import (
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
	listeners map[chan string]struct{}
}

func (u *Updates) subscribe() (<-chan string, func()) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.listeners == nil {
		u.listeners = make(map[chan string]struct{})
	}
	ch := make(chan string, 64)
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

func (u *Updates) Publish(id string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	for ch := range u.listeners {
		select {
		case ch <- id:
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
	if !send("snapshot", sessionSnapshot(items)) {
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
		case id, ok := <-updates:
			if !ok {
				return
			}
			sess, err := a.Sessions.Get(r.Context(), id)
			if errors.Is(err, session.ErrNotFound) {
				if !send("removed", id) {
					return
				}
			} else if err != nil || !send("session", sessionForAPI(sess)) {
				return
			}
		}
	}
}
