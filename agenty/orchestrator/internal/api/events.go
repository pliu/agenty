package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
)

func (a *App) sessionEvents(w http.ResponseWriter, r *http.Request) {
	user := principal(auth.Current(r))
	updates, unsubscribe := a.Updates.subscribe(user)
	defer unsubscribe()
	profiles := a.Profiles.Current()
	if profiles == nil || a.Ready != nil && !a.Ready() {
		http.Error(w, "Session updates temporarily unavailable", http.StatusServiceUnavailable)
		return
	}
	items, err := a.visible(r)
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
	a.Updates.snapshot(updates, items)
	if !send("snapshot", items) || !send("profiles", profiles.Allowed(user)) {
		return
	}
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-profiles.Changed():
			profiles = a.Profiles.Current()
			if !send("profiles", profiles.Allowed(user)) {
				return
			}
		case <-ticker.C:
			if _, err := fmt.Fprint(w, ": heartbeat\n\n"); err != nil || controller.Flush() != nil {
				return
			}
		case event, ok := <-updates:
			if !ok {
				return
			}
			if !send(event.kind, event.value) {
				return
			}
		}
	}
}
