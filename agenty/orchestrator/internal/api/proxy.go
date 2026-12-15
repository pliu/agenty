package api

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

func (a *App) proxy(path string, op session.Operation, allowed accessCheck) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		route, err := a.Sessions.Route(r.Context(), r.PathValue("id"))
		if err == nil && !allowed(r, route.Access) {
			err = session.ErrNotFound
		}
		if err != nil {
			requestError(w, err)
			return
		}
		endpoint, err := route.Endpoint(op, time.Now())
		if err != nil {
			status := http.StatusConflict
			if errors.Is(err, session.ErrReaderPending) {
				w.Header().Set("Retry-After", "1")
				status = http.StatusServiceUnavailable
			}
			if errors.Is(err, session.ErrUnavailable) {
				status = http.StatusServiceUnavailable
			}
			http.Error(w, err.Error(), status)
			return
		}
		target := path
		if request := r.PathValue("request"); request != "" {
			if request == "." || request == ".." || strings.ContainsAny(request, "/\\") {
				http.Error(w, "Invalid request ID", http.StatusBadRequest)
				return
			}
			target = "/requests/" + request
		}
		limit, message := int64(64*1024), "Worker request exceeds 64 KiB"
		var runID string
		if op == session.Prompt {
			limit, message = worker.MaxPromptBytes, worker.ErrPromptTooLarge.Error()
			runID = r.Header.Get("Agenty-Run-ID")
		}
		if r.ContentLength > limit {
			http.Error(w, message, http.StatusRequestEntityTooLarge)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, limit)
		a.Worker.Proxy(w, r, endpoint, target, runID)
	}
}
