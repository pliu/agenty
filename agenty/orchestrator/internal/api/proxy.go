package api

import (
	"errors"
	"net/http"
	"strings"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

func (a *App) proxy(path string, op session.Operation, allowed accessCheck) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		route, err := a.authorizedRoute(r, allowed)
		if err != nil {
			requestError(w, err)
			return
		}
		endpoint, err := route.Endpoint(op)
		if err != nil {
			status := http.StatusConflict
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
