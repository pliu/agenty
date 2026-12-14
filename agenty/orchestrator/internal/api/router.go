package api

import (
	"net/http"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/ui"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

type App struct {
	Sessions *session.Service
	Runtime  runtime.Directory
	Worker   *worker.Client
	Updates  *Updates
}

func (a *App) Handler() http.Handler {
	router := http.NewServeMux()
	router.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	router.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !a.Runtime.Ready() {
			http.Error(w, "Waiting for worker runtime", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	router.HandleFunc("GET /agenty", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/agenty/", http.StatusPermanentRedirect)
	})
	assets := http.StripPrefix("/agenty", http.FileServer(http.FS(ui.Files)))
	router.HandleFunc("GET /agenty/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		assets.ServeHTTP(w, r)
	})
	router.HandleFunc("GET /api/providers", func(w http.ResponseWriter, _ *http.Request) {
		jsonResponse(w, http.StatusOK, a.Runtime.Providers())
	})
	router.HandleFunc("GET /api/sessions", a.list)
	router.HandleFunc("GET /api/sessions/events", a.sessionEvents)
	router.HandleFunc("POST /api/sessions/{id}/runs", a.submit)
	router.HandleFunc("POST /api/sessions/{id}/history", a.history)
	router.HandleFunc("GET /api/sessions/{id}/runs", a.runs)
	router.HandleFunc("POST /api/sessions", a.create)
	router.HandleFunc("GET /api/sessions/{id}", a.get)
	router.HandleFunc("POST /api/sessions/{id}/delete", a.delete)
	router.HandleFunc("POST /api/sessions/{id}/stop", a.stop)
	router.HandleFunc("POST /api/sessions/{id}/start", a.start)
	router.HandleFunc("PATCH /api/sessions/{id}", a.rename)
	for _, route := range []struct{ method, path string }{
		{"GET", "/events"}, {"GET", "/messages"}, {"POST", "/messages"},
		{"GET", "/requests"}, {"POST", "/requests/{request}"}, {"POST", "/interrupt"},
	} {
		router.HandleFunc(route.method+" /api/sessions/{id}"+route.path, a.proxy(route.path))
	}
	return router
}
