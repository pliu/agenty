package api

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"strings"

	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/ui"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

type App struct {
	Auth     *auth.Server
	Profiles *profile.Catalog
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
		if !a.Runtime.Ready() || a.Profiles.Current() == nil {
			http.Error(w, "Waiting for worker runtime and profiles", http.StatusServiceUnavailable)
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
		w.Header().Set("Content-Security-Policy", "default-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		assets.ServeHTTP(w, r)
	})
	if a.Auth != nil {
		a.Auth.Routes(router)
		router.Handle("/api/", a.Auth.Require(a.private()))
	}
	return router
}

func (a *App) private() http.Handler {
	router := http.NewServeMux()
	router.HandleFunc("GET /api/me", func(w http.ResponseWriter, r *http.Request) {
		user := auth.Current(r)
		profiles := currentProfiles(r).Allowed(user)
		jsonResponse(w, 200, map[string]any{"name": user.Name, "account": fmt.Sprintf("%x", sha256.Sum256([]byte(user.Issuer+"\x00"+user.Subject))), "profiles": profiles})
	})
	router.HandleFunc("GET /api/providers", func(w http.ResponseWriter, _ *http.Request) {
		jsonResponse(w, http.StatusOK, a.Runtime.Providers())
	})
	router.HandleFunc("GET /api/sessions", a.list)
	router.HandleFunc("GET /api/sessions/events", a.sessionEvents)
	router.HandleFunc("POST /api/sessions", a.create)
	protected := a.authorize(a.endpoints())
	router.Handle("/api/sessions/{id}", protected)
	router.Handle("/api/sessions/{id}/{rest...}", protected)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		snapshot := a.Profiles.Current()
		if snapshot == nil {
			http.Error(w, "Agent profiles temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		ctx := context.WithValue(r.Context(), profilesKey{}, snapshot)
		// A reconnect rechecks access and sends fresh sessions and profiles.
		if strings.HasSuffix(r.URL.Path, "/events") {
			stream, cancel := context.WithCancel(ctx)
			defer cancel()
			defer context.AfterFunc(snapshot.Lifetime(), cancel)()
			ctx = stream
		}
		router.ServeHTTP(w, r.WithContext(ctx))
	})
}

type profilesKey struct{}

func currentProfiles(r *http.Request) *profile.Snapshot {
	return r.Context().Value(profilesKey{}).(*profile.Snapshot)
}

// Every operation below a session ID, including the worker proxy, must pass
// this check. Bindings are immutable and session IDs are never reused.
func (a *App) authorize(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s, err := a.Sessions.Summary(r.Context(), r.PathValue("id"))
		if err != nil {
			requestError(w, err)
			return
		}
		if !currentProfiles(r).Visible(auth.Current(r), s) {
			requestError(w, session.ErrNotFound)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *App) endpoints() http.Handler {
	router := http.NewServeMux()
	router.HandleFunc("POST /api/sessions/{id}/runs", a.submit)
	router.HandleFunc("POST /api/sessions/{id}/history", a.history)
	router.HandleFunc("GET /api/sessions/{id}/runs", a.runs)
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
