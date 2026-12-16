package api

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"

	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
	"github.com/pliu/agenty/agenty/orchestrator/internal/history"
	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	"github.com/pliu/agenty/agenty/orchestrator/internal/provider"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/ui"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

type App struct {
	History   history.Store
	Auth      *auth.Server
	Profiles  *profile.Catalog
	Sessions  *session.Service
	Providers []provider.Info
	Ready     func() bool
	Shutdown  context.Context
	Worker    *worker.Client
	Updates   *Updates
}

func (a *App) Handler() http.Handler {
	router := http.NewServeMux()
	router.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	router.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if a.Ready != nil && !a.Ready() || a.Profiles.Current() == nil {
			http.Error(w, "Waiting for session updates and profiles", http.StatusServiceUnavailable)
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
		catalog := a.Profiles.Current()
		if catalog == nil {
			http.Error(w, "Waiting for agent profiles", 503)
			return
		}
		profiles := catalog.Allowed(principal(user))
		jsonResponse(w, 200, map[string]any{"name": user.Name, "account": fmt.Sprintf("%x", sha256.Sum256([]byte(user.Issuer+"\x00"+user.Subject))), "profiles": profiles})
	})
	router.HandleFunc("GET /api/providers", func(w http.ResponseWriter, _ *http.Request) {
		jsonResponse(w, http.StatusOK, a.Providers)
	})
	router.HandleFunc("GET /api/sessions", a.list)
	router.HandleFunc("GET /api/sessions/events", a.stream(a.sessionEvents))
	router.HandleFunc("POST /api/sessions", a.create)
	a.sessionRoutes(router, allowed)
	return router
}

// The binding never changes, so read-only handlers can use the authorized
// projection directly. Mutations still reload state for revision checks.
func (a *App) sessionRoutes(router *http.ServeMux, allowed accessCheck) {
	summary := func(next func(http.ResponseWriter, *http.Request, session.Summary)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			s, err := a.Sessions.Summary(r.Context(), r.PathValue("id"))
			if err == nil && !allowed(r, s.Access) {
				err = session.ErrNotFound
			}
			if err != nil {
				requestError(w, err)
				return
			}
			next(w, r, s)
		}
	}
	register := func(pattern string, next http.HandlerFunc) {
		router.HandleFunc(pattern, summary(func(w http.ResponseWriter, r *http.Request, _ session.Summary) { next(w, r) }))
	}
	router.HandleFunc("GET /api/sessions/{id}", summary(func(w http.ResponseWriter, _ *http.Request, s session.Summary) {
		jsonResponse(w, http.StatusOK, s)
	}))
	register("POST /api/sessions/{id}/runs", a.submit)
	register("GET /api/sessions/{id}/runs", a.runs)
	register("POST /api/sessions/{id}/delete", a.delete)
	register("POST /api/sessions/{id}/stop", a.stop)
	register("POST /api/sessions/{id}/start", a.start)
	register("PATCH /api/sessions/{id}", a.rename)
	const base = "/api/sessions/{id}"
	router.HandleFunc("GET "+base+"/events", a.stream(a.proxy("/events", session.Live, allowed)))
	router.HandleFunc("GET "+base+"/messages", a.messages(allowed))
	router.HandleFunc("POST "+base+"/messages", a.proxy("/messages", session.Prompt, allowed))
	router.HandleFunc("GET "+base+"/requests", a.proxy("/requests", session.Live, allowed))
	router.HandleFunc("POST "+base+"/requests/{request}", a.proxy("/requests", session.Live, allowed))
	router.HandleFunc("POST "+base+"/interrupt", a.proxy("/interrupt", session.Live, allowed))
}

func (a *App) stream(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		if a.Shutdown != nil {
			defer context.AfterFunc(a.Shutdown, cancel)()
		}
		if a.Auth != nil {
			a.Auth.WatchLogin(ctx, cancel)
		}
		next(w, r.WithContext(ctx))
	}
}
