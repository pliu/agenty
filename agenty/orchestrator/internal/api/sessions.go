package api

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"slices"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func jsonResponse(w http.ResponseWriter, status int, result any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(result); err != nil {
		log.Printf("write JSON response: %v", err)
	}
}

func requestError(w http.ResponseWriter, err error) {
	if errors.Is(err, session.ErrInvalidOptions) {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if errors.Is(err, session.ErrReaderExpiring) {
		w.Header().Set("Retry-After", "1")
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	if errors.Is(err, session.ErrNoHistory) || errors.Is(err, session.ErrBusy) || errors.Is(err, session.ErrIdempotencyConflict) || errors.Is(err, session.ErrWrongMode) {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	if errors.Is(err, session.ErrNotFound) {
		http.Error(w, "Session does not exist", http.StatusNotFound)
		return
	}
	log.Printf("session request: %v", err)
	http.Error(w, "Could not load sessions", http.StatusInternalServerError)
}

func (a *App) visible(r *http.Request) ([]session.Summary, error) {
	user := auth.Current(r)
	items, err := a.Sessions.ListOwned(r.Context(), user.Issuer, user.Subject)
	return slices.DeleteFunc(items, func(s session.Summary) bool { return !profile.Visible(user, s) }), err
}

func (a *App) list(w http.ResponseWriter, r *http.Request) {
	items, err := a.visible(r)
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusOK, items)
}

func (a *App) create(w http.ResponseWriter, r *http.Request) {
	var input struct {
		session.Options
		Profile string `json:"profile"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF {
		http.Error(w, "Expected a provider and optional profile, model and title", http.StatusBadRequest)
		return
	}
	user := auth.Current(r)
	catalog := a.Profiles.Current()
	if !catalog.Available() {
		http.Error(w, "Agent profiles temporarily unavailable", 503)
		return
	}
	p, ok := catalog.Lookup(input.Profile)
	if !ok {
		http.Error(w, "Unknown profile", http.StatusBadRequest)
		return
	}
	if err := p.Apply(user, &input.Options); err != nil {
		if errors.Is(err, profile.ErrForbidden) {
			http.Error(w, "No permission to launch this profile", http.StatusForbidden)
			return
		}
		http.Error(w, "Invalid profile or incompatible launch options", 400)
		return
	}
	if !slices.ContainsFunc(a.Runtime.Providers(), func(p runtime.Provider) bool { return p.ID == input.Provider }) {
		http.Error(w, "Unknown provider", http.StatusBadRequest)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	sess, err := a.Sessions.Create(r.Context(), input.Options, key)
	if err != nil {
		requestError(w, err)
		return
	}
	w.Header().Set("Location", "/api/sessions/"+sess.ID)
	jsonResponse(w, http.StatusAccepted, sess.Summary())
}

func (a *App) stop(w http.ResponseWriter, r *http.Request) {
	sess, err := a.Sessions.Stop(r.Context(), r.PathValue("id"))
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusAccepted, sess.Summary())
}

func (a *App) start(w http.ResponseWriter, r *http.Request) {
	sess, err := a.Sessions.Start(r.Context(), r.PathValue("id"))
	if err != nil {
		requestError(w, err)
		return
	}
	if sess.Mode == session.ModeOneShot {
		http.Error(w, "Submit one-shot prompts through /runs", http.StatusConflict)
		return
	}
	if sess.State != session.StateStarting && sess.State != session.StateReady {
		http.Error(w, "Worker is "+sess.State, http.StatusConflict)
		return
	}
	jsonResponse(w, http.StatusAccepted, sess.Summary())
}

func (a *App) delete(w http.ResponseWriter, r *http.Request) {
	sess, err := a.Sessions.MarkDeleting(r.Context(), r.PathValue("id"))
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusAccepted, sess.Summary())
}

func (a *App) rename(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Title       string `json:"title"`
		OnlyIfEmpty bool   `json:"only_if_empty"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF {
		http.Error(w, "Expected a JSON object with a title", http.StatusBadRequest)
		return
	}
	sess, err := a.Sessions.SetTitle(r.Context(), r.PathValue("id"), input.Title, input.OnlyIfEmpty)
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusOK, sess.Summary())
}

func (a *App) proxy(workerPath string, allowed accessCheck) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sess, err := a.Sessions.Get(r.Context(), r.PathValue("id"))
		if err == nil && !allowed(r, sess.Summary()) {
			err = session.ErrNotFound
		}
		if err != nil {
			requestError(w, err)
			return
		}
		if r.Method == http.MethodGet && workerPath == "/messages" && sess.State == session.StateStopped && sess.Reader.ID != "" {
			until, _ := time.Parse(time.RFC3339Nano, sess.Reader.Until)
			if sess.Reader.Address == "" || sess.Reader.WorkerID == "" || !time.Now().Before(until) {
				w.Header().Set("Retry-After", "1")
				http.Error(w, "Waiting for history reader", http.StatusServiceUnavailable)
				return
			}
			a.Worker.Proxy(w, r, sess.Reader.Address, sess.Reader.WorkerID, workerPath)
			return
		}
		if sess.State != session.StateReady {
			http.Error(w, "Worker is "+sess.State, http.StatusConflict)
			return
		}
		if sess.Mode == session.ModeOneShot && workerPath == "/messages" && r.Method == http.MethodPost {
			http.Error(w, "Submit one-shot prompts through /runs", http.StatusConflict)
			return
		}

		address, err := a.Runtime.Endpoint(sess)
		if err != nil {
			requestError(w, err)
			return
		}
		if address == "" {
			http.Error(w, "Worker is unavailable", http.StatusServiceUnavailable)
			return
		}
		a.Worker.Proxy(w, r, address, sess.Run.WorkerID, workerPath)
	}
}

func (a *App) history(w http.ResponseWriter, r *http.Request) {
	s, err := a.Sessions.RequestHistory(r.Context(), r.PathValue("id"))
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusAccepted, map[string]string{"until": s.Reader.Until})
}
