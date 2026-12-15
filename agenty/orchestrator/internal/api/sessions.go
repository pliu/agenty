package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"

	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	"github.com/pliu/agenty/agenty/orchestrator/internal/provider"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func (a *App) visible(r *http.Request) ([]session.Summary, error) {
	user := principal(auth.Current(r))
	items, err := a.Sessions.ListOwned(r.Context(), user.Issuer, user.Subject)
	return slices.DeleteFunc(items, func(s session.Summary) bool { return !profile.Visible(user, s.Access) }), err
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
	user := principal(auth.Current(r))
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
	if !slices.ContainsFunc(a.Providers, func(p provider.Info) bool { return p.ID == input.Provider }) {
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
	if err := sess.StartResult(); err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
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

func (a *App) history(w http.ResponseWriter, r *http.Request) {
	s, err := a.Sessions.RequestHistory(r.Context(), r.PathValue("id"))
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusAccepted, map[string]string{"until": s.Reader.Until})
}
