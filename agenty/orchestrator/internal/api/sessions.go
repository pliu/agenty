package api

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"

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

type sessionResponse struct {
	session.Session
	RunID        string `json:"run_id,omitempty"`
	RunStartedAt string `json:"run_started_at,omitempty"`
}

func sessionForAPI(sess session.Session) sessionResponse {
	result := sessionResponse{Session: sess}
	if sess.Mode == session.ModeOneShot {
		result.RunStartedAt = sess.Run.StartedAt
		if sess.State == session.StateReady {
			result.RunID = sess.Run.WorkerID
		}
	}
	return result
}

func requestError(w http.ResponseWriter, err error) {
	if errors.Is(err, session.ErrBusy) || errors.Is(err, session.ErrIdempotencyConflict) || errors.Is(err, session.ErrWrongMode) {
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

func sessionSnapshot(items []session.Session) []sessionResponse {
	response := make([]sessionResponse, 0, len(items))
	for _, sess := range items {
		response = append(response, sessionForAPI(sess))
	}
	return response
}

func (a *App) list(w http.ResponseWriter, r *http.Request) {
	items, err := a.Sessions.List(r.Context())
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusOK, sessionSnapshot(items))
}

func (a *App) create(w http.ResponseWriter, r *http.Request) {
	var input session.Options
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF {
		http.Error(w, "Expected a session with provider and optional mode, policy, model and title", http.StatusBadRequest)
		return
	}
	if !slices.ContainsFunc(a.Runtime.Providers(), func(p runtime.Provider) bool { return p.ID == input.Provider }) {
		http.Error(w, "Unknown provider", http.StatusBadRequest)
		return
	}
	if input.Mode == "" {
		input.Mode = session.ModeInteractive
	}
	if input.Mode != session.ModeInteractive && input.Mode != session.ModeOneShot {
		http.Error(w, "Mode must be interactive or one-shot", http.StatusBadRequest)
		return
	}
	switch input.Policy {
	case "", session.PolicyAsk:
	case session.PolicyBypass:
		if input.Mode != session.ModeOneShot {
			http.Error(w, "Bypass requires one-shot mode", http.StatusBadRequest)
			return
		}
	default:
		http.Error(w, "Policy must be ask or bypass", http.StatusBadRequest)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	input.Model = strings.TrimSpace(input.Model)
	input.Title = strings.TrimSpace(input.Title)
	if len(input.Model) > 128 || len(key) > 128 || utf8.RuneCountInString(input.Title) > 80 {
		http.Error(w, "Model, title, or idempotency key is too long", http.StatusBadRequest)
		return
	}
	sess, err := a.Sessions.Create(r.Context(), input, key)
	if err != nil {
		requestError(w, err)
		return
	}
	w.Header().Set("Location", "/api/sessions/"+sess.ID)
	jsonResponse(w, http.StatusAccepted, sessionForAPI(sess))
}

func (a *App) get(w http.ResponseWriter, r *http.Request) {
	sess, err := a.Sessions.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusOK, sessionForAPI(sess))
}

func (a *App) stop(w http.ResponseWriter, r *http.Request) {
	sess, err := a.Sessions.Stop(r.Context(), r.PathValue("id"))
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusAccepted, sessionForAPI(sess))
}

func (a *App) start(w http.ResponseWriter, r *http.Request) {
	sess, err := a.Sessions.Start(r.Context(), r.PathValue("id"))
	if err != nil {
		requestError(w, err)
		return
	}
	if sess.State != session.StateStarting && sess.State != session.StateReady {
		http.Error(w, "Worker is "+sess.State, http.StatusConflict)
		return
	}
	jsonResponse(w, http.StatusAccepted, sessionForAPI(sess))
}

func (a *App) delete(w http.ResponseWriter, r *http.Request) {
	sess, err := a.Sessions.MarkDeleting(r.Context(), r.PathValue("id"))
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusAccepted, sessionForAPI(sess))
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
	input.Title = strings.TrimSpace(input.Title)
	if input.Title == "" || utf8.RuneCountInString(input.Title) > 80 {
		http.Error(w, "Title must be between 1 and 80 characters", http.StatusBadRequest)
		return
	}
	sess, err := a.Sessions.SetTitle(r.Context(), r.PathValue("id"), input.Title, input.OnlyIfEmpty)
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusOK, sessionForAPI(sess))
}

func (a *App) proxy(workerPath string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sess, err := a.Sessions.Get(r.Context(), r.PathValue("id"))
		if err != nil {
			requestError(w, err)
			return
		}
		if sess.State != session.StateReady {
			http.Error(w, "Worker is "+sess.State, http.StatusConflict)
			return
		}
		if sess.Mode == session.ModeOneShot && workerPath == "/messages" && r.Method == http.MethodPost &&
			(sess.Run.Key != "" || r.Header.Get("Agenty-Run-ID") != sess.Run.WorkerID) {
			http.Error(w, "One-shot run has changed", http.StatusConflict)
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
