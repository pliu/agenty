package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

type prompt struct {
	Text string `json:"text"`
}

func (a *App) submit(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if len(key) == 0 || len(key) > session.MaxKeyBytes {
		http.Error(w, "Send an Idempotency-Key of up to 128 bytes", http.StatusBadRequest)
		return
	}
	var input prompt
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, worker.MaxPromptBytes))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(&input)
	var trailing error
	if err == nil {
		trailing = decoder.Decode(new(any))
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) || errors.As(trailing, &tooLarge) {
		http.Error(w, worker.ErrPromptTooLarge.Error(), http.StatusRequestEntityTooLarge)
		return
	}
	if err != nil || trailing != io.EOF || strings.TrimSpace(input.Text) == "" || strings.ContainsRune(input.Text, 0) {
		http.Error(w, "Expected a nonempty text field", http.StatusBadRequest)
		return
	}
	if _, err := worker.EncodePrompt(input.Text); err != nil {
		if errors.Is(err, worker.ErrPromptTooLarge) {
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "Could not encode prompt", http.StatusInternalServerError)
		return
	}
	run, err := a.Sessions.Submit(r.Context(), r.PathValue("id"), key, input.Text)
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusAccepted, run.Summary())
}

func (a *App) runs(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := a.Sessions.Get(r.Context(), id); err != nil {
		requestError(w, err)
		return
	}
	runs, err := a.Sessions.Runs(r.Context(), id)
	if err != nil {
		requestError(w, err)
		return
	}
	items := make([]session.RunSummary, len(runs))
	for i, run := range runs {
		items[i] = run.Summary()
	}
	jsonResponse(w, http.StatusOK, items)
}
