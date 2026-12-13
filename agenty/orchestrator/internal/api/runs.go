package api

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
)

type prompt struct {
	Text string `json:"text"`
}

func (a *App) submit(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if len(key) == 0 || len(key) > 128 {
		http.Error(w, "Send an Idempotency-Key of up to 128 bytes", http.StatusBadRequest)
		return
	}
	var input prompt
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64*1024))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF || strings.TrimSpace(input.Text) == "" {
		http.Error(w, "Expected a nonempty text field and a body up to 64 KiB", http.StatusBadRequest)
		return
	}
	run, err := a.Sessions.Submit(r.Context(), r.PathValue("id"), key, input.Text)
	if err != nil {
		requestError(w, err)
		return
	}
	jsonResponse(w, http.StatusAccepted, run)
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
	jsonResponse(w, http.StatusOK, runs)
}
