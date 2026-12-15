package api

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"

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
