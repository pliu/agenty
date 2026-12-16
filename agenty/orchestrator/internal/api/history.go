package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/history"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

func validWrite(v history.Write) bool {
	for _, s := range []string{v.RunID, v.WorkerID, v.Attempt, v.Key, v.Prompt, v.Failure, v.Reply} {
		if strings.ContainsRune(s, 0) {
			return false
		}
	}
	if v.RunID == "" || v.WorkerID == "" {
		return false
	}
	if v.TurnID == 0 {
		return len(v.Attempt) > 0 && len(v.Attempt) <= 128 && len(v.Key) > 0 && len(v.Key) <= 128 &&
			len(v.Prompt) <= worker.MaxPromptBytes && strings.TrimSpace(v.Prompt) != "" && v.Status == "" && v.Failure == "" && v.Reply == ""
	}
	if v.TurnID < 0 || v.Key != "" || v.Attempt != "" || v.Prompt != "" || v.LookupOnly {
		return false
	}
	switch v.Status {
	case "completed":
		return v.Failure == ""
	case "interrupted", "cancelled":
		return v.Failure == "" && v.Reply == ""
	case "failed":
		return len(v.Failure) <= 64 && v.Reply == ""
	}
	return false
}

// WriteHistory is internal to the worker network, separate from best-effort usage reports.
func (a *App) WriteHistory(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var v history.Write
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<20))
	dec.DisallowUnknownFields()
	if dec.Decode(&v) != nil || dec.Decode(new(any)) != io.EOF || !validWrite(v) {
		http.Error(w, "Invalid turn", 400)
		return
	}
	var interactive bool
	receipt, err := a.History.Apply(r.Context(), id, v, func() error {
		route, err := a.Sessions.Route(r.Context(), id)
		if err != nil {
			return err
		}
		interactive = route.Mode == session.ModeInteractive
		if route.RunID != v.RunID || route.Worker.WorkerID != v.WorkerID || (route.State != session.StateReady && route.State != session.StateStopping) {
			return session.ErrNotFound
		}
		if v.TurnID == 0 && (route.State != session.StateReady || route.Finished || (route.Mode == session.ModeOneShot && v.Key != route.RunID)) {
			return session.ErrNotFound
		}
		return nil
	})
	switch {
	case errors.Is(err, session.ErrNotFound):
		http.Error(w, "Worker changed", 409)
	case errors.Is(err, history.ErrConflict):
		http.Error(w, "Turn conflict", 422)
	case err != nil:
		http.Error(w, "History unavailable", 503)
	default:
		// Keep this optional update outside the history transaction. One-shot
		// dispatch already holds the control row and assigns a title at submission.
		if interactive && receipt.First && receipt.Dispatch {
			ctx, cancel := context.WithTimeout(r.Context(), 300*time.Millisecond)
			defer cancel()
			if _, err := a.Sessions.SetTitle(ctx, id, session.PromptTitle(v.Prompt), true); err != nil {
				log.Printf("Could not set default title for session %s: %v", id, err)
			}
		}
		jsonResponse(w, 200, receipt)
	}
}

type message struct {
	ID      string    `json:"id"`
	RunID   string    `json:"run_id"`
	TurnID  int64     `json:"turn_id"`
	Started time.Time `json:"started_at"`
	Role    string    `json:"role"`
	Text    string    `json:"text"`
	Status  string    `json:"status,omitempty"`
	Failure string    `json:"failure,omitempty"`
}

func (a *App) messages(allowed accessCheck) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		route, err := a.authorizedRoute(r, allowed)
		if err != nil {
			requestError(w, err)
			return
		}
		var cp worker.Checkpoint
		switch route.State {
		case session.StateReady:
			endpoint, err := route.Endpoint(session.Live)
			if err != nil {
				http.Error(w, "Worker unavailable", 503)
				return
			}
			cp, err = a.Worker.Checkpoint(r.Context(), endpoint)
			if err != nil {
				http.Error(w, "Worker unavailable", 502)
				return
			}
		case session.StateFailed, session.StateStopped:
		default:
			http.Error(w, "Session is changing state", 409)
			return
		}
		turns, err := a.History.List(r.Context(), id)
		if err != nil {
			http.Error(w, "History unavailable", 503)
			return
		}
		if cp.Requests == nil {
			cp.Requests = []json.RawMessage{}
		}
		jsonResponse(w, 200, map[string]any{"messages": transcript(turns, route.RunID, cp), "through_event_id": cp.Cursor, "requests": cp.Requests})
	}
}

// The worker takes its checkpoint before we query PostgreSQL. Hide admissions
// and completions after that point, which the browser will receive via replay.
func transcript(turns []history.Turn, run string, cp worker.Checkpoint) []message {
	out := make([]message, 0, len(turns)*2)
	for _, t := range turns {
		if cp.Cursor != "" && t.RunID == run && t.ID > cp.Last {
			continue
		}
		if cp.Cursor != "" && t.RunID == run && t.ID == cp.Active {
			t.Status, t.Failure, t.Reply = "running", "", ""
		} else if t.Status == "running" {
			t.Status = "interrupted"
		}
		prefix := strconv.FormatInt(t.ID, 10)
		m := message{ID: prefix + ":user", RunID: t.RunID, TurnID: t.ID, Started: t.Started, Role: "user", Text: t.Prompt}
		out = append(out, m)
		m.ID, m.Role, m.Text, m.Status, m.Failure = prefix+":assistant", "assistant", t.Reply, t.Status, t.Failure
		out = append(out, m)
	}
	return out
}
