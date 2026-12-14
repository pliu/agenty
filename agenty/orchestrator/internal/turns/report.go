package turns

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"

	"github.com/pliu/agenty/agenty/orchestrator/internal/pricing"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

type Report struct {
	PreviousTurnID *int64                      `json:"previous_turn_id,omitempty"`
	UsagePartial   bool                        `json:"usage_partial,omitempty"`
	TotalCostUSD   *float64                    `json:"total_cost_usd"`
	RunID          string                      `json:"run_id"`
	WorkerID       string                      `json:"worker_id"`
	TurnID         int64                       `json:"turn_id"`
	Outcome        session.RunStatus           `json:"outcome"`
	Model          string                      `json:"model"`
	Duration       *float64                    `json:"duration"`
	First          *float64                    `json:"first"`
	Tokens         map[string]map[string]int64 `json:"tokens"`
	Tools          []struct {
		Tool     string   `json:"tool"`
		Outcome  string   `json:"outcome"`
		Duration *float64 `json:"duration"`
	} `json:"tools"`
	Errors []string `json:"errors"`
}

func validTime(v *float64) bool { return v == nil || *v >= 0 && *v <= 365*86400 }

func (r Report) valid() bool {
	if r.PreviousTurnID != nil && (*r.PreviousTurnID < 0 || *r.PreviousTurnID >= r.TurnID) {
		return false
	}
	if r.RunID == "" || r.WorkerID == "" || r.TurnID <= 0 || !slices.Contains([]session.RunStatus{session.RunCompleted, session.RunFailed, session.RunInterrupted, session.RunCancelled}, r.Outcome) ||
		r.Duration == nil || !validTime(r.Duration) || !validTime(r.First) || (r.First != nil && *r.First > *r.Duration) ||
		len(r.Tokens) > 32 || len(r.Tools) > 2048 || len(r.Errors) > 16 {
		return false
	}
	for _, counts := range r.Tokens {
		for kind, n := range counts {
			switch kind {
			case "input", "output", "cache_read", "cache_write", "reasoning":
			default:
				return false
			}
			if n < 0 || n > 1<<50 {
				return false
			}
		}
	}
	for _, call := range r.Tools {
		if !validTime(call.Duration) || !slices.Contains([]string{"completed", "failed", "interrupted"}, call.Outcome) {
			return false
		}
	}
	return true
}

type Observer func(session.ReportSource, Report)

func Handler(store session.ReportStore, observe Observer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var data Report
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256<<10))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&data) != nil || decoder.Decode(new(any)) != io.EOF || !data.valid() {
			http.Error(w, "Invalid turn report", http.StatusBadRequest)
			return
		}
		s, err := store.ReportSource(r.Context(), r.PathValue("id"))
		if errors.Is(err, session.ErrNotFound) || err == nil && (s.RunID != data.RunID || s.WorkerID != data.WorkerID) {
			http.Error(w, "Worker has changed", http.StatusConflict)
			return
		}
		if err != nil {
			http.Error(w, "Session lookup failed", http.StatusServiceUnavailable)
			return
		}
		cost := pricing.EstimateCost(s.Provider, data.TotalCostUSD, data.Tokens)
		cost.PreviousTurnID = data.PreviousTurnID
		cost.Partial = cost.Partial || data.UsagePartial
		fresh, err := store.AdvanceReport(r.Context(), s.ID, data.RunID, data.WorkerID, data.TurnID, cost)
		if err != nil {
			http.Error(w, "Report storage failed", http.StatusServiceUnavailable)
			return
		}
		if fresh {
			observe(s, data)
		}
		w.WriteHeader(http.StatusNoContent)
	}
}
