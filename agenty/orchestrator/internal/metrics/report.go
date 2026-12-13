package metrics

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"slices"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

type report struct {
	TotalCostUSD *float64                    `json:"total_cost_usd"`
	RunID        string                      `json:"run_id"`
	WorkerID     string                      `json:"worker_id"`
	TurnID       int64                       `json:"turn_id"`
	Outcome      string                      `json:"outcome"`
	Model        string                      `json:"model"`
	Duration     *float64                    `json:"duration"`
	First        *float64                    `json:"first"`
	Tokens       map[string]map[string]int64 `json:"tokens"`
	Tools        []struct {
		Tool     string   `json:"tool"`
		Outcome  string   `json:"outcome"`
		Duration *float64 `json:"duration"`
	} `json:"tools"`
	Errors []string `json:"errors"`
}

func validTime(v *float64) bool { return v == nil || *v >= 0 && *v <= 365*86400 }

func (r report) valid() bool {
	if r.RunID == "" || r.WorkerID == "" || r.TurnID <= 0 || !slices.Contains([]string{"completed", "failed", "interrupted", "cancelled"}, r.Outcome) ||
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

func (m *Metrics) receive(store session.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var data report
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256<<10))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&data) != nil || decoder.Decode(new(any)) != io.EOF || !data.valid() {
			http.Error(w, "Invalid turn report", http.StatusBadRequest)
			return
		}
		s, err := store.Get(r.Context(), r.PathValue("id"))
		if errors.Is(err, session.ErrNotFound) || err == nil && (s.Run.ID != data.RunID || s.Run.WorkerID != data.WorkerID) {
			http.Error(w, "Worker has changed", http.StatusConflict)
			return
		}
		if err != nil {
			http.Error(w, "Session lookup failed", http.StatusServiceUnavailable)
			return
		}
		cost := session.EstimateCost(s.Provider, data.TotalCostUSD, data.Tokens)
		fresh, err := store.AdvanceReport(r.Context(), s.ID, data.RunID, data.WorkerID, data.TurnID, cost)
		if err != nil {
			http.Error(w, "Report storage failed", http.StatusServiceUnavailable)
			return
		}
		if fresh {
			m.record(s, data)
			if m.Reported != nil {
				m.Reported(s.ID)
			}
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

// Provider names and modes come from the session. Never label by an arbitrary
// tool name, error message, URL, or unbounded user-supplied model string.
var modelPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$`)

func (m *Metrics) model(name string) string {
	if !modelPattern.MatchString(name) {
		return "unknown"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.models[name] && len(m.models) >= 64 {
		return "other"
	}
	m.models[name] = true
	return name
}

func (m *Metrics) record(s session.Session, r report) {
	provider, model := s.Provider, m.model(r.Model)
	m.turns.WithLabelValues(provider, model, s.Mode, r.Outcome).Inc()
	m.duration.WithLabelValues(provider, model, s.Mode).Observe(*r.Duration)
	if r.First != nil {
		m.first.WithLabelValues(provider, model, s.Mode).Observe(*r.First)
	}
	for name, counts := range r.Tokens {
		label := m.model(name)
		for kind, n := range counts {
			m.tokens.WithLabelValues(provider, label, kind).Add(float64(n))
		}
	}
	for _, call := range r.Tools {
		tool := call.Tool
		switch tool {
		case "shell", "read", "write", "edit", "search", "web", "mcp", "agent", "plan", "question":
		default:
			tool = "other"
		}
		m.tools.WithLabelValues(provider, tool, call.Outcome).Inc()
		if call.Duration != nil {
			m.toolDuration.WithLabelValues(provider, tool).Observe(*call.Duration)
		}
	}
	seen := map[string]bool{}
	for _, reason := range r.Errors {
		switch reason {
		case "authentication", "billing", "rate_limit", "request", "server", "timeout", "process", "transport":
		default:
			reason = "other"
		}
		if !seen[reason] {
			seen[reason] = true
			m.providerErrors.WithLabelValues(provider, reason).Inc()
		}
	}
}
