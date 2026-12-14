package metrics

import (
	"regexp"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/turns"
)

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

func (m *Metrics) Record(s session.ReportSource, r turns.Report) {
	provider, model := s.Provider, m.model(r.Model)
	m.turns.WithLabelValues(provider, model, s.Mode, string(r.Outcome)).Inc()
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
