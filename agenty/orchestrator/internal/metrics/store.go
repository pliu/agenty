package metrics

import (
	"context"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/prometheus/client_golang/prometheus"
)

func (m *Metrics) RegisterPopulation(store session.PopulationStore) {
	m.registry.MustRegister(population{store, prometheus.NewDesc("agenty_sessions", "Current sessions by persisted state.", []string{"provider", "mode", "state"}, nil)})
}

func (m *Metrics) Created(provider, mode string) {
	m.created.WithLabelValues(provider, mode).Inc()
}

func (m *Metrics) Storage(op string, elapsed time.Duration, err error) {
	m.storage.WithLabelValues(op).Observe(elapsed.Seconds())
	if err != nil && !errors.Is(err, session.ErrNotFound) && !errors.Is(err, context.Canceled) && !errors.Is(err, session.ErrIdempotencyConflict) {
		m.storageErrors.WithLabelValues(op).Inc()
	}
}
