package metrics

import (
	"context"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/history"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/prometheus/client_golang/prometheus"
)

func (m *API) RegisterPopulation(store session.PopulationStore) {
	m.registry.MustRegister(population{store, prometheus.NewDesc("agenty_sessions", "Current sessions by persisted state.", []string{"provider", "mode", "state"}, nil)})
}

func (m *API) Created(provider, mode string) {
	m.created.WithLabelValues(provider, mode).Inc()
}

func (m *common) Storage(op string, elapsed time.Duration, err error) {
	m.storage.WithLabelValues(op).Observe(elapsed.Seconds())
	if err != nil && !errors.Is(err, session.ErrNotFound) && !errors.Is(err, context.Canceled) && !errors.Is(err, session.ErrIdempotencyConflict) && !errors.Is(err, history.ErrConflict) {
		m.storageErrors.WithLabelValues(op).Inc()
	}
}

type population struct {
	store session.PopulationStore
	desc  *prometheus.Desc
}

func (p population) Describe(ch chan<- *prometheus.Desc) { ch <- p.desc }
func (p population) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rows, err := p.store.Population(ctx)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(p.desc, err)
		return
	}
	for _, row := range rows {
		ch <- prometheus.MustNewConstMetric(p.desc, prometheus.GaugeValue, float64(row.Count), row.Provider, row.Mode, row.State)
	}
}
