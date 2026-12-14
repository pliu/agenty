package metrics

import (
	"context"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/prometheus/client_golang/prometheus"
)

type measuredStore struct {
	raw session.Store
	m   *Metrics
}

// Instrument wraps a scoped store without registering duplicate collectors.
func (m *Metrics) Instrument(raw session.Store) session.Store { return measuredStore{raw, m} }

func (m *Metrics) Store(raw session.Store) session.Store {
	s := measuredStore{raw, m}
	m.registry.MustRegister(population{s, prometheus.NewDesc("agenty_sessions", "Current sessions by persisted state.", []string{"provider", "mode", "state"}, nil)})
	return s
}

func (s measuredStore) observe(op string, start time.Time, err *error) {
	s.m.storage.WithLabelValues(op).Observe(time.Since(start).Seconds())
	if *err != nil && !errors.Is(*err, session.ErrNotFound) && !errors.Is(*err, context.Canceled) && !errors.Is(*err, session.ErrIdempotencyConflict) {
		s.m.storageErrors.WithLabelValues(op).Inc()
	}
}

func (s measuredStore) Insert(ctx context.Context, next session.Session, key string) (result session.Session, err error) {
	defer s.observe("insert", time.Now(), &err)
	result, err = s.raw.Insert(ctx, next, key)
	if err == nil && result.ID == next.ID {
		s.m.created.WithLabelValues(next.Provider, next.Mode).Inc()
	}
	return
}

func (s measuredStore) Get(ctx context.Context, id string) (result session.Session, err error) {
	defer s.observe("get", time.Now(), &err)
	return s.raw.Get(ctx, id)
}

func (s measuredStore) Summary(ctx context.Context, id string) (result session.Summary, err error) {
	defer s.observe("summary", time.Now(), &err)
	return s.raw.Summary(ctx, id)
}

func (s measuredStore) List(ctx context.Context, states ...string) (result []session.Summary, err error) {
	defer s.observe("list", time.Now(), &err)
	return s.raw.List(ctx, states...)
}

func (s measuredStore) CompareAndSwap(ctx context.Context, next session.Session) (ok bool, err error) {
	defer s.observe("compare_and_swap", time.Now(), &err)
	return s.raw.CompareAndSwap(ctx, next)
}

func (s measuredStore) Delete(ctx context.Context, id string, rev int64) (ok bool, err error) {
	defer s.observe("delete", time.Now(), &err)
	return s.raw.Delete(ctx, id, rev)
}

func (s measuredStore) FindRun(ctx context.Context, id, key string) (result session.Run, err error) {
	defer s.observe("find_run", time.Now(), &err)
	return s.raw.FindRun(ctx, id, key)
}

func (s measuredStore) Runs(ctx context.Context, id string) (result []session.Run, err error) {
	defer s.observe("runs", time.Now(), &err)
	return s.raw.Runs(ctx, id)
}

func (s measuredStore) AdvanceReport(ctx context.Context, id, runID, workerID string, turn int64, cost session.CostUpdate) (ok bool, err error) {
	defer s.observe("advance_report", time.Now(), &err)
	return s.raw.AdvanceReport(ctx, id, runID, workerID, turn, cost)
}

func (s measuredStore) Population(ctx context.Context) (result []session.Population, err error) {
	defer s.observe("population", time.Now(), &err)
	return s.raw.Population(ctx)
}

func (s measuredStore) WithDispatch(ctx context.Context, expected session.Session, send func(context.Context) (int64, error)) (turn int64, err error) {
	defer s.observe("dispatch", time.Now(), &err)
	return s.raw.WithDispatch(ctx, expected, send)
}
