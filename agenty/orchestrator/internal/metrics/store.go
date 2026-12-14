package metrics

import (
	"context"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/prometheus/client_golang/prometheus"
)

type measuredLifecycle struct {
	lifecycle session.LifecycleStore
	m         *Metrics
}
type measuredStore struct {
	measuredLifecycle
	raw session.Store
}

// Instrument wraps a scoped store without registering duplicate collectors.
func (m *Metrics) Instrument(raw session.LifecycleStore) session.LifecycleStore {
	return measuredLifecycle{raw, m}
}

func (m *Metrics) Store(raw session.Store) session.Store {
	s := measuredStore{measuredLifecycle{raw, m}, raw}
	m.registry.MustRegister(population{s, prometheus.NewDesc("agenty_sessions", "Current sessions by persisted state.", []string{"provider", "mode", "state"}, nil)})
	return s
}

func (s measuredLifecycle) observe(op string, start time.Time, err *error) {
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

func (s measuredLifecycle) Get(ctx context.Context, id string) (result session.Session, err error) {
	defer s.observe("get", time.Now(), &err)
	return s.lifecycle.Get(ctx, id)
}

func (s measuredStore) Summary(ctx context.Context, id string) (result session.Summary, err error) {
	defer s.observe("summary", time.Now(), &err)
	return s.raw.Summary(ctx, id)
}

func (s measuredStore) ListBound(ctx context.Context, issuer, subject string, profiles []string) (result []session.Summary, err error) {
	defer s.observe("list_bound", time.Now(), &err)
	return s.raw.ListBound(ctx, issuer, subject, profiles)
}

func (s measuredStore) List(ctx context.Context, states ...string) (result []session.Summary, err error) {
	defer s.observe("list", time.Now(), &err)
	return s.raw.List(ctx, states...)
}

func (s measuredLifecycle) CompareAndSwap(ctx context.Context, next session.Session) (ok bool, err error) {
	defer s.observe("compare_and_swap", time.Now(), &err)
	return s.lifecycle.CompareAndSwap(ctx, next)
}

func (s measuredLifecycle) Delete(ctx context.Context, id string, rev int64) (ok bool, err error) {
	defer s.observe("delete", time.Now(), &err)
	return s.lifecycle.Delete(ctx, id, rev)
}

func (s measuredStore) FindRun(ctx context.Context, id, key string) (result session.Run, err error) {
	defer s.observe("find_run", time.Now(), &err)
	return s.raw.FindRun(ctx, id, key)
}

func (s measuredStore) Runs(ctx context.Context, id string) (result []session.RunSummary, err error) {
	defer s.observe("runs", time.Now(), &err)
	return s.raw.Runs(ctx, id)
}

func (s measuredStore) ReportSource(ctx context.Context, id string) (result session.ReportSource, err error) {
	defer s.observe("report_source", time.Now(), &err)
	return s.raw.ReportSource(ctx, id)
}

func (s measuredStore) AdvanceReport(ctx context.Context, id, runID, workerID string, turn int64, cost session.CostUpdate) (ok bool, err error) {
	defer s.observe("advance_report", time.Now(), &err)
	return s.raw.AdvanceReport(ctx, id, runID, workerID, turn, cost)
}

func (s measuredStore) Population(ctx context.Context) (result []session.Population, err error) {
	defer s.observe("population", time.Now(), &err)
	return s.raw.Population(ctx)
}

func (s measuredLifecycle) WithDispatch(ctx context.Context, expected session.Session, send func(context.Context) (int64, error)) (turn int64, err error) {
	start := time.Now()
	var network time.Duration
	var workerErr error
	turn, err = s.lifecycle.WithDispatch(ctx, expected, func(call context.Context) (int64, error) {
		sent := time.Now()
		id, e := send(call)
		network = time.Since(sent)
		workerErr = e
		return id, e
	})
	storageErr := err
	if workerErr != nil {
		storageErr = nil
	}
	s.observe("dispatch", start.Add(network), &storageErr)
	return
}

func (s measuredLifecycle) FinishedWorker(ctx context.Context, id, runID, uid string, verified bool) (ok bool, err error) {
	defer s.observe("finished_worker", time.Now(), &err)
	return s.lifecycle.FinishedWorker(ctx, id, runID, uid, verified)
}

func (s measuredStore) UpdateTitle(ctx context.Context, id, title string, onlyIfEmpty bool) (result session.Session, err error) {
	defer s.observe("update_title", time.Now(), &err)
	return s.raw.UpdateTitle(ctx, id, title, onlyIfEmpty)
}
