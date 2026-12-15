// Package metrics owns the coordinator's Prometheus registry.
package metrics

import (
	"context"
	"sync"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	registry                                                    *prometheus.Registry
	created, startupFailures, restarts, storageErrors, requests *prometheus.CounterVec
	startup, recovery, storage, latency                         *prometheus.HistogramVec
	reconcile                                                   prometheus.Histogram
	retries, reconcileErrors                                    prometheus.Counter
	streams                                                     prometheus.Gauge
	turns, tokens, tools, providerErrors                        *prometheus.CounterVec
	duration, first, toolDuration                               *prometheus.HistogramVec

	mu     sync.Mutex
	models map[string]bool
}

var seconds = []float64{.1, .25, .5, 1, 2, 5, 10, 20, 30, 60, 120, 180, 300, 600, 1800, 3600}

func ForRole(role string, depth func() int) *Metrics {
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	f := promauto.With(registry)
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return f.NewCounterVec(prometheus.CounterOpts{Namespace: "agenty", Name: name, Help: help}, labels)
	}
	hist := func(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
		return f.NewHistogramVec(prometheus.HistogramOpts{Namespace: "agenty", Name: name + "_seconds", Help: help, Buckets: buckets}, labels)
	}
	m := &Metrics{registry: registry}
	m.storage = hist("storage_operation_duration", "Session store operation latency.", []float64{.0001, .0005, .001, .005, .01, .05, .1, .5, 1, 5, 10}, "operation")
	m.storageErrors = counter("storage_errors_total", "Unexpected session store errors.", "operation")
	if role == "controller" {
		f.NewGaugeFunc(prometheus.GaugeOpts{Name: "agenty_reconcile_queue_depth", Help: "Sessions queued or waiting for a reconciliation slot, excluding delayed retries."}, func() float64 { return float64(depth()) })
		m.startup = hist("worker_startup_duration", "Start request to first worker readiness.", seconds, "provider", "mode")
		m.startupFailures = counter("worker_startup_failures_total", "Worker attempts that failed before readiness.", "provider", "reason")
		m.restarts = counter("worker_restarts_total", "Automatic worker replacements started.", "provider", "reason")
		m.recovery = hist("worker_recovery_duration", "Observed interruption to replacement readiness, including backoff.", seconds, "provider")
		m.reconcile = f.NewHistogram(prometheus.HistogramOpts{Name: "agenty_reconcile_duration_seconds", Help: "Time processing a session from the work queue."})
		m.reconcileErrors = f.NewCounter(prometheus.CounterOpts{Name: "agenty_reconcile_errors_total", Help: "Reconciliation attempts that failed."})
		m.retries = f.NewCounter(prometheus.CounterOpts{Name: "agenty_reconcile_retries_total", Help: "Rate-limited reconciliation retries processed."})
	} else {
		m.models = make(map[string]bool)
		m.created = counter("sessions_created_total", "New sessions committed.", "provider", "mode")
		m.requests = counter("http_requests_total", "Completed public HTTP requests, including closed streams.", "route", "code")
		m.latency = hist("http_request_duration", "Public HTTP request latency excluding event streams.", nil, "route")
		m.streams = f.NewGauge(prometheus.GaugeOpts{Name: "agenty_sse_connections", Help: "Open session and worker event streams."})
		m.turns = counter("turns_total", "Reported terminal turns.", "provider", "model", "mode", "outcome")
		m.tokens = counter("tokens_total", "Reported tokens in mutually exclusive categories.", "provider", "model", "type")
		m.tools = counter("tool_calls_total", "Reported tool calls by normalized tool category.", "provider", "tool", "outcome")
		m.duration = hist("turn_duration", "Turn wall time excluding pending user input.", seconds, "provider", "model", "mode")
		m.first = hist("time_to_first_response", "Active time to first assistant text for turns with text.", seconds, "provider", "model", "mode")
		m.toolDuration = hist("tool_duration", "Observed active tool duration.", seconds, "provider", "tool")
		m.providerErrors = counter("provider_errors_total", "Turns affected by a provider error, once per reason.", "provider", "reason")
	}
	return m
}

func (m *Metrics) Reconciled(elapsed time.Duration, retry, failed bool) {
	m.reconcile.Observe(elapsed.Seconds())
	if retry {
		m.retries.Inc()
	}
	if failed {
		m.reconcileErrors.Inc()
	}
}

// Transition is called only after a successful conditional write.
func (m *Metrics) Transition(before, after session.ReconcileState, code session.FailureCode) {
	if before.State == session.StateRecovering && after.State == session.StateStarting {
		m.restarts.WithLabelValues(after.Provider, "interrupted").Inc()
	}
	if before.State == session.StateStarting {
		switch after.State {
		case session.StateReady:
			if t, err := time.Parse(time.RFC3339Nano, after.Run.StartedAt); err == nil {
				m.startup.WithLabelValues(after.Provider, after.Mode).Observe(max(0, time.Since(t).Seconds()))
			}
			if t, err := time.Parse(time.RFC3339Nano, before.RecoveryStarted); err == nil {
				m.recovery.WithLabelValues(after.Provider).Observe(max(0, time.Since(t).Seconds()))
			}
		case session.StateFailed, session.StateRecovering, session.StateStopping, session.StateStopped:
			if after.Run.Status != session.RunCancelled {

				if code == "" {
					code = "other"
				}
				m.startupFailures.WithLabelValues(after.Provider, string(code)).Inc()
			}
		}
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
