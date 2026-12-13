// Package metrics owns the coordinator's Prometheus registry and worker reports.
package metrics

import (
	"context"
	"strings"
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
	turns, tokens, tools, providerErrors, rateLimits            *prometheus.CounterVec
	duration, first, toolDuration                               *prometheus.HistogramVec

	mu         sync.Mutex
	recovering map[string]time.Time
	models     map[string]bool
}

var seconds = []float64{.1, .25, .5, 1, 2, 5, 10, 20, 30, 60, 120, 180, 300, 600, 1800, 3600}

func New(depth func() int) *Metrics {
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	f := promauto.With(registry)
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return f.NewCounterVec(prometheus.CounterOpts{Namespace: "agenty", Name: name, Help: help}, labels)
	}
	hist := func(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
		return f.NewHistogramVec(prometheus.HistogramOpts{Namespace: "agenty", Name: name + "_seconds", Help: help, Buckets: buckets}, labels)
	}
	f.NewGaugeFunc(prometheus.GaugeOpts{Name: "agenty_reconcile_queue_depth", Help: "Sessions waiting for a reconciliation consumer, excluding delayed retries."}, func() float64 { return float64(depth()) })
	return &Metrics{
		registry: registry, recovering: make(map[string]time.Time), models: make(map[string]bool),
		created:         counter("sessions_created_total", "New sessions committed.", "provider", "mode"),
		startup:         hist("worker_startup_duration", "Start request to first worker readiness.", seconds, "provider", "mode"),
		startupFailures: counter("worker_startup_failures_total", "Worker attempts that failed before readiness.", "provider", "reason"),
		restarts:        counter("worker_restarts_total", "Automatic worker replacements started.", "provider", "reason"),
		recovery:        hist("worker_recovery_duration", "Observed interruption to replacement readiness, including backoff.", seconds, "provider"),
		reconcile:       f.NewHistogram(prometheus.HistogramOpts{Name: "agenty_reconcile_duration_seconds", Help: "Time processing a session from the work queue."}),
		reconcileErrors: f.NewCounter(prometheus.CounterOpts{Name: "agenty_reconcile_errors_total", Help: "Reconciliation attempts that failed."}),
		retries:         f.NewCounter(prometheus.CounterOpts{Name: "agenty_reconcile_retries_total", Help: "Rate-limited reconciliation retries processed."}),
		storage:         hist("storage_operation_duration", "Session store operation latency.", []float64{.0001, .0005, .001, .005, .01, .05, .1, .5, 1, 5, 10}, "operation"),
		storageErrors:   counter("storage_errors_total", "Unexpected session store errors.", "operation"),
		requests:        counter("http_requests_total", "Completed public HTTP requests, including closed streams.", "route", "code"),
		latency:         hist("http_request_duration", "Public HTTP request latency excluding event streams.", nil, "route"),
		streams:         f.NewGauge(prometheus.GaugeOpts{Name: "agenty_sse_connections", Help: "Open session and worker event streams."}),
		turns:           counter("turns_total", "Reported terminal turns.", "provider", "model", "mode", "outcome"),
		duration:        hist("turn_duration", "Turn wall time excluding pending user input.", seconds, "provider", "model", "mode"),
		first:           hist("time_to_first_response", "Active time to first assistant text for turns with text.", seconds, "provider", "model", "mode"),
		tokens:          counter("tokens_total", "Reported tokens in mutually exclusive categories.", "provider", "model", "type"),
		tools:           counter("tool_calls_total", "Reported tool calls by normalized tool category.", "provider", "tool", "outcome"),
		toolDuration:    hist("tool_duration", "Observed active tool duration.", seconds, "provider", "tool"),
		providerErrors:  counter("provider_errors_total", "Turns affected by a provider error, once per reason.", "provider", "reason"),
		rateLimits:      counter("provider_rate_limits_total", "Turns affected by provider rate limiting.", "provider"),
	}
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
func (m *Metrics) Transition(before, after session.Session) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if before.State == session.StateRecovering && after.State == session.StateStarting {
		m.restarts.WithLabelValues(after.Provider, "interrupted").Inc()
		if _, ok := m.recovering[after.ID]; !ok {
			if t, err := time.Parse(time.RFC3339Nano, before.Run.FinishedAt); err == nil {
				m.recovering[after.ID] = t
			}
		}
	}
	if after.State == session.StateRecovering {
		if _, ok := m.recovering[after.ID]; !ok {
			m.recovering[after.ID] = time.Now()
		}
	}
	if before.State == session.StateStarting {
		switch after.State {
		case session.StateReady:
			if t, err := time.Parse(time.RFC3339Nano, after.Run.StartedAt); err == nil {
				m.startup.WithLabelValues(after.Provider, after.Mode).Observe(max(0, time.Since(t).Seconds()))
			}
			if t, ok := m.recovering[after.ID]; ok {
				m.recovery.WithLabelValues(after.Provider).Observe(max(0, time.Since(t).Seconds()))
			}
		case session.StateFailed, session.StateRecovering, session.StateStopping, session.StateStopped:
			if after.Run.Status != "cancelled" {
				m.startupFailures.WithLabelValues(after.Provider, startupReason(before.Reason+" "+after.Reason)).Inc()
			}
		}
	}
	if after.State != session.StateRecovering && after.State != session.StateStarting {
		delete(m.recovering, after.ID)
	}
}

func startupReason(reason string) string {
	reason = strings.ToLower(reason)
	switch {
	case strings.Contains(reason, "image"):
		return "image_pull"
	case strings.Contains(reason, "schedul"):
		return "scheduling"
	case strings.Contains(reason, "volume"), strings.Contains(reason, "claim"):
		return "volume"
	case strings.Contains(reason, "credential"):
		return "credentials"
	case strings.Contains(reason, "timed out"), strings.Contains(reason, "in time"):
		return "timeout"
	case strings.Contains(reason, "rejected"):
		return "rejected"
	case strings.Contains(reason, "interrupt"), strings.Contains(reason, "removed"):
		return "interrupted"
	case strings.Contains(reason, "exited"):
		return "exited"
	default:
		return "other"
	}
}

type population struct {
	store session.Store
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
