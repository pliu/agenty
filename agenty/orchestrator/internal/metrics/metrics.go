// Package metrics owns the coordinator's Prometheus registry.
package metrics

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type common struct {
	registry      *prometheus.Registry
	storage       *prometheus.HistogramVec
	storageErrors *prometheus.CounterVec
}

type Controller struct {
	*common
	startupFailures, restarts *prometheus.CounterVec
	startup, recovery         *prometheus.HistogramVec
	reconcile                 prometheus.Histogram
	retries, reconcileErrors  prometheus.Counter
}

type API struct {
	*common
	created, requests                    *prometheus.CounterVec
	latency                              *prometheus.HistogramVec
	streams                              prometheus.Gauge
	turns, tokens, tools, providerErrors *prometheus.CounterVec
	duration, first, toolDuration        *prometheus.HistogramVec

	mu     sync.Mutex
	models map[string]bool
}

var seconds = []float64{.1, .25, .5, 1, 2, 5, 10, 20, 30, 60, 120, 180, 300, 600, 1800, 3600}

func newCommon() *common {
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := &common{registry: registry}
	m.storage = m.hist("storage_operation_duration", "Session store operation latency.", []float64{.0001, .0005, .001, .005, .01, .05, .1, .5, 1, 5, 10}, "operation")
	m.storageErrors = m.counter("storage_errors_total", "Unexpected session store errors.", "operation")
	return m
}

func (m *common) counter(name, help string, labels ...string) *prometheus.CounterVec {
	return promauto.With(m.registry).NewCounterVec(prometheus.CounterOpts{Namespace: "agenty", Name: name, Help: help}, labels)
}

func (m *common) hist(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	return promauto.With(m.registry).NewHistogramVec(prometheus.HistogramOpts{Namespace: "agenty", Name: name + "_seconds", Help: help, Buckets: buckets}, labels)
}

func NewController(depth func() int) *Controller {
	m := &Controller{common: newCommon()}
	f := promauto.With(m.registry)
	f.NewGaugeFunc(prometheus.GaugeOpts{Name: "agenty_reconcile_queue_depth", Help: "Sessions queued or waiting for a reconciliation slot, excluding delayed retries."}, func() float64 { return float64(depth()) })
	m.startup = m.hist("worker_startup_duration", "Start request to first worker readiness.", seconds, "provider", "mode")
	m.startupFailures = m.counter("worker_startup_failures_total", "Worker attempts that failed before readiness.", "provider", "reason")
	m.restarts = m.counter("worker_restarts_total", "Automatic worker replacements started.", "provider", "reason")
	m.recovery = m.hist("worker_recovery_duration", "Observed interruption to replacement readiness, including backoff.", seconds, "provider")
	m.reconcile = f.NewHistogram(prometheus.HistogramOpts{Name: "agenty_reconcile_duration_seconds", Help: "Time processing a session from the work queue."})
	m.reconcileErrors = f.NewCounter(prometheus.CounterOpts{Name: "agenty_reconcile_errors_total", Help: "Reconciliation attempts that failed."})
	m.retries = f.NewCounter(prometheus.CounterOpts{Name: "agenty_reconcile_retries_total", Help: "Rate-limited reconciliation retries processed."})
	return m
}

func NewAPI() *API {
	m := &API{common: newCommon(), models: make(map[string]bool)}
	m.created = m.counter("sessions_created_total", "New sessions committed.", "provider", "mode")
	m.requests = m.counter("http_requests_total", "Completed public HTTP requests, including closed streams.", "route", "code")
	m.latency = m.hist("http_request_duration", "Public HTTP request latency excluding event streams.", nil, "route")
	m.streams = promauto.With(m.registry).NewGauge(prometheus.GaugeOpts{Name: "agenty_sse_connections", Help: "Open session and worker event streams."})
	m.turns = m.counter("turns_total", "Reported terminal turns.", "provider", "model", "mode", "outcome")
	m.tokens = m.counter("tokens_total", "Reported tokens in mutually exclusive categories.", "provider", "model", "type")
	m.tools = m.counter("tool_calls_total", "Reported tool calls by normalized tool category.", "provider", "tool", "outcome")
	m.duration = m.hist("turn_duration", "Turn wall time excluding pending user input.", seconds, "provider", "model", "mode")
	m.first = m.hist("time_to_first_response", "Active time to first assistant text for turns with text.", seconds, "provider", "model", "mode")
	m.toolDuration = m.hist("tool_duration", "Observed active tool duration.", seconds, "provider", "tool")
	m.providerErrors = m.counter("provider_errors_total", "Turns affected by a provider error, once per reason.", "provider", "reason")
	return m
}
