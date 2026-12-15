package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/metrics"
)

func TestStartupTimeout(t *testing.T) {
	for input, want := range map[string]time.Duration{"": 3 * time.Minute, "7m": 7 * time.Minute, "0": 0, "-1m": 0, "bad": 0} {
		got, err := startupTimeout(input)
		if got != want || (err != nil) != (want == 0) {
			t.Errorf("startupTimeout(%q) = %v, %v", input, got, err)
		}
	}
}

func TestRunRequiresSingleRole(t *testing.T) {
	for _, role := range []string{"", "all", "other"} {
		if err := run(role); err == nil || err.Error() != "set --role=api or --role=controller" {
			t.Errorf("run(%q): %v", role, err)
		}
	}
}

func TestListenerFailureStopsHTTPWithCause(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	var group sync.WaitGroup
	failure := errors.New("listen failed")
	app := roleServer{http.NotFoundHandler(), func() error { return failure }}
	err := serve(ctx, stop, &group, "api", "127.0.0.1:0", app)
	stop()
	group.Wait()
	if !errors.Is(err, failure) {
		t.Fatal(err)
	}
}

func TestReadinessFailureIsMeasured(t *testing.T) {
	h := metrics.NewAPI().Handler(withDatabaseProbe(http.NotFoundHandler(), func(context.Context) error { return errors.New("offline") }))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
	if w.Code != 503 {
		t.Fatal(w.Code)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), `agenty_http_requests_total{code="503",route="GET /readyz"} 1`) {
		t.Fatal("missing readiness metric")
	}
}
