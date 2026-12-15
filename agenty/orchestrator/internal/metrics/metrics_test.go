package metrics

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/storage/postgres"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
	"github.com/pliu/agenty/agenty/orchestrator/internal/turns"
)

func setup(t *testing.T) (*API, *testdb.Services, session.APIStore) {
	t.Helper()
	raw, err := postgres.Open(testdb.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { raw.Close() })
	m := NewAPI()
	store := raw
	store.OnOperation = m.Storage
	m.RegisterPopulation(store)
	service := testdb.Both(store, raw)

	service.Service.OnCreated = m.Created
	return m, service, store
}

func scrape(t *testing.T, h http.Handler, expected ...string) string {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	text := w.Body.String()
	for _, s := range expected {
		if !strings.Contains(text, s+"\n") {
			t.Errorf("missing sample %s", s)
		}
	}
	return text
}

func TestLifecycle(t *testing.T) {
	ctx := t.Context()
	m, svc, _ := setup(t)
	controller := NewController(func() int { return 3 })
	svc.Lifecycle.OnTransition = controller.Transition
	handler := controller.Handler(http.NotFoundHandler())
	opts := session.Options{Provider: "claude", Mode: session.ModeInteractive}
	s, err := svc.Create(ctx, opts, "key")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Create(ctx, opts, "key"); err != nil {
		t.Fatal(err)
	}
	refresh := func() {
		t.Helper()
		s, err = svc.Get(ctx, s.ID)
		if err != nil {
			t.Fatal(err)
		}
	}
	var evidence session.Observation
	change := func(state, reason string) {
		t.Helper()
		if err := svc.Transition(ctx, s.ReconcileState, state, reason, "worker", evidence); err != nil {
			t.Fatal(err)
		}
		refresh()
	}
	stale := s
	change(session.StateReady, "")
	if err := svc.Transition(ctx, stale.ReconcileState, session.StateReady, "", "worker", session.Observation{}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Interrupt(ctx, s.ReconcileState, "worker", evidence, time.Now()); err != nil {
		t.Fatal(err)
	}
	refresh()
	if err := svc.Restart(ctx, s.ReconcileState); err != nil {
		t.Fatal(err)
	}
	refresh()
	change(session.StateReady, "")
	controller.Reconciled(time.Second, true, true)
	scrape(t, m.Handler(http.NotFoundHandler()),
		`agenty_sessions{mode="interactive",provider="claude",state="ready"} 1`,
		`agenty_sessions_created_total{mode="interactive",provider="claude"} 1`,
		`agenty_storage_operation_duration_seconds_count{operation="insert"} 2`)
	scrape(t, handler,
		`agenty_worker_restarts_total{provider="claude",reason="interrupted"} 1`,
		`agenty_worker_startup_duration_seconds_count{mode="interactive",provider="claude"} 2`,
		`agenty_worker_recovery_duration_seconds_count{provider="claude"} 1`,
		"agenty_reconcile_queue_depth 3", "agenty_reconcile_errors_total 1", "agenty_reconcile_retries_total 1")
	if err := svc.Interrupt(ctx, s.ReconcileState, "worker", evidence, time.Now()); err != nil {
		t.Fatal(err)
	}
	refresh()
	if err := svc.Restart(ctx, s.ReconcileState); err != nil {
		t.Fatal(err)
	}
	refresh()
	change(session.StateStarting, "ImagePullBackOff")
	evidence.Failure = session.ImagePull
	change(session.StateFailed, "Worker startup timed out")
	scrape(t, handler, `agenty_worker_startup_failures_total{provider="claude",reason="image_pull"} 1`)
}

func TestOrderedReports(t *testing.T) {
	for _, mode := range []string{session.ModeInteractive, session.ModeOneShot} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			m, svc, store := setup(t)
			updates := make(chan string, 6)
			mux := http.NewServeMux()
			mux.HandleFunc("POST /internal/turns/{id}", turns.Handler(store, func(s session.ReportSource, r turns.Report) { m.Record(s, r); updates <- s.ID }))
			h := m.Handler(mux)
			s, err := svc.Create(ctx, session.Options{Provider: "codex", Mode: mode}, "")
			if err != nil {
				t.Fatal(err)
			}
			if mode == session.ModeOneShot {
				if _, err = svc.Submit(ctx, s.ID, "once", "secret"); err != nil {
					t.Fatal(err)
				}
				s, err = svc.Get(ctx, s.ID)
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := svc.Transition(ctx, s.ReconcileState, session.StateReady, "", "pod-uid", session.Observation{}); err != nil {
				t.Fatal(err)
			}
			body := fmt.Sprintf(`{"run_id":%q,"turn_id":7,"worker_id":"pod-uid","outcome":"completed","model":"gpt-6.2-sol","tokens":{"gpt-6.2-sol":{"input":123,"output":17}},"tools":[{"tool":"secret","outcome":"completed"}],"errors":["rate_limit","rate_limit"]}`, s.Run.ID)
			send := func(data string, want int) {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest("POST", "/internal/turns/"+s.ID, strings.NewReader(data)))
				if w.Code != want {
					t.Errorf("unexpected report response %d %s", w.Code, w.Body.String())
				}
			}
			send(strings.Replace(body, "pod-uid", "wrong", 1), 409)
			send(strings.Replace(body, `"input":123`, `"input":-123`, 1), 400)
			var group sync.WaitGroup
			for range 5 {
				group.Go(func() { send(body, 204) })
			}
			group.Wait()
			send(strings.Replace(body, `"turn_id":7`, `"turn_id":6`, 1), 204)
			if mode == session.ModeOneShot {
				if _, err := svc.Stop(ctx, s.ID); err != nil {
					t.Fatal(err)
				}
			}
			saved, err := svc.Get(ctx, s.ID)
			if err != nil || saved.EstimatedCostUSD == nil || *saved.EstimatedCostUSD != 0.000416 || saved.CostPartial {
				t.Fatalf("expected a single charge for 123 input and 17 output tokens, got %+v, %v", saved, err)
			}
			if len(updates) != 1 || <-updates != s.ID {
				t.Fatal("expected one live update for the accepted report")
			}
			text := scrape(t, h,
				fmt.Sprintf(`agenty_turns_total{mode="%s",model="gpt-6.2-sol",outcome="completed",provider="codex"} 1`, mode),
				`agenty_tokens_total{model="gpt-6.2-sol",provider="codex",type="input"} 123`,
				`agenty_provider_errors_total{provider="codex",reason="rate_limit"} 1`,
				`agenty_tool_calls_total{outcome="completed",provider="codex",tool="other"} 1`)
			for _, bad := range []string{s.ID, s.Run.ID, "pod-uid", "secret"} {
				if strings.Contains(text, bad) {
					t.Error("unbounded metric label", bad)
				}
			}
			if fresh, err := store.AdvanceReport(ctx, s.ID, s.Run.ID, "pod-uid", 7, session.CostUpdate{}); err != nil || fresh {
				t.Fatal("duplicate report", err)
			}
		})
	}
}

func TestLegacyTimingFieldsIgnored(t *testing.T) {
	m := NewAPI()
	var report turns.Report
	// Old workers can still send timing fields alongside tool outcomes.
	decoder := json.NewDecoder(strings.NewReader(`{"duration":5,"first":0.25,"tools":[
		{"tool":"shell","outcome":"completed","duration":2},
		{"tool":"shell","outcome":"failed"}
	]}`))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&report); err != nil {
		t.Fatal(err)
	}
	m.Record(session.ReportSource{Provider: "codex"}, report)
	body := scrape(t, m.Handler(http.NotFoundHandler()),
		`agenty_tool_calls_total{outcome="completed",provider="codex",tool="shell"} 1`,
		`agenty_tool_calls_total{outcome="failed",provider="codex",tool="shell"} 1`)
	for _, name := range []string{"agenty_tool_duration_seconds", "agenty_turn_duration_seconds", "agenty_time_to_first_response_seconds"} {
		if strings.Contains(body, name) {
			t.Errorf("unexpected histogram %s", name)
		}
	}
}

func TestHTTPAndSSE(t *testing.T) {
	m, _, _ := setup(t)
	public := http.NewServeMux()
	var h http.Handler
	public.HandleFunc("GET /sessions/{id}/events", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintln(w, "data: test")
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Fatal(err)
		}
		scrape(t, h, "agenty_sse_connections 1")
	})
	h = m.Handler(public)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/sessions/private-id/events", nil))
	if !w.Flushed {
		t.Fatal("stream was buffered")
	}
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/private-id", nil))
	body := scrape(t, h, "agenty_sse_connections 0", `agenty_http_requests_total{code="200",route="GET /sessions/{id}/events"} 1`,
		`agenty_http_request_duration_seconds_count{route="unmatched"} 1`)
	if strings.Contains(body, "private-id") || strings.Contains(body, `agenty_http_request_duration_seconds_count{route="GET /sessions/{id}/events"}`) {
		t.Fatal("invalid HTTP metrics")
	}
}

func TestRecoveryTimerSurvivesControllerChange(t *testing.T) {
	_, svc, _ := setup(t)
	a := NewController(func() int { return 0 })
	svc.Lifecycle.OnTransition = a.Transition
	ctx := t.Context()
	s, err := svc.Create(ctx, session.Options{Mode: session.ModeInteractive, Provider: "codex"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.Interrupt(ctx, s.ReconcileState, "worker", session.Observation{}, time.Now()); err != nil {
		t.Fatal(err)
	}
	s, err = svc.Get(ctx, s.ID)
	if err != nil || s.RecoveryStarted == "" {
		t.Fatal(s, err)
	}
	if err = svc.Restart(ctx, s.ReconcileState); err != nil {
		t.Fatal(err)
	}
	b := NewController(func() int { return 0 })
	replacement := *svc.Lifecycle
	replacement.OnTransition = b.Transition
	latest, err := replacement.GetForReconcile(ctx, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err = replacement.Transition(ctx, latest, session.StateReady, "", "new", session.Observation{}); err != nil {
		t.Fatal(err)
	}
	scrape(t, b.Handler(http.NotFoundHandler()), `agenty_worker_recovery_duration_seconds_count{provider="codex"} 1`)
	if strings.Contains(scrape(t, a.Handler(http.NotFoundHandler())), "agenty_worker_recovery_duration_seconds_count") {
		t.Fatal("double counted recovery")
	}
	s, err = svc.Get(ctx, s.ID)
	if err != nil || s.RecoveryStarted != "" {
		t.Fatal(s, err)
	}
}

func TestRoleSpecificCollectors(t *testing.T) {
	public := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	for role, h := range map[string]http.Handler{
		"api":        NewAPI().Handler(public),
		"controller": NewController(func() int { return 1 }).Handler(public),
	} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/healthz", nil))
		body := scrape(t, h)
		if strings.Contains(body, "agenty_reconcile_queue_depth") != (role == "controller") ||
			strings.Contains(body, "agenty_http_requests_total") != (role == "api") {
			t.Fatal(role)
		}
	}
}
