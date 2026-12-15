package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/metrics"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

func TestAuthenticatedRequestPattern(t *testing.T) {
	app := &App{Providers: testProviders}
	h := signedIn(t, app, testIssuer(t), "test1")
	for _, path := range []string{"/api/me", "/api/providers"} {
		r := httptest.NewRequest("GET", path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		if rec.Code != 200 || r.Pattern != "GET "+path {
			t.Errorf("GET %s status=%d pattern=%q", path, rec.Code, r.Pattern)
		}
	}
}

type streamStore struct {
	session.SessionStore
	route session.Route
}

func (s streamStore) Route(context.Context, string) (session.Route, error) { return s.route, nil }

func TestAbortedProxyRetainsRouteMetric(t *testing.T) {
	issuer := testIssuer(t)
	route := session.Route{State: session.StateReady, Access: session.Access{Binding: binding(issuer, "test1"), Mode: session.ModeInteractive, Policy: session.PolicyAsk}, Worker: session.Endpoint{Address: "fixture:8080", WorkerID: "pod"}}
	client := worker.New()
	defer client.Transport.CloseIdleConnections()
	client.Transport.RegisterProtocol("http", roundTripFunc(func(r *http.Request) (*http.Response, error) {
		reader, writer := io.Pipe()
		go func() {
			<-r.Context().Done()
			writer.CloseWithError(context.Canceled)
		}()
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: reader, ContentLength: -1}, nil
	}))
	app := &App{Sessions: session.New(streamStore{route: route}), Worker: client}
	handler := metrics.NewAPI().Handler(signedIn(t, app, issuer, "test1"))
	done := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(done)
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", server.URL+"/api/sessions/s/events", nil)
	res, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	res.Body.Close()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not close")
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	for _, sample := range []string{`agenty_http_requests_total{code="200",route="GET /api/sessions/{id}/events"} 1`, "agenty_sse_connections 0"} {
		if !strings.Contains(w.Body.String(), sample) {
			t.Error("missing metric", sample)
		}
	}
}
