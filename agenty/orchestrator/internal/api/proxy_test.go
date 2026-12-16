package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/controller"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestOtherReplicaProxiesByPersistedIdentity(t *testing.T) {
	ctx := t.Context()
	dsn := testdb.URL(t)
	svc := session.New(database(t, dsn))
	s, err := svc.Create(ctx, session.Options{Provider: "claude", Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	client := worker.New()
	defer client.Transport.CloseIdleConnections()
	api := App{Sessions: session.New(database(t, dsn)), Worker: client}
	client.Transport.RegisterProtocol("http", roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Header.Get("Agenty-Worker-UID") != "pod-a" || req.URL.Host != "127.0.0.1:8080" {
			t.Fatal("stale endpoint")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	}))
	h := api.endpoints()
	check := func(suffix string, code int) {
		t.Helper()
		resp := httptest.NewRecorder()
		h.ServeHTTP(resp, httptest.NewRequest("GET", "/api/sessions/"+s.ID+suffix, nil))
		if resp.Code != code || strings.Contains(resp.Body.String(), "127.0.0.1") || strings.Contains(resp.Body.String(), "pod-a") {
			t.Fatal(resp.Code, resp.Body)
		}
	}
	check("/requests", 409)
	r := controller.Reconciler{Check: testOwnership, Sessions: session.NewLifecycle(testdb.Controller(database(t, dsn))), Runtime: readyWorker{}}
	if _, err := r.Step(ctx, s.ReconcileState, false); err != nil {
		t.Fatal(err)
	}
	check("", 200)
	check("/requests", 200)
	if _, err := svc.Stop(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	check("/requests", 409)
}

type routeStore struct{ session.SessionStore }

func (routeStore) Route(context.Context, string) (session.Route, error) {
	return session.Route{State: session.StateReady, Worker: session.Endpoint{Address: "worker", WorkerID: "uid"}}, nil
}

func TestProxyOnlyForwardsRunHeaderForPrompts(t *testing.T) {
	app := App{Sessions: session.New(routeStore{}), Worker: worker.New()}
	defer app.Worker.Transport.CloseIdleConnections()
	app.Worker.Transport.RegisterProtocol("http", roundTripFunc(func(req *http.Request) (*http.Response, error) {
		want := ""
		if req.Method == "POST" && req.URL.Path == "/messages" {
			want = "run"
		}
		if got := req.Header.Get("Agenty-Run-ID"); got != want {
			t.Fatal(req.URL, got)
		}
		return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
	}))
	h := app.endpoints()
	for _, tc := range []struct {
		method, path string
		code         int
	}{
		{"GET", "requests", 200}, {"POST", "messages", 200}, {"POST", "requests/a", 200}, {"POST", "requests/a%2Fb", 400}, {"POST", "interrupt", 200},
	} {
		req := httptest.NewRequest(tc.method, "/api/sessions/id/"+tc.path, nil)
		req.Header.Set("Agenty-Run-ID", "run")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != tc.code {
			t.Fatal(tc, rec.Code)
		}
	}
}
