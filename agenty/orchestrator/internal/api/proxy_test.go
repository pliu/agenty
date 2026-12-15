package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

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
	check("/messages", 409)
	r := controller.Reconciler{Check: testOwnership, Sessions: session.NewLifecycle(testdb.Controller(database(t, dsn))), Runtime: readyWorker{}}
	if err := r.Reconcile(ctx, s.ReconcileState); err != nil {
		t.Fatal(err)
	}
	check("", 200)
	check("/messages", 200)
	if _, err := svc.Stop(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	check("/messages", 409)
}

func TestHistoryIsReadOnlyAndNeverReplacesRun(t *testing.T) {
	ctx := t.Context()
	db := database(t, testdb.URL(t))
	svc := session.New(db)
	s, err := svc.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeOneShot}, "")
	if err != nil {
		t.Fatal(err)
	}
	if s.Summary().HistoryAvailable {
		t.Fatal("offered history without a claim")
	}
	if _, err := svc.RequestHistory(ctx, s.ID); !errors.Is(err, session.ErrNoHistory) {
		t.Fatal(err)
	}
	s.VolumeID = "claim"
	s.Run = session.Run{ID: "prior", StartedAt: s.CreatedAt, FinishedAt: s.CreatedAt, Status: session.RunCompleted, TurnID: 33}
	if ok, err := db.CompareAndSwap(ctx, s); err != nil || !ok {
		t.Fatal(err)
	}
	client := worker.New()
	defer client.Transport.CloseIdleConnections()
	client.Transport.RegisterProtocol("http", roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Header.Get("Agenty-Worker-UID") != "reader" || req.URL.Host != "reader:8080" || req.Method != "GET" {
			t.Fatal(req)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"messages":[]}`))}, nil
	}))
	handler := (&App{Sessions: svc, Worker: client}).endpoints()
	request := func(method, path string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(method, "/api/sessions/"+s.ID+path, nil))
		if w.Code != want {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	request("POST", "/history", 202)
	request("GET", "/messages", 503)
	s, err = svc.Get(ctx, s.ID)
	if err != nil || s.Reader.ID == "" {
		t.Fatal(err, s)
	}
	reader := s.Reader
	reader.Address = "reader:8080"
	reader.WorkerID = "reader"
	if err = session.NewLifecycle(testdb.Controller(db)).PublishReader(ctx, s.ReconcileState, reader); err != nil {
		t.Fatal(err)
	}
	request("GET", "/messages", 200)
	request("POST", "/messages", 409)
	request("GET", "/events", 409)
	s, err = svc.Get(ctx, s.ID)
	if err != nil || s.State != session.StateStopped || s.Run.ID != "prior" || s.Run.TurnID != 33 {
		t.Fatal(err, s)
	}
	reader.Until = time.Now().Add(-time.Second).UTC().Format(time.RFC3339Nano)
	if err = session.NewLifecycle(testdb.Controller(db)).PublishReader(ctx, s.ReconcileState, reader); err != nil {
		t.Fatal(err)
	}
	request("POST", "/history", 503)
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
		{"GET", "messages", 200}, {"POST", "messages", 200}, {"POST", "requests/a", 200}, {"POST", "requests/a%2Fb", 400}, {"POST", "interrupt", 200},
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
