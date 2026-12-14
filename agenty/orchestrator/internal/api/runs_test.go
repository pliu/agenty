package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/controller"
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

type readyWorker struct{ runtime.WorkerRuntime }

func TestPromptBodyLimit(t *testing.T) {
	db := database(t, testdb.URL(t))
	svc := session.New(db)
	client := worker.New()
	defer client.Transport.CloseIdleConnections()
	h := (&App{Sessions: svc, Runtime: runtime.StoredDirectory{}, Worker: client}).endpoints()
	const limit = 1 << 20
	body := `{"text":"` + strings.Repeat("x", limit-len(`{"text":""}`)) + `"}`
	client.Transport.RegisterProtocol("http", roundTripFunc(func(req *http.Request) (*http.Response, error) {
		got, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		if string(got) != body {
			t.Fatalf("unexpected worker request of %d bytes", len(got))
		}
		return &http.Response{StatusCode: 202, Body: io.NopCloser(strings.NewReader(`{"turn_id":1}`))}, nil
	}))
	for _, mode := range []string{session.ModeInteractive, session.ModeOneShot} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			s, err := svc.Create(ctx, session.Options{Provider: "codex", Mode: mode}, "")
			if err != nil {
				t.Fatal(err)
			}
			path := "/api/sessions/" + s.ID
			if mode == session.ModeInteractive {
				if err := session.NewLifecycle(testdb.Controller(db)).Observe(ctx, s, session.StateReady, "", "pod", "127.0.0.1:8080"); err != nil {
					t.Fatal(err)
				}
				path += "/messages"
			} else {
				path += "/runs"
			}
			check := func(data string, chunked bool, want int) {
				t.Helper()
				req := httptest.NewRequest("POST", path, strings.NewReader(data))
				req.Header.Set("Idempotency-Key", "test")
				if chunked {
					req.ContentLength = -1
				}
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)
				if w.Code != want {
					t.Fatalf("got %d, want %d: %s", w.Code, want, w.Body)
				}
			}
			check(body+" ", false, 413)
			check(body+" ", true, 413)
			if mode == session.ModeOneShot {
				// A literal line separator expands to six bytes when Go marshals it.
				check(strings.Replace(body, "xxx", "\u2028", 1), false, 413)
			}
			check(body, false, 202)
			if mode == session.ModeOneShot {
				stored, err := svc.Get(ctx, s.ID)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := client.Send(ctx, "127.0.0.1:8080", "pod", stored.Run.ID, stored.Run.Pending); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func (r readyWorker) Refresh(ctx context.Context, s session.Session) (*runtime.Worker, error) {
	return r.Observe(ctx, s)
}

func (readyWorker) Observe(context.Context, session.Session) (*runtime.Worker, error) {
	return &runtime.Worker{ID: "pod-a", Address: "127.0.0.1:8080", State: session.StateReady}, nil
}
func TestQueuedRunSurvivesRestartAndLostAcknowledgment(t *testing.T) {
	ctx := context.Background()
	dsn := testdb.URL(t)
	db := database(t, dsn)
	s := session.New(db)
	sess, err := s.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeOneShot, Title: "example"}, "")
	if err != nil {
		t.Fatal(err)
	}
	app := &App{Sessions: s, Worker: worker.New()}
	defer app.Worker.Transport.CloseIdleConnections()
	handler := app.endpoints()
	url := "/api/sessions/" + sess.ID + "/runs"
	submit := func() session.Run {
		t.Helper()
		recorder := httptest.NewRecorder()
		req := httptest.NewRequest("POST", url, strings.NewReader(`{"text":"private prompt"}`))
		req.Header.Set("Idempotency-Key", "request")
		handler.ServeHTTP(recorder, req)
		if recorder.Code != 202 || strings.Contains(recorder.Body.String(), "private prompt") {
			t.Fatalf("submission: %d %s", recorder.Code, recorder.Body)
		}
		var run session.Run
		if err := json.Unmarshal(recorder.Body.Bytes(), &run); err != nil {
			t.Fatal(err)
		}
		return run
	}
	run := submit()
	if run.Status != "queued" || run.ID == "" {
		t.Fatalf("unexpected queued run: %+v", run)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	app.Sessions = session.New(database(t, dsn))
	get := func() session.Session {
		t.Helper()
		current, err := app.Sessions.Get(ctx, sess.ID)
		if err != nil {
			t.Fatal(err)
		}
		return current
	}
	if current := get(); current.Run.Pending != "private prompt" || current.Policy != session.PolicyBypass {
		t.Fatal("lost pending run")
	}
	reconciler := controller.Reconciler{Check: testOwnership, Sessions: session.NewLifecycle(testdb.Controller(database(t, dsn))), Sender: app.Worker, Runtime: readyWorker{}}
	if err := reconciler.Reconcile(ctx, get()); err != nil {
		t.Fatal(err)
	}
	if get().Run.Address != "127.0.0.1:8080" {
		t.Fatal("worker endpoint not persisted")
	}
	var attempts int
	app.Worker.Transport.RegisterProtocol("http", roundTripFunc(func(req *http.Request) (*http.Response, error) {
		attempts++
		var input prompt
		if err := json.NewDecoder(req.Body).Decode(&input); err != nil {
			t.Fatal(err)
		}
		if req.Header.Get("Idempotency-Key") != run.ID || req.Header.Get("Agenty-Worker-UID") != "pod-a" || input.Text != "private prompt" {
			t.Fatal("dispatch changed across retries")
		}
		if attempts == 1 {
			return nil, io.ErrUnexpectedEOF
		}
		return &http.Response{StatusCode: 202, Body: io.NopCloser(strings.NewReader(`{"turn_id":17}`))}, nil
	}))

	if err := reconciler.Reconcile(ctx, get()); err == nil {
		t.Fatal("expected lost acknowledgment")
	}
	if err := reconciler.Reconcile(ctx, get()); err != nil {
		t.Fatal(err)
	}
	current := get()
	if current.Run.Pending != "" || current.Run.TurnID != 17 || current.Run.Status != "running" {
		t.Fatal("missing worker acknowledgment")
	}
	current.Run.Finish("completed")
	if err := session.NewLifecycle(testdb.Controller(database(t, dsn))).Transition(ctx, current, session.StateStopped, "", ""); err != nil {
		t.Fatal(err)
	}
	if retry := submit(); retry.ID != run.ID || retry.Status != "completed" {
		t.Fatalf("unexpected replay %+v", retry)
	}
	if _, err := app.Sessions.Submit(ctx, sess.ID, "request", "different"); !errors.Is(err, session.ErrIdempotencyConflict) {
		t.Fatal(err)
	}
	if _, err := app.Sessions.Submit(ctx, sess.ID, "followup", "next"); err != nil {
		t.Fatal(err)
	}
	runs, err := app.Sessions.Runs(ctx, sess.ID)
	if err != nil || len(runs) != 2 || runs[1].TurnID != 17 || runs[1].FinishedAt == "" {
		t.Fatalf("run history: %+v %v", runs, err)
	}
	deleting, err := app.Sessions.MarkDeleting(ctx, sess.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := session.NewLifecycle(testdb.Controller(database(t, dsn))).Remove(ctx, deleting); err != nil {
		t.Fatal(err)
	}
	if runs, err := app.Sessions.Runs(ctx, sess.ID); err != nil || len(runs) != 0 {
		t.Fatal("leaked run history")
	}
}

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
	api := App{Sessions: session.New(database(t, dsn)), Runtime: runtime.StoredDirectory{}, Worker: client}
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
	if err := r.Reconcile(ctx, s); err != nil {
		t.Fatal(err)
	}
	check("", 200)
	check("/messages", 200)
	if _, err := svc.Stop(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	check("/messages", 409)
}

func TestOneShotOnlyUsesDurableSubmission(t *testing.T) {
	db := database(t, testdb.URL(t))
	svc := session.New(db)
	s, err := svc.Create(t.Context(), session.Options{Provider: "codex", Mode: session.ModeOneShot}, "")
	if err != nil {
		t.Fatal(err)
	}
	h := (&App{Sessions: svc}).endpoints()
	old := httptest.NewRecorder()
	h.ServeHTTP(old, httptest.NewRequest("DELETE", "/api/sessions/"+s.ID, nil))
	if old.Code != http.StatusMethodNotAllowed {
		t.Fatal(old.Code)
	}
	for _, path := range []string{"/start", "/messages"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/api/sessions/"+s.ID+path, nil))
		if w.Code != http.StatusConflict {
			t.Fatal(path, w.Code)
		}
	}
	s, err = svc.Get(t.Context(), s.ID)
	if err != nil || s.Run.ID != "" || s.State != session.StateStopped {
		t.Fatal(s, err)
	}
}

func testOwnership(ctx context.Context, _ string) error { return ctx.Err() }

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
	if err = session.NewLifecycle(testdb.Controller(db)).PublishReader(ctx, s, reader); err != nil {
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
	if err = session.NewLifecycle(testdb.Controller(db)).PublishReader(ctx, s, reader); err != nil {
		t.Fatal(err)
	}
	request("POST", "/history", 503)
}

func TestStreamRequiresReadySubscription(t *testing.T) {
	app := App{Profiles: testProfiles(), Updates: &Updates{}, Runtime: runtime.StoredDirectory{Synced: func() bool { return false }}}
	w := httptest.NewRecorder()
	app.private().ServeHTTP(w, httptest.NewRequest("GET", "/api/sessions/events", nil))
	if w.Code != 503 {
		t.Fatal(w.Code)
	}
}
