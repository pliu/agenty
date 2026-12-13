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

	"github.com/pliu/agenty/agenty/orchestrator/internal/controller"
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

type readyWorker struct{ runtime.WorkerRuntime }

func (readyWorker) Observe(context.Context, session.Session) (*runtime.Worker, error) {
	return &runtime.Worker{ID: "pod-a", Address: "127.0.0.1:8080", State: session.StateReady}, nil
}
func TestQueuedRunSurvivesRestartAndLostAcknowledgment(t *testing.T) {
	ctx := context.Background()
	dsn := testdb.URL(t)
	db := database(t, dsn)
	s := session.New(db, nil)
	sess, err := s.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeOneShot, Title: "example"}, "")
	if err != nil {
		t.Fatal(err)
	}
	app := &App{Sessions: s, Worker: worker.New()}
	defer app.Worker.Transport.CloseIdleConnections()
	handler := app.Handler()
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
	app.Sessions = session.New(database(t, dsn), nil)
	get := func() session.Session {
		t.Helper()
		current, err := app.Sessions.Get(ctx, sess.ID)
		if err != nil {
			t.Fatal(err)
		}
		return current
	}
	if current := get(); current.Run.Pending != "private prompt" || current.Policy != session.PolicyUnattended {
		t.Fatal("lost pending run")
	}
	if err := app.Sessions.Transition(ctx, get(), session.StateReady, "", "pod-a"); err != nil {
		t.Fatal(err)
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
	reconciler := controller.Reconciler{Sessions: app.Sessions, Sender: app.Worker, Runtime: readyWorker{}}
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
	if err := app.Sessions.Transition(ctx, current, session.StateStopped, "", ""); err != nil {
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
	if err := app.Sessions.Remove(ctx, deleting); err != nil {
		t.Fatal(err)
	}
	if runs, err := app.Sessions.Runs(ctx, sess.ID); err != nil || len(runs) != 0 {
		t.Fatal("leaked run history")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }
