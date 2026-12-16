package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/controller"
	"github.com/pliu/agenty/agenty/orchestrator/internal/history"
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
	h := (&App{Sessions: svc, Worker: client}).endpoints()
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
				if err := session.NewLifecycle(testdb.Controller(db)).Observe(ctx, s.ReconcileState, session.StateReady, "", "pod", "127.0.0.1:8080", ""); err != nil {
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
				if _, err := client.Send(ctx, session.Endpoint{Address: "127.0.0.1:8080", WorkerID: "pod"}, stored.Run.ID, stored.Run.Pending); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func (r readyWorker) Refresh(ctx context.Context, s runtime.WorkerRef) (*runtime.Worker, error) {
	return r.Observe(ctx, s)
}

func (readyWorker) Observe(context.Context, runtime.WorkerRef) (*runtime.Worker, error) {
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
	if _, err := reconciler.Step(ctx, get().ReconcileState, false); err != nil {
		t.Fatal(err)
	}
	if get().Run.Address != "127.0.0.1:8080" {
		t.Fatal("worker endpoint not persisted")
	}
	app.History = historyDatabase(t)
	write := historyWriter(t, app, sess.ID)
	var admitted int64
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
		// A worker calls back while the controller holds the admission lock.
		receipt := write(history.Write{RunID: run.ID, WorkerID: "pod-a", Key: run.ID, Attempt: strconv.Itoa(attempts), Prompt: input.Text}, 200)
		if attempts == 1 {
			if !receipt.Dispatch {
				t.Fatal("first prompt was not dispatched")
			}
			admitted = receipt.TurnID
			return nil, io.ErrUnexpectedEOF
		}
		if receipt.Dispatch || receipt.TurnID != admitted {
			t.Fatal("retried prompt dispatched twice")
		}
		body, _ := json.Marshal(receipt)
		return &http.Response{StatusCode: 202, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
	}))

	if _, err := reconciler.Step(ctx, get().ReconcileState, false); err == nil {
		t.Fatal("expected lost acknowledgment")
	}
	if _, err := reconciler.Step(ctx, get().ReconcileState, false); err != nil {
		t.Fatal(err)
	}
	current := get()
	if current.Run.Pending != "" || current.Run.TurnID != admitted || current.Run.Status != "running" {
		t.Fatal("missing worker acknowledgment")
	}
	current.Run.Finish("completed")
	if err := session.NewLifecycle(testdb.Controller(database(t, dsn))).Transition(ctx, current.ReconcileState, session.StateStopped, "", "", ""); err != nil {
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
	if err != nil || len(runs) != 2 || runs[1].TurnID != admitted || runs[1].FinishedAt == "" {
		t.Fatalf("run history: %+v %v", runs, err)
	}
	deleting, err := app.Sessions.MarkDeleting(ctx, sess.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := session.NewLifecycle(testdb.Controller(database(t, dsn))).Remove(ctx, deleting.ReconcileState); err != nil {
		t.Fatal(err)
	}
	if runs, err := app.Sessions.Runs(ctx, sess.ID); err != nil || len(runs) != 0 {
		t.Fatal("leaked run history")
	}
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
