package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
)

func TestStreamRequiresReadySubscription(t *testing.T) {
	app := App{Profiles: testProfiles(), Updates: &Updates{}, Ready: func() bool { return false }}
	w := httptest.NewRecorder()
	app.private().ServeHTTP(w, httptest.NewRequest("GET", "/api/sessions/events", nil))
	if w.Code != 503 {
		t.Fatal(w.Code)
	}
}

type eventRecorder struct {
	*httptest.ResponseRecorder
	frames chan string
}

func (rec *eventRecorder) Flush() {
	rec.frames <- rec.Body.String()
	rec.Body.Reset()
}

func TestSessionEventsSnapshotUpdatesAndRemoval(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	updates := &Updates{}
	dsn := testdb.URL(t)
	app := &App{Profiles: testProfiles(), Sessions: session.New(database(t, dsn)), Updates: updates}
	listener := database(t, dsn)
	synced := make(chan struct{}, 1)
	doneListening := make(chan error, 1)
	go func() {
		doneListening <- listener.ListenUpdates(ctx, func(id string) { updates.Publish(ctx, app.Sessions, id) }, func(ok bool) {
			if ok {
				synced <- struct{}{}
			}
		})
	}()
	defer func() { cancel(); <-doneListening }()
	select {
	case <-synced:
	case <-time.After(5 * time.Second):
		t.Fatal("listener timeout")
	}

	rec := &eventRecorder{httptest.NewRecorder(), make(chan string, 8)}
	req := httptest.NewRequestWithContext(ctx, "GET", "/api/sessions/events", nil)
	done := make(chan struct{})
	issuer := testIssuer(t)
	handler := signedIn(t, app, issuer, "test1")
	go func() {
		defer close(done)
		handler.ServeHTTP(rec, req)
	}()
	check := func(kind, want string) {
		t.Helper()
		select {
		case frame := <-rec.frames:
			if !strings.HasPrefix(frame, "event: "+kind+"\n") || !strings.Contains(frame, want) || strings.Contains(frame, "private prompt") {
				t.Fatalf("unexpected frame %s", frame)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for %s", kind)
		}
	}
	check("snapshot", "[]")
	check("profiles", "interactive-developer")
	other, err := app.Sessions.Create(ctx, session.Options{Binding: binding(issuer, "test2"), Provider: "claude", Title: "private prompt"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := testdb.Controller(listener).Delete(ctx, other.ID, other.Revision); err != nil || !ok {
		t.Fatal(err)
	}
	sess, err := app.Sessions.Create(ctx, session.Options{Binding: binding(issuer, "test1"), Provider: "claude", Title: "summary"}, "")
	if err != nil {
		t.Fatal(err)
	}
	check("session", sess.ID)
	app.Profiles.Replace(profile.Set{})
	check("profiles", "[]")
	if _, err = app.Sessions.SetTitle(ctx, sess.ID, "renamed", false); err != nil {
		t.Fatal(err)
	}
	check("session", "renamed")
	deleting, err := app.Sessions.MarkDeleting(ctx, sess.ID)
	if err != nil {
		t.Fatal(err)
	}
	check("session", `"status":"cancelled"`)
	if err = session.NewLifecycle(testdb.Controller(database(t, dsn))).Remove(ctx, deleting.ReconcileState); err != nil {
		t.Fatal(err)
	}
	check("removed", sess.ID)
	app.Profiles.Replace(nil)
	check("profiles", "null")
	app.Profiles.Replace(profile.Set{})
	check("profiles", "[]")
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("event stream did not close")
	}
}

func TestStreamCancellation(t *testing.T) {
	ctx, shutdown := context.WithCancel(t.Context())
	defer shutdown()
	app := App{Shutdown: ctx}
	app.stream(func(_ http.ResponseWriter, r *http.Request) {
		shutdown()
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
			t.Fatal("stream was not cancelled")
		}
	})(httptest.NewRecorder(), httptest.NewRequest("GET", "/stream", nil))
}
