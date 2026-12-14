package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/storage/postgres"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
)

func database(t *testing.T, dsn string) *postgres.Store {
	t.Helper()
	db, err := postgres.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

type sessionLookup struct {
	session.SessionStore
	sess session.Session
}

func (s sessionLookup) Summary(_ context.Context, id string) (session.Summary, error) {
	if id != s.sess.ID {
		return session.Summary{}, session.ErrNotFound
	}
	return s.sess.Summary(), nil
}

func TestSessionLookupThroughStoreInterface(t *testing.T) {
	app := &App{Sessions: session.New(sessionLookup{sess: session.Session{
		ID: "example", Mode: session.ModeOneShot, State: session.StateReady, Run: session.Run{ID: "current-run", WorkerID: "current-pod"},
	}})}
	handler := app.endpoints()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/sessions/example", nil))

	var sess session.Session
	if err := json.Unmarshal(response.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || sess.ID != "example" || sess.Run.ID != "current-run" || strings.Contains(response.Body.String(), "current-pod") {
		t.Fatalf("expected the ready session with its run ID, got %d %s", response.Code, response.Body)
	}

	response = httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/sessions/missing", nil))
	if response.Code != http.StatusNotFound {
		t.Fatalf("expected missing session to return 404, got %d", response.Code)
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
	if err = session.NewLifecycle(testdb.Controller(database(t, dsn))).Remove(ctx, deleting); err != nil {
		t.Fatal(err)
	}
	check("removed", sess.ID)
	app.Profiles.Replace(nil)
	check("profiles", "[]")
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("event stream did not close")
	}
}

type catalog struct{ runtime.Directory }

func (catalog) Providers() []runtime.Provider {
	return []runtime.Provider{{ID: "fixture", Name: "Fixture"}}
}

func TestProviderCatalogDrivesValidation(t *testing.T) {
	app := App{Sessions: session.New(database(t, testdb.URL(t))), Runtime: catalog{}}
	handler := signedIn(t, &app, testIssuer(t), "test1")
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, httptest.NewRequest("GET", "/api/providers", nil))
	if res.Code != 200 || strings.TrimSpace(res.Body.String()) != `[{"id":"fixture","name":"Fixture"}]` {
		t.Fatal(res.Body)
	}
	for id, want := range map[string]int{"fixture": 202, "codex": 400, "unknown": 400} {
		req := httptest.NewRequest("POST", "/api/sessions", strings.NewReader(`{"provider":"`+id+`"}`))
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != want {
			t.Fatal(id, res.Code, res.Body)
		}
	}
}

func TestSessionPolicy(t *testing.T) {
	app := App{Sessions: session.New(database(t, testdb.URL(t))), Runtime: catalog{}}
	handler := signedIn(t, &app, testIssuer(t), "test1")
	for _, tc := range []struct {
		mode, policy, want string
	}{
		{"interactive", "", "ask"},
		{"interactive", "bypass", ""},
		{"one-shot", "", ""},
		{"one-shot", "bypass", ""},
		{"one-shot", "ask", ""},
		{"one-shot", "unattended", ""},
		{"one-shot", "invalid", ""},
	} {
		body := `{"provider":"fixture","mode":"` + tc.mode + `","policy":"` + tc.policy + `"}`
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, httptest.NewRequest("POST", "/api/sessions", strings.NewReader(body)))
		if tc.want == "" {
			if res.Code != http.StatusBadRequest {
				t.Errorf("%s should be rejected, got %d", body, res.Code)
			}
			continue
		}
		var got session.Session
		if res.Code != http.StatusAccepted || json.Unmarshal(res.Body.Bytes(), &got) != nil || got.Policy != tc.want {
			t.Errorf("%s expected policy %s, got %d %s", body, tc.want, res.Code, res.Body)
		}
	}
}

func TestEmbeddedUIAssets(t *testing.T) {
	handler := (&App{}).Handler()
	for _, path := range []string{"", "app.js", "state.js", "submissions.js", "api.js", "render.js", "streams.js", "style.css", "vendor/markdown-it-15.0.3.min.js"} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest("GET", "/agenty/"+path, nil))
		if response.Header().Get("Cache-Control") != "no-cache" {
			t.Errorf("cacheable UI asset %q", path)
		}
		if response.Code != http.StatusOK || response.Body.Len() == 0 {
			t.Errorf("asset %q returned %d with %d bytes", path, response.Code, response.Body.Len())
		}
	}
}

type summaryCounter struct {
	session.SessionStore
	reads int
	fail  int
}

func (s *summaryCounter) Summary(ctx context.Context, id string) (session.Summary, error) {
	s.reads++
	if s.reads <= s.fail {
		return session.Summary{}, context.DeadlineExceeded
	}
	return session.Summary{ID: id}, nil
}
func TestUpdatesFetchOncePerChange(t *testing.T) {
	updates := Updates{}
	store := &summaryCounter{}
	svc := session.New(store)
	updates.Publish(t.Context(), svc, "idle")
	first, closeFirst := updates.subscribe()
	defer closeFirst()
	second, closeSecond := updates.subscribe()
	defer closeSecond()
	updates.Publish(t.Context(), svc, "shared")
	if store.reads != 1 || len(first) != 1 || len(second) != 1 || <-first != <-second {
		t.Fatal(store.reads)
	}
	updates.Reset()
	if _, ok := <-first; ok {
		t.Fatal("subscriber survived reset")
	}
}

func TestFailedSummaryForcesFreshSnapshot(t *testing.T) {
	updates := Updates{}
	store := &summaryCounter{fail: 1}
	ch, unsubscribe := updates.subscribe()
	defer unsubscribe()
	updates.Publish(t.Context(), store, "failed")
	if store.reads != 1 {
		t.Fatalf("expected one lookup, got %d", store.reads)
	}
	select {
	case _, open := <-ch:
		if open {
			t.Fatal("published a failed lookup")
		}
	default:
		t.Fatal("stream still open after failed lookup")
	}
	next, closeNext := updates.subscribe()
	defer closeNext()
	updates.Publish(t.Context(), store, "next")
	if len(next) != 1 || (<-next).value.(session.Summary).ID != "next" {
		t.Fatal("lost update after reconnect")
	}
}

// Unit tests also exercise internal one-shot operations without browser login.
func (a *App) endpoints() http.Handler {
	router := http.NewServeMux()
	a.sessionRoutes(router, func(*http.Request, session.Summary) bool { return true })
	return router
}
