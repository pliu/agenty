package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/provider"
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
	app := &App{Sessions: session.New(sessionLookup{sess: session.Session{ReconcileState: session.ReconcileState{
		ID: "example", Mode: session.ModeOneShot, State: session.StateReady, Run: session.Run{ID: "current-run", WorkerID: "current-pod"}},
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

var testProviders = []provider.Info{{ID: "fixture", Name: "Fixture"}}

func TestProviderCatalogDrivesValidation(t *testing.T) {
	app := App{Sessions: session.New(database(t, testdb.URL(t))), Providers: testProviders}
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
	app := App{Sessions: session.New(database(t, testdb.URL(t))), Providers: testProviders}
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

// Unit tests also exercise internal one-shot operations without browser login.
func (a *App) endpoints() http.Handler {
	router := http.NewServeMux()
	a.sessionRoutes(router, func(*http.Request, session.Access) bool { return true })
	return router
}
