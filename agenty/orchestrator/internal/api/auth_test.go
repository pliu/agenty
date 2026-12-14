package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
)

const origin = "http://127.0.0.1:8080"

func testIssuer(t *testing.T) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		base := "http://" + r.Host
		json.NewEncoder(w).Encode(map[string]string{
			"issuer": base, "authorization_endpoint": base + "/authorize",
			"token_endpoint": base + "/token", "jwks_uri": base + "/keys",
		})
	}))
	t.Cleanup(server.Close)
	return server.URL
}

type loginStore struct {
	auth.Store
	issuer, subject string
}

func (s loginStore) Login(context.Context, string) (auth.User, error) {
	u := auth.User{Issuer: s.issuer, Subject: s.subject, Name: "Shared display name", Expires: time.Now().Add(time.Hour)}
	if s.subject != "guest" {
		u.Groups = []string{"developers"}
	}
	return u, nil
}

func binding(issuer, user string) session.Binding {
	return session.Binding{Issuer: issuer, Subject: user, Profile: "interactive-developer"}
}

func signedIn(t *testing.T, a *App, issuer, user string) http.Handler {
	t.Helper()
	login, err := auth.New(t.Context(), auth.Config{PublicURL: origin, Issuer: issuer, ClientID: "agenty", ClientSecret: "fixture"}, loginStore{issuer: issuer, subject: user})
	if err != nil {
		t.Fatal(err)
	}
	app := *a
	app.Auth = login
	app.Profile = profile.Interactive([]string{"developers"})
	handler := app.Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user != "" {
			r.AddCookie(&http.Cookie{Name: "agenty_login", Value: "fixture"})
		}
		if r.Header.Get("Origin") == "" {
			r.Header.Set("Origin", origin)
		}
		handler.ServeHTTP(w, r)
	})
}

func TestIsolation(t *testing.T) {
	db := database(t, testdb.URL(t))
	app := &App{Sessions: session.New(db), Runtime: catalog{}}
	issuer := testIssuer(t)
	a, b := signedIn(t, app, issuer, "test1"), signedIn(t, app, issuer, "test2")
	guest, anon := signedIn(t, app, issuer, "guest"), signedIn(t, app, issuer, "")
	request := func(h http.Handler, method, path, body string, status int) string {
		t.Helper()
		w := httptest.NewRecorder()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Idempotency-Key", "same-key")
		h.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s %s got %d %s", method, path, w.Code, w.Body)
		}
		return w.Body.String()
	}
	const base = "/api/sessions"
	const create = `{"provider":"fixture","profile":"interactive-developer"}`
	for _, path := range []string{"/api/me", "/api/providers", base, base + "/events", base + "/secret/messages"} {
		request(anon, "GET", path, "", 401)
	}
	request(guest, "POST", base, create, 403)
	if !strings.Contains(request(guest, "GET", "/api/me", "", 200), `"profiles":[]`) {
		t.Fatal("unexpected profile")
	}
	for _, body := range []string{`{"provider":"fixture","profile":"debug"}`, `{"provider":"fixture","subject":"test2"}`, `{"provider":"fixture","mode":"one-shot"}`, `{"provider":"fixture","policy":"bypass"}`} {
		request(a, "POST", base, body, 400)
	}
	launch := func(h http.Handler) string {
		t.Helper()
		body := request(h, "POST", base, create, 202)
		var item session.Summary
		if err := json.Unmarshal([]byte(body), &item); err != nil || item.ID == "" || item.Profile != "interactive-developer" || item.Policy != "ask" || item.Mode != "interactive" || strings.Contains(body, issuer) {
			t.Fatal(body)
		}
		return item.ID
	}
	id1, id2 := launch(a), launch(b)
	if id1 == id2 || launch(a) != id1 {
		t.Fatal("idempotency crossed owners")
	}
	for _, binding := range []session.Binding{{}, {Issuer: "https://elsewhere", Subject: "test1", Profile: "interactive-developer"}, {Issuer: issuer, Subject: "test1", Profile: "other"}} {
		item, err := app.Sessions.Create(t.Context(), session.Options{Binding: binding, Provider: "fixture", Title: "hidden"}, "")
		if err != nil {
			t.Fatal(err)
		}
		request(a, "GET", base+"/"+item.ID, "", 404)
	}
	list := request(a, "GET", base, "", 200)
	if strings.Contains(list, id2) || !strings.Contains(list, id1) || strings.Contains(list, "hidden") {
		t.Fatal(list)
	}
	path := base + "/" + id1
	request(a, "GET", path, "", 200)
	for method, paths := range map[string][]string{
		"GET":   {"", "/messages", "/events", "/requests", "/runs"},
		"POST":  {"/stop", "/start", "/history", "/delete", "/messages", "/interrupt", "/runs", "/requests/123"},
		"PATCH": {""},
	} {
		for _, suffix := range paths {
			request(b, method, path+suffix, "", 404)
		}
	}
	r := httptest.NewRequest("POST", path+"/stop", nil)
	r.Header.Set("Origin", "https://elsewhere")
	rec := httptest.NewRecorder()
	a.ServeHTTP(rec, r)
	if rec.Code != 403 {
		t.Fatal(rec.Code)
	}
	request(a, "POST", path+"/stop", "", 202)
}
