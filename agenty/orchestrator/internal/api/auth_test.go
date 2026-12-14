package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/api/v1alpha1"
	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	return session.Binding{Identity: "delegated", Issuer: issuer, Subject: user, Profile: "interactive-developer"}
}

func signedIn(t *testing.T, a *App, issuer, user string) http.Handler {
	t.Helper()
	login, err := auth.New(t.Context(), auth.Config{PublicURL: origin, Issuer: issuer, ClientID: "agenty", ClientSecret: "fixture"}, loginStore{issuer: issuer, subject: user})
	if err != nil {
		t.Fatal(err)
	}
	app := *a
	app.Auth = login
	if app.Profiles == nil {
		app.Profiles = testProfiles()
	}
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
	const base = "/api/sessions"
	const create = `{"provider":"fixture","profile":"interactive-developer"}`
	for _, path := range []string{"/api/me", "/api/providers", base, base + "/events", base + "/secret/messages"} {
		profileRequest(t, anon, "GET", path, "", 401)
	}
	profileRequest(t, guest, "POST", base, create, 403)
	if !strings.Contains(profileRequest(t, guest, "GET", "/api/me", "", 200), `"profiles":[]`) {
		t.Fatal("unexpected profile")
	}
	for _, body := range []string{`{"provider":"fixture","profile":"debug"}`, `{"provider":"fixture","subject":"test2"}`, `{"provider":"fixture","mode":"one-shot"}`, `{"provider":"fixture","policy":"bypass"}`} {
		profileRequest(t, a, "POST", base, body, 400)
	}
	launch := func(h http.Handler) string {
		t.Helper()
		body := profileRequest(t, h, "POST", base, create, 202)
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
		profileRequest(t, a, "GET", base+"/"+item.ID, "", 404)
	}
	list := profileRequest(t, a, "GET", base, "", 200)
	if strings.Contains(list, id2) || !strings.Contains(list, id1) || strings.Contains(list, "hidden") {
		t.Fatal(list)
	}
	path := base + "/" + id1
	profileRequest(t, a, "GET", path, "", 200)
	for method, paths := range map[string][]string{
		"GET":   {"", "/messages", "/events", "/requests", "/runs"},
		"POST":  {"/stop", "/start", "/history", "/delete", "/messages", "/interrupt", "/runs", "/requests/123"},
		"PATCH": {""},
	} {
		for _, suffix := range paths {
			profileRequest(t, b, method, path+suffix, "", 404)
		}
	}
	r := httptest.NewRequest("POST", path+"/stop", nil)
	r.Header.Set("Origin", "https://elsewhere")
	rec := httptest.NewRecorder()
	a.ServeHTTP(rec, r)
	if rec.Code != 403 {
		t.Fatal(rec.Code)
	}
	profileRequest(t, a, "POST", path+"/stop", "", 202)
}

func testProfiles() *profile.Catalog {
	p := testProfile("interactive-developer", "developers")
	c := profile.NewCatalog(p.Name)
	c.Replace(profile.Set{p.Name: p})
	return c
}

func testProfile(id string, groups ...string) *v1alpha1.AgentProfile {
	return &v1alpha1.AgentProfile{
		ObjectMeta: metav1.ObjectMeta{Name: id},
		Spec:       v1alpha1.AgentProfileSpec{DisplayName: id, Identity: "delegated", Mode: session.ModeInteractive, Policy: session.PolicyAsk, AllowedGroups: groups},
	}
}

func TestDynamicProfiles(t *testing.T) {
	c := profile.NewCatalog("primary")
	db := database(t, testdb.URL(t))
	app := &App{Profiles: c, Sessions: session.New(db), Runtime: catalog{}}
	issuer := testIssuer(t)
	owner := signedIn(t, app, issuer, "test1")
	other := signedIn(t, app, issuer, "test2")
	const base = "/api/sessions"
	const create = `{"provider":"fixture","profile":"additional"}`
	profileRequest(t, owner, "GET", "/api/me", "", 503)
	c.Replace(profile.Set{})
	profileRequest(t, owner, "POST", base, create, 400)
	primary := testProfile("primary", "developers")
	extra := testProfile("additional", "developers")
	publish := func(p *v1alpha1.AgentProfile) {
		c.Replace(profile.Set{primary.Name: primary, p.Name: p})
	}
	publish(extra)
	me := profileRequest(t, owner, "GET", "/api/me", "", 200)
	if strings.Contains(me, "developers") || !strings.Contains(me, "additional") || strings.Index(me, "primary") > strings.Index(me, "additional") {
		t.Fatal(me)
	}
	launch := func(body string) session.Summary {
		t.Helper()
		var item session.Summary
		if err := json.Unmarshal([]byte(profileRequest(t, owner, "POST", base, body, 202)), &item); err != nil {
			t.Fatal(err)
		}
		return item
	}
	first, second := launch(`{"provider":"fixture"}`), launch(create)
	if first.Profile != "primary" || second.Profile != "additional" || first.ID == second.ID {
		t.Fatal(first, second)
	}
	list := profileRequest(t, owner, "GET", base, "", 200)
	if !strings.Contains(list, first.ID) || !strings.Contains(list, second.ID) {
		t.Fatal(list)
	}
	path := base + "/" + second.ID
	profileRequest(t, other, "GET", path, "", 404)
	publish(testProfile(extra.Name, "admins"))
	profileRequest(t, owner, "POST", base, create, 403)
	profileRequest(t, owner, "GET", path+"/messages", "", 409)
	list = profileRequest(t, owner, "GET", base, "", 200)
	if !strings.Contains(list, first.ID) || !strings.Contains(list, second.ID) {
		t.Fatal(list)
	}
	c.Replace(profile.Set{primary.Name: primary})
	profileRequest(t, owner, "GET", path, "", 200)
	profileRequest(t, owner, "POST", base, create, 400)
	profileRequest(t, other, "GET", path, "", 404)
	publish(extra)
	profileRequest(t, owner, "GET", path, "", 200)
	profileRequest(t, other, "GET", path, "", 404)
	c.Replace(nil)
	profileRequest(t, owner, "GET", path, "", 200)
	profileRequest(t, owner, "POST", base, create, 503)
	profileRequest(t, owner, "POST", path+"/stop", "", 202)
	current, err := app.Sessions.Get(t.Context(), second.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err = session.NewLifecycle(testdb.Controller(db)).Transition(t.Context(), current, session.StateStopped, "", ""); err != nil {
		t.Fatal(err)
	}
	profileRequest(t, owner, "POST", path+"/start", "", 202)
	restarted, err := app.Sessions.Get(t.Context(), second.ID)
	if err != nil || restarted.Run.ID == current.Run.ID || restarted.Binding != current.Binding || restarted.Mode != current.Mode || restarted.Policy != current.Policy {
		t.Fatal(restarted, err)
	}
	profileRequest(t, other, "GET", path, "", 404)
}

func profileRequest(t *testing.T, h http.Handler, method, path, body string, status int) string {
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
