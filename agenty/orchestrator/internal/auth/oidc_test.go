package auth_test

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"golang.org/x/oauth2"

	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
	"github.com/pliu/agenty/agenty/orchestrator/internal/storage/postgres"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
)

func TestRejectIncompleteOrInsecureConfiguration(t *testing.T) {
	for _, c := range []auth.Config{
		{},
		{PublicURL: "http://app.example", Issuer: "https://id.example", ClientID: "app", ClientSecret: "secret"},
		{PublicURL: "https://app.example", Issuer: "http://id.example", ClientID: "app", ClientSecret: "secret"},
		{PublicURL: "https://app.example", Issuer: "https://app.example/agenty-idp", ClientID: "app", ClientSecret: "secret", LocalDexURL: "http://dex"},
	} {
		if _, err := auth.New(t.Context(), c, nil); err == nil {
			t.Fatal("accepted insecure config")
		}
	}
}

// The fake issuer signs real ID tokens. Two independent API replicas share
// only their PostgreSQL schema, including single-use flows and revocations.
func TestBrowserLogin(t *testing.T) {
	dsn := testdb.URL(t)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, nil)
	if err != nil {
		t.Fatal(err)
	}
	provider := http.NewServeMux()
	server := httptest.NewServer(provider)
	defer server.Close()
	issuer := server.URL
	provider.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]string{"issuer": issuer, "authorization_endpoint": issuer + "/authorize", "token_endpoint": issuer + "/token", "jwks_uri": issuer + "/keys"})
	})
	provider.HandleFunc("GET /keys", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey}}})
	})
	provider.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		id, secret, _ := r.BasicAuth()
		fields := strings.Split(r.FormValue("code"), ".")
		if id != "app" || secret != "secret" || len(fields) != 3 || fields[1] != oauth2.S256ChallengeFromVerifier(r.FormValue("code_verifier")) {
			http.Error(w, "bad exchange", 400)
			return
		}
		claims := map[string]any{"iss": issuer, "sub": "subject", "aud": id, "exp": time.Now().Add(time.Hour).Unix(), "nonce": fields[0], "name": "Test", "groups": []string{"developers"}}
		switch fields[2] {
		case "audience":
			claims["aud"] = "elsewhere"
		case "nonce":
			claims["nonce"] = "wrong"
		case "expired":
			claims["exp"] = 1
		case "issuer":
			claims["iss"] = "https://other.example"
		case "subject":
			delete(claims, "sub")
		}
		payload, _ := json.Marshal(claims)
		token, err := signer.Sign(payload)
		if err != nil {
			t.Error(err)
			return
		}
		signed, err := token.CompactSerialize()
		if err != nil {
			t.Error(err)
			return
		}
		if fields[2] == "signature" {
			signed += "x"
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"id_token": signed, "access_token": "discard"})
	})
	const origin = "https://app.example"
	replica := func() http.Handler {
		db, err := postgres.Open(dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		s, err := auth.New(t.Context(), auth.Config{PublicURL: origin, Issuer: issuer, ClientID: "app", ClientSecret: "secret", RequestGroups: true}, db)
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		s.Routes(mux)
		mux.Handle("GET /me", s.Require(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			user := auth.Current(r)
			if user.Subject != "subject" || user.Name != "Test" || len(user.Groups) != 1 || user.Groups[0] != "developers" {
				t.Error("invalid user")
			}
			w.WriteHeader(200)
		})))
		return mux
	}
	first, second := replica(), replica()
	call := func(h http.Handler, method, path string, cookie *http.Cookie, status int) *http.Response {
		t.Helper()
		r := httptest.NewRequest(method, path, nil)
		r.Header.Set("Origin", origin)
		if cookie != nil {
			r.AddCookie(cookie)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("expected %d, got %d", status, w.Code)
		}
		return w.Result()
	}
	for _, test := range []string{"audience", "nonce", "expired", "issuer", "subject", "signature", "success"} {
		res := call(first, "GET", "/agenty/auth/login", nil, 303)
		loc, err := res.Location()
		if err != nil {
			t.Fatal(err)
		}
		q := loc.Query()
		flow := res.Cookies()[0]
		if q.Get("code_challenge_method") != "S256" || q.Get("nonce") == "" || q.Get("state") == "" || q.Get("redirect_uri") != origin+"/agenty/auth/callback" || !strings.Contains(q.Get("scope"), "groups") {
			t.Fatal("incomplete authorization request")
		}
		path := "/agenty/auth/callback?state=" + url.QueryEscape(q.Get("state")) + "&code=" + q.Get("nonce") + "." + q.Get("code_challenge") + "." + test
		call(second, "GET", path, &http.Cookie{Name: flow.Name, Value: "wrong"}, 401)
		if test != "success" {
			call(second, "GET", path, flow, 401)
			continue
		}
		result := call(second, "GET", path, flow, 303)
		call(first, "GET", path, flow, 401)
		var login *http.Cookie
		for _, c := range result.Cookies() {
			if c.Name == "__Host-agenty_login" {
				login = c
			}
		}
		if login == nil || !login.Secure || !login.HttpOnly || login.SameSite != http.SameSiteLaxMode || login.MaxAge > 3600 || login.MaxAge <= 0 {
			t.Fatal("invalid browser cookie")
		}
		call(first, "GET", "/me", login, 200)
		call(second, "POST", "/agenty/auth/logout", login, 204)
		call(first, "GET", "/me", login, 401)
	}
}
