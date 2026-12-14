package auth

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

type Config struct {
	PublicURL, Issuer, ClientID, ClientSecret string
	LocalDexURL                               string
	RequestGroups                             bool
}

type Server struct {
	config   Config
	origin   string
	secure   bool
	store    Store
	client   *http.Client
	oauth    oauth2.Config
	verifier *oidc.IDTokenVerifier
}

func validURL(raw string, origin bool) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || (origin && u.Path != "") {
		return false
	}
	return u.Scheme == "https" || u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "localhost" || u.Hostname() == "::1")
}

// Browsers omit default ports in Origin. Keep redirect and issuer URLs exact.
func browserOrigin(raw string) string {
	u, _ := url.Parse(raw)
	host := strings.ToLower(u.Host)
	if u.Scheme == "http" && u.Port() == "80" || u.Scheme == "https" && u.Port() == "443" {
		host = strings.TrimSuffix(host, ":"+u.Port())
	}
	return u.Scheme + "://" + host
}

func New(ctx context.Context, c Config, store Store) (*Server, error) {
	if !validURL(c.PublicURL, true) || !validURL(c.Issuer, false) || c.ClientID == "" || c.ClientSecret == "" {
		return nil, errors.New("configure AGENTY_PUBLIC_URL, OIDC_ISSUER, OIDC_CLIENT_ID and OIDC_CLIENT_SECRET (HTTPS required outside loopback)")
	}
	client := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	ctx = oidc.ClientContext(ctx, client)
	var p *oidc.Provider
	if c.LocalDexURL != "" {
		// Browser and pod have different loopback addresses. Trust only the configured
		// kind Service for exchange and keys, keeping the public issuer check intact.
		if !strings.HasPrefix(c.PublicURL, "http://") || c.Issuer != c.PublicURL+"/agenty-idp" {
			return nil, errors.New("local Dex requires a loopback HTTP origin")
		}
		p = (&oidc.ProviderConfig{IssuerURL: c.Issuer, AuthURL: c.Issuer + "/auth", TokenURL: c.LocalDexURL + "/token", JWKSURL: c.LocalDexURL + "/keys"}).NewProvider(ctx)
	} else {
		var err error
		p, err = oidc.NewProvider(ctx, c.Issuer)
		if err != nil {
			return nil, err
		}
		if !validURL(p.Endpoint().AuthURL, false) || !validURL(p.Endpoint().TokenURL, false) {
			return nil, errors.New("invalid OIDC endpoints")
		}
	}
	scopes := []string{oidc.ScopeOpenID, "profile"}
	if c.RequestGroups {
		scopes = append(scopes, "groups")
	}
	return &Server{
		config: c, origin: browserOrigin(c.PublicURL), secure: strings.HasPrefix(c.PublicURL, "https://"), store: store, client: client,
		oauth:    oauth2.Config{ClientID: c.ClientID, ClientSecret: c.ClientSecret, Endpoint: p.Endpoint(), RedirectURL: c.PublicURL + "/agenty/auth/callback", Scopes: scopes},
		verifier: p.Verifier(&oidc.Config{ClientID: c.ClientID}),
	}, nil
}

func (s *Server) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /agenty/auth/login", s.login)
	mux.HandleFunc("GET /agenty/auth/callback", s.callback)
	mux.Handle("POST /agenty/auth/logout", s.Require(http.HandlerFunc(s.logout)))
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	state, browser := random(), random()
	f := Flow{Verifier: oauth2.GenerateVerifier(), Nonce: random()}
	if err := s.store.SaveFlow(r.Context(), digest(browser+"."+state), f); err != nil {
		http.Error(w, "Login unavailable", 503)
		return
	}
	s.setCookie(w, flowCookie, browser, 5*time.Minute)
	http.Redirect(w, r, s.oauth.AuthCodeURL(state, oidc.Nonce(f.Nonce), oauth2.S256ChallengeOption(f.Verifier)), http.StatusSeeOther)
}

func (s *Server) callback(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	fail := func() { http.Error(w, "Sign-in failed. Return to Agenty and try again.", http.StatusUnauthorized) }
	browser, err := r.Cookie(s.cookieName(flowCookie))
	q := r.URL.Query()
	if err != nil || browser.Value == "" || q.Get("state") == "" || q.Get("code") == "" {
		fail()
		return
	}
	ctx, cancel := context.WithTimeout(oidc.ClientContext(r.Context(), s.client), 15*time.Second)
	defer cancel()
	f, err := s.store.TakeFlow(ctx, digest(browser.Value+"."+q.Get("state")))
	if err != nil || f.Verifier == "" {
		fail()
		return
	}
	s.setCookie(w, flowCookie, "", 0)
	token, err := s.oauth.Exchange(ctx, q.Get("code"), oauth2.VerifierOption(f.Verifier))
	if err != nil {
		fail()
		return
	}
	raw, _ := token.Extra("id_token").(string)
	id, err := s.verifier.Verify(ctx, raw)
	if err != nil || id.Nonce != f.Nonce || id.Subject == "" {
		fail()
		return
	}
	var claims struct {
		Name     string   `json:"name"`
		Username string   `json:"preferred_username"`
		Groups   []string `json:"groups"`
		Party    string   `json:"azp"`
	}
	if id.Claims(&claims) != nil || ((len(id.Audience) > 1 || claims.Party != "") && claims.Party != s.config.ClientID) {
		fail()
		return
	}
	u := User{Issuer: id.Issuer, Subject: id.Subject, Name: claims.Name, Groups: claims.Groups, Expires: id.Expiry}
	if u.Name == "" {
		u.Name = claims.Username
	}
	if u.Name == "" {
		u.Name = u.Subject
	}
	if limit := time.Now().Add(8 * time.Hour); u.Expires.After(limit) {
		u.Expires = limit
	}
	if !s.valid(u) {
		fail()
		return
	}
	if old, err := r.Cookie(s.cookieName(loginCookie)); err == nil {
		if s.store.Logout(ctx, digest(old.Value)) != nil {
			fail()
			return
		}
	}
	key := random()
	if s.store.SaveLogin(ctx, digest(key), u) != nil {
		fail()
		return
	}
	s.setCookie(w, loginCookie, key, time.Until(u.Expires))
	http.Redirect(w, r, "/agenty/", http.StatusSeeOther)
}
