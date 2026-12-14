// Package auth authenticates browser requests. It never forwards provider tokens.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"strings"
	"time"
)

type User struct {
	Issuer, Subject, Name string
	Groups                []string
	Expires               time.Time
}

type Flow struct {
	Verifier, Nonce string
}

type Store interface {
	SaveFlow(context.Context, string, Flow) error
	TakeFlow(context.Context, string) (Flow, error)
	SaveLogin(context.Context, string, User) error
	Login(context.Context, string) (User, error)
	Logout(context.Context, string) error
}

type userKey struct{}

func Current(r *http.Request) User {
	user, _ := r.Context().Value(userKey{}).(User)
	return user
}

func random() string {
	var b [32]byte
	rand.Read(b[:])
	return base64.RawURLEncoding.EncodeToString(b[:])
}

func digest(key string) string {
	sum := sha256.Sum256([]byte(key))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

const loginCookie = "agenty_login"
const flowCookie = "agenty_flow"

func (s *Server) cookieName(name string) string {
	if s.secure {
		return "__Host-" + name
	}
	return name
}

func (s *Server) setCookie(w http.ResponseWriter, name, value string, ttl time.Duration) {
	age := int(ttl.Seconds())
	if value == "" {
		age = -1
	}
	http.SetCookie(w, &http.Cookie{Name: s.cookieName(name), Value: value, Path: "/", Secure: s.secure, HttpOnly: true, SameSite: http.SameSiteLaxMode, MaxAge: age})
}

func (s *Server) valid(u User) bool {
	return u.Issuer == s.config.Issuer && u.Subject != "" && time.Now().Before(u.Expires)
}

func (s *Server) Require(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != "GET" && r.Method != "HEAD" && r.Header.Get("Origin") != s.config.PublicURL {
			http.Error(w, "Expected same-origin request", http.StatusForbidden)
			return
		}
		c, err := r.Cookie(s.cookieName(loginCookie))
		if err != nil || c.Value == "" {
			http.Error(w, "Sign in required", http.StatusUnauthorized)
			return
		}
		key := digest(c.Value)
		u, err := s.store.Login(r.Context(), key)
		if err != nil {
			http.Error(w, "Login unavailable", 503)
			return
		}
		if !s.valid(u) {
			http.Error(w, "Sign in required", 401)
			return
		}
		ctx, cancel := context.WithDeadline(context.WithValue(r.Context(), userKey{}, u), u.Expires)
		defer cancel()
		if strings.HasSuffix(r.URL.Path, "/events") {
			// Revocation must reach long-lived subscriptions on other replicas too.
			go s.watch(ctx, cancel, key)
		}
		authenticated := r.WithContext(ctx)
		next.ServeHTTP(w, authenticated)
		// The outer HTTP metrics middleware records the matched route pattern.
		r.Pattern = authenticated.Pattern
	})
}

func (s *Server) watch(ctx context.Context, cancel context.CancelFunc, key string) {
	tick := time.NewTicker(15 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			call, done := context.WithTimeout(ctx, 5*time.Second)
			u, err := s.store.Login(call, key)
			done()
			if err != nil || !s.valid(u) {
				cancel()
				return
			}
		}
	}
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request) {
	c, _ := r.Cookie(s.cookieName(loginCookie))
	if err := s.store.Logout(r.Context(), digest(c.Value)); err != nil {
		http.Error(w, "Sign out failed", 503)
		return
	}
	s.setCookie(w, loginCookie, "", 0)
	w.WriteHeader(http.StatusNoContent)
}
