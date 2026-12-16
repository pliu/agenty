package api

import (
	"net/http"

	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func principal(u auth.User) profile.Principal {
	return profile.Principal{Issuer: u.Issuer, Subject: u.Subject, Groups: u.Groups}
}

type accessCheck func(*http.Request, session.Access) bool

func allowed(r *http.Request, access session.Access) bool {
	return profile.Visible(principal(auth.Current(r)), access)
}

func (a *App) authorizedRoute(r *http.Request, allowed accessCheck) (session.Route, error) {
	route, err := a.Sessions.Route(r.Context(), r.PathValue("id"))
	if err == nil && !allowed(r, route.Access) {
		return session.Route{}, session.ErrNotFound
	}
	return route, err
}
