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
