// Package profile defines the launch and visibility policy for agents.
package profile

import (
	"slices"

	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

type Profile struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Identity      string `json:"identity"`
	Mode          string `json:"mode"`
	Policy        string `json:"policy"`
	allowedGroups []string
}

func Interactive(groups []string) Profile {
	return Profile{ID: "interactive-developer", Name: "Interactive developer", Identity: "delegated",
		Mode: session.ModeInteractive, Policy: session.PolicyAsk, allowedGroups: groups}
}

func (p Profile) Allows(u auth.User) bool {
	if p.ID == "" || u.Issuer == "" || u.Subject == "" {
		return false
	}
	return len(p.allowedGroups) == 0 || slices.ContainsFunc(p.allowedGroups, func(group string) bool {
		return group != "" && slices.Contains(u.Groups, group)
	})
}

func (p Profile) Binding(u auth.User) session.Binding {
	return session.Binding{Profile: p.ID, Issuer: u.Issuer, Subject: u.Subject}
}

func (p Profile) Visible(u auth.User, s session.Summary) bool {
	return p.Allows(u) && s.Binding == p.Binding(u) && s.Mode == p.Mode && s.Policy == p.Policy
}

// Apply rejects attempts to override profile-controlled settings.
func (p Profile) Apply(u auth.User, id string, options *session.Options) bool {
	if !p.Allows(u) || (id != "" && id != p.ID) || (options.Mode != "" && options.Mode != p.Mode) || (options.Policy != "" && options.Policy != p.Policy) {
		return false
	}
	options.Binding, options.Mode, options.Policy = p.Binding(u), p.Mode, p.Policy
	return true
}
