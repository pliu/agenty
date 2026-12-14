// Package profile defines the launch and visibility policy for agents.
package profile

import (
	"slices"
	"strings"

	"github.com/pliu/agenty/agenty/orchestrator/api/v1alpha1"
	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Description is the public projection. Omit group rules and Kubernetes metadata.
type Description struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Identity string `json:"identity"`
	Mode     string `json:"mode"`
	Policy   string `json:"policy"`
}

// Valid rejects unsupported policies even if the installed CRD is newer
// than this API replica. Only an explicit empty list grants universal access.
func Valid(p *v1alpha1.AgentProfile) bool {
	if p == nil || p.Name == "" || p.DeletionTimestamp != nil {
		return false
	}
	spec := p.Spec
	if strings.TrimSpace(spec.DisplayName) == "" || spec.Identity != "delegated" ||
		spec.Mode != session.ModeInteractive || spec.Policy != session.PolicyAsk || spec.AllowedGroups == nil {
		return false
	}
	return !slices.ContainsFunc(spec.AllowedGroups, func(g string) bool { return strings.TrimSpace(g) == "" })
}

func Allows(p *v1alpha1.AgentProfile, u auth.User) bool {
	if !Valid(p) || u.Issuer == "" || u.Subject == "" {
		return false
	}
	groups := p.Spec.AllowedGroups
	return len(groups) == 0 || slices.ContainsFunc(groups, func(group string) bool {
		return slices.Contains(u.Groups, group)
	})
}

func binding(p *v1alpha1.AgentProfile, u auth.User) session.Binding {
	return session.Binding{Profile: p.Name, Issuer: u.Issuer, Subject: u.Subject}
}

func (s *Snapshot) Visible(u auth.User, item session.Summary) bool {
	p := s.byID[item.Profile]
	return Allows(p, u) && item.Binding == binding(p, u) && item.Mode == p.Spec.Mode && item.Policy == p.Spec.Policy
}

// Apply rejects attempts to override profile-controlled settings.
func Apply(p *v1alpha1.AgentProfile, u auth.User, options *session.Options) bool {
	if !Allows(p, u) || (options.Mode != "" && options.Mode != p.Spec.Mode) || (options.Policy != "" && options.Policy != p.Spec.Policy) {
		return false
	}
	options.Binding, options.Mode, options.Policy = binding(p, u), p.Spec.Mode, p.Spec.Policy
	return true
}
