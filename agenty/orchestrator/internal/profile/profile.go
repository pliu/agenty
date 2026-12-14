// Package profile defines the launch and visibility policy for agents.
package profile

import (
	"errors"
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

// Policy contains only the launch rules needed by an API replica.
type Policy struct {
	description Description
	groups      []string
}

// valid rejects unsupported policies even if the installed CRD is newer
// than this API replica. Only an explicit empty list grants universal access.
func valid(p *v1alpha1.AgentProfile) bool {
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

func (p Policy) Allows(u auth.User) bool {
	if p.groups == nil || u.Issuer == "" || u.Subject == "" {
		return false
	}
	groups := p.groups
	return len(groups) == 0 || slices.ContainsFunc(groups, func(group string) bool {
		return slices.Contains(u.Groups, group)
	})
}

// Visible checks the immutable grant recorded at launch. Group rules only
// authorize new grants. Neither a profile update nor name reuse changes one.
func Visible(u auth.User, item session.Summary) bool {
	return u.Issuer != "" && u.Subject != "" && item.Issuer == u.Issuer && item.Subject == u.Subject &&
		item.Profile != "" && item.Identity == "delegated" && item.Mode == session.ModeInteractive && item.Policy == session.PolicyAsk
}

var ErrForbidden = errors.New("no permission to launch this profile")

// Apply authorizes a launch and copies its immutable settings into the session.
func (p Policy) Apply(u auth.User, options *session.Options) error {
	if !p.Allows(u) {
		return ErrForbidden
	}
	d := p.description
	if (options.Mode != "" && options.Mode != d.Mode) || (options.Policy != "" && options.Policy != d.Policy) {
		return session.ErrInvalidOptions
	}
	options.Binding = session.Binding{Profile: d.ID, Identity: d.Identity, Issuer: u.Issuer, Subject: u.Subject}
	options.Mode, options.Policy = d.Mode, d.Policy
	return nil
}
