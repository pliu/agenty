package profile

import (
	"log"
	"maps"
	"reflect"
	"slices"
	"sync/atomic"

	"github.com/pliu/agenty/agenty/orchestrator/api/v1alpha1"
	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
)

// Set holds read-only objects from a Kubernetes list or watch, keyed by name.
type Set map[string]*v1alpha1.AgentProfile

// Catalog has one writer (the namespace watch) and many concurrent readers.
type Catalog struct {
	defaultID string
	current   atomic.Pointer[Snapshot]
}

// A snapshot is immutable. Its lifetime ends on a policy change or loss of sync.
type Snapshot struct {
	defaultID string
	byID      map[string]Policy
	order     []string
	changed   chan struct{}
}

func NewCatalog(defaultID string) *Catalog { return &Catalog{defaultID: defaultID} }

func (c *Catalog) Current() *Snapshot { return c.current.Load() }

// Replace publishes the whole set atomically. A nil map means unavailable,
// while an empty map is a successful sync with no eligible profiles.
func (c *Catalog) Replace(profiles Set) {
	var policies map[string]Policy
	if profiles != nil {
		policies = make(map[string]Policy, len(profiles))
		for id, p := range profiles {
			if !valid(p) || p.Name != id {
				log.Printf("ignoring invalid AgentProfile %q", id)
				continue
			}
			policies[id] = Policy{
				description: Description{ID: id, Name: p.Spec.DisplayName, Identity: p.Spec.Identity, Mode: p.Spec.Mode, Policy: p.Spec.Policy},
				groups:      slices.Clone(p.Spec.AllowedGroups),
			}
		}
	}
	old := c.Current()
	if old == nil && policies == nil || old != nil && reflect.DeepEqual(old.byID, policies) {
		return
	}
	order := slices.Sorted(maps.Keys(policies))
	if i := slices.Index(order, c.defaultID); i > 0 {
		copy(order[1:i+1], order[:i])
		order[0] = c.defaultID
	}
	c.current.Store(&Snapshot{defaultID: c.defaultID, byID: policies, order: order, changed: make(chan struct{})})
	if old != nil {
		close(old.changed)
	}
}

func (s *Snapshot) Available() bool { return s != nil && s.byID != nil }

func (s *Snapshot) Changed() <-chan struct{} { return s.changed }

func (s *Snapshot) Lookup(id string) (Policy, bool) {
	if id == "" {
		id = s.defaultID
	}
	p, ok := s.byID[id]
	return p, ok
}

func (s *Snapshot) Allowed(u auth.User) []Description {
	out := []Description{}
	for _, id := range s.order {
		if p := s.byID[id]; p.Allows(u) {
			out = append(out, p.description)
		}
	}
	return out
}
