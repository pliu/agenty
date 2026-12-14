package profile

import (
	"context"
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
	byID      Set
	order     []string
	lifetime  context.Context
	cancel    context.CancelFunc
}

func NewCatalog(defaultID string) *Catalog { return &Catalog{defaultID: defaultID} }

func (c *Catalog) Current() *Snapshot { return c.current.Load() }

// Replace publishes the whole set atomically. A nil map means unavailable,
// while an empty map is a successful sync with no eligible profiles.
func (c *Catalog) Replace(profiles Set) {
	old := c.Current()
	if old != nil && profiles != nil && maps.EqualFunc(old.byID, profiles, func(a, b *v1alpha1.AgentProfile) bool {
		return reflect.DeepEqual(a.Spec, b.Spec)
	}) {
		return
	}
	var next *Snapshot
	if profiles != nil {
		order := slices.Sorted(maps.Keys(profiles))
		if i := slices.Index(order, c.defaultID); i > 0 {
			copy(order[1:i+1], order[:i])
			order[0] = c.defaultID
		}
		ctx, cancel := context.WithCancel(context.Background())
		next = &Snapshot{defaultID: c.defaultID, byID: maps.Clone(profiles), order: order, lifetime: ctx, cancel: cancel}
	}
	c.current.Store(next)
	if old != nil {
		old.cancel()
	}
}

func (s *Snapshot) Lookup(id string) (*v1alpha1.AgentProfile, bool) {
	if id == "" {
		id = s.defaultID
	}
	p, ok := s.byID[id]
	return p, ok
}

func (s *Snapshot) Lifetime() context.Context { return s.lifetime }

func (s *Snapshot) Allowed(u auth.User) []Description {
	out := []Description{}
	for _, id := range s.order {
		if p := s.byID[id]; Allows(p, u) {
			out = append(out, Description{ID: p.Name, Name: p.Spec.DisplayName, Identity: p.Spec.Identity, Mode: p.Spec.Mode, Policy: p.Spec.Policy})
		}
	}
	return out
}
