package profile

import (
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestSnapshotLifetime(t *testing.T) {
	c := NewCatalog("main")
	p := &v1alpha1.AgentProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "main"},
		Spec:       v1alpha1.AgentProfileSpec{DisplayName: "Developer", Identity: "delegated", Mode: "interactive", Policy: "ask", AllowedGroups: []string{}},
	}
	profiles := Set{p.Name: p}
	c.Replace(profiles)
	first := c.Current()
	got, ok := first.Lookup("")
	if !ok || got.description.ID != p.Name {
		t.Fatal("lookup should return the published policy")
	}
	updated := p.DeepCopy()
	p.Spec.AllowedGroups = append(p.Spec.AllowedGroups, "admin")
	if len(got.groups) != 0 {
		t.Fatal("watch object mutated policy")
	}
	updated.ResourceVersion = "9"
	profiles[p.Name] = updated
	c.Replace(profiles)
	if c.Current() != first {
		t.Fatal("metadata change interrupted active streams")
	}
	delete(profiles, p.Name)
	c.Replace(profiles)
	select {
	case <-first.Changed():
	default:
		t.Fatal("profile removal should notify subscribers")
	}
	if got, ok := first.Lookup(""); !ok || got.description.ID != p.Name {
		t.Fatal("earlier snapshot was mutated")
	}
	if _, ok := c.Current().Lookup(""); ok {
		t.Fatal("deleted default still available")
	}
	c.Replace(nil)
	if c.Current().Available() {
		t.Fatal("unsynced catalog reported ready")
	}
	c.Replace(Set{})
	if !c.Current().Available() {
		t.Fatal("successful empty relist remained unavailable")
	}
}
