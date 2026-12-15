package profile

import "testing"

func TestSnapshotLifetime(t *testing.T) {
	c := NewCatalog("main")
	groups := []string{"dev"}
	p, ok := NewPolicy(Description{ID: "main", Name: "Developer", Identity: "delegated", Mode: "interactive", Policy: "ask"}, groups)
	if !ok {
		t.Fatal("invalid policy")
	}
	profiles := Set{p.ID(): p}
	c.Replace(profiles)
	first := c.Current()
	got, ok := first.Lookup("")
	if !ok || got.description.ID != p.ID() {
		t.Fatal("lookup should return the published policy")
	}
	groups[0] = "admin"
	if got.groups[0] != "dev" {
		t.Fatal("source mutation changed policy")
	}
	c.Replace(profiles)
	if c.Current() != first {
		t.Fatal("unchanged policy interrupted active streams")
	}
	delete(profiles, p.ID())
	c.Replace(profiles)
	select {
	case <-first.Changed():
	default:
		t.Fatal("profile removal should notify subscribers")
	}
	if got, ok := first.Lookup(""); !ok || got.description.ID != p.ID() {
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
