package kubernetes

import (
	"context"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/api/v1alpha1"
	"github.com/pliu/agenty/agenty/orchestrator/internal/auth"
	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

type fixture struct {
	stream  *watch.RaceFreeFakeWatcher
	version chan string
}

func object(groups []string) *v1alpha1.AgentProfile {
	return &v1alpha1.AgentProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "demo"},
		Spec:       v1alpha1.AgentProfileSpec{DisplayName: "Demo", Mode: "interactive", Identity: "delegated", Policy: "ask", AllowedGroups: groups},
	}
}

func (f *fixture) List(context.Context, metav1.ListOptions) (*v1alpha1.AgentProfileList, error) {
	list := &v1alpha1.AgentProfileList{Items: []v1alpha1.AgentProfile{*object([]string{"dev"})}}
	list.SetResourceVersion("42")
	return list, nil
}

func (f *fixture) Watch(_ context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	f.version <- opts.ResourceVersion
	return f.stream, nil
}

func TestWatch(t *testing.T) {
	f := &fixture{stream: watch.NewRaceFreeFake(), version: make(chan string, 1)}
	src := Source{client: f}
	c := profile.NewCatalog("demo")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- src.sync(ctx, c) }()
	select {
	case v := <-f.version:
		if v != "42" {
			t.Fatal(v)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	user := auth.User{Issuer: "issuer", Subject: "user"}
	wait := func(exists, allowed bool) {
		t.Helper()
		for ctx.Err() == nil {
			if s := c.Current(); s != nil {
				p, ok := s.Lookup("")
				if ok == exists && p.Allows(user) == allowed {
					return
				}
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatalf("expected exists=%t allowed=%t", exists, allowed)
	}
	wait(true, false)
	old := c.Current()
	f.stream.Modify(object([]string{}))
	wait(true, true)
	select {
	case <-old.Changed():
	case <-ctx.Done():
		t.Fatal("old policy still active")
	}
	f.stream.Delete(object([]string{}))
	wait(false, false)
	f.stream.Add(object([]string{"dev"}))
	wait(true, false)
	f.stream.Modify(object(nil))
	wait(false, false)
	f.stream.Stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestInvalidSpecRevokesAccess(t *testing.T) {
	for _, change := range []func(*v1alpha1.AgentProfileSpec){
		func(s *v1alpha1.AgentProfileSpec) { s.AllowedGroups = []string{" "} },
		func(s *v1alpha1.AgentProfileSpec) { s.Policy = "bypass" },
		func(s *v1alpha1.AgentProfileSpec) { s.Mode = "one-shot" },
		func(s *v1alpha1.AgentProfileSpec) { s.Identity = "static" },
		func(s *v1alpha1.AgentProfileSpec) { s.DisplayName = "" },
	} {
		items := profile.Set{}
		obj := object([]string{})
		update(items, obj, false)
		if len(items) != 1 {
			t.Fatal("missing valid profile")
		}
		edited := obj.DeepCopy()
		change(&edited.Spec)
		update(items, edited, false)
		c := profile.NewCatalog(obj.Name)
		c.Replace(items)
		if _, ok := c.Current().Lookup(""); ok {
			t.Fatalf("accepted invalid spec %+v", edited.Spec)
		}
	}
}
