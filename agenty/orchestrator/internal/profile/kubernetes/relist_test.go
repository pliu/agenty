package kubernetes

import (
	"context"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/api/v1alpha1"
	"github.com/pliu/agenty/agenty/orchestrator/internal/profile"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

type blocked struct{ watchStarted chan struct{} }

func (b *blocked) List(context.Context, metav1.ListOptions) (*v1alpha1.AgentProfileList, error) {
	return &v1alpha1.AgentProfileList{}, nil
}

func (b *blocked) Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	close(b.watchStarted)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestRelistRevokesBeforeWatchHandshake(t *testing.T) {
	c := profile.NewCatalog("demo")
	items := profile.Set{}
	update(items, object([]string{}), false)
	c.Replace(items)
	old := c.Current()
	client := &blocked{make(chan struct{})}
	src := Source{client: client}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	done := make(chan struct{})
	go func() { defer close(done); src.Run(ctx, c) }()
	defer func() { cancel(); <-done }()
	select {
	case <-client.watchStarted:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, exists := c.Current().Lookup(""); exists || c.Current() == old {
		t.Error("old profile remains usable after empty list while watch blocks")
	}
}
