package coordination

import (
	"context"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func TestNotReadyWhileWaitingForPreferredLeases(t *testing.T) {
	ctx := t.Context()
	leases := fake.NewSimpleClientset().CoordinationV1().Leases("test")
	manager := func(id string) *Manager {
		return &Manager{leases: leases, identity: id, release: "a", pod: meta.OwnerReference{UID: types.UID(id), Name: id}}
	}
	a, b := manager("a"), manager("b")
	if _, err := a.renew(ctx); err != nil {
		t.Fatal(err)
	}
	preferred := 0
	for i := range session.ShardCount {
		if winner(i, []string{"a", "b"}) == "b" {
			preferred++
		}
	}
	owned, err := b.renew(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wait, stop := context.WithCancel(ctx)
	defer stop()
	b.Run(wait, func(ctx context.Context, id int, synced func()) error {
		t.Errorf("unexpected start: %d", id)
		return nil
	}, func(ready bool) {
		if wait.Err() == nil {
			if ready || preferred == 0 || len(owned) != 0 || !b.pending {
				t.Fatalf("preferred=%d owned=%d ready=%t", preferred, len(owned), ready)
			}
			stop()
		}
	})
}
