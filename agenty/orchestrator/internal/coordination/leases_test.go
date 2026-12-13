package coordination

import (
	"context"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestRendezvousOrderAndRemoval(t *testing.T) {
	for i := range session.ShardCount {
		a := winner(i, []string{"a", "b", "c"})
		if a != winner(i, []string{"c", "b", "a"}) {
			t.Fatal("order affected assignment")
		}
		if a != "b" && a != winner(i, []string{"c", "a"}) {
			t.Fatal("unnecessary movement")
		}
	}
}

func TestMembershipExpiryAndShardTakeover(t *testing.T) {
	ctx := t.Context()
	kube := fake.NewSimpleClientset()
	// The simple fake does not advance resourceVersions like an API server.
	version := 0
	kube.PrependReactor("update", "leases", func(a ktesting.Action) (bool, runtime.Object, error) {
		version++
		a.(ktesting.UpdateAction).GetObject().(meta.Object).SetResourceVersion(strconv.Itoa(version))
		return false, nil, nil
	})
	client := kube.CoordinationV1().Leases("test")
	member := func(id string) *Manager {
		return &Manager{leases: client, release: "test", identity: id, pod: meta.OwnerReference{UID: types.UID(id), Name: id}}
	}
	a, b := member("a"), member("b")
	renew := func(m *Manager) []int {
		t.Helper()
		shards, err := m.renew(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return shards
	}
	all := renew(a)
	if len(all) != 16 || len(renew(b)) != 0 {
		t.Fatal("live leases were preempted")
	}
	retained := renew(a)
	if len(retained) == 0 || len(retained) == 16 {
		t.Fatal(retained)
	}
	// A has stopped renewing B's preferred shards. Simulate a TTL passing.
	age := func(m *Manager) {
		for name, o := range m.seen {
			o.since = time.Now().Add(-ttl)
			m.seen[name] = o
		}
	}
	age(b)
	gained := renew(b)
	if len(gained)+len(retained) != 16 || len(gained) == 0 {
		t.Fatal(retained, gained)
	}
	for _, i := range gained {
		if slices.Contains(retained, i) {
			t.Fatal("double owner")
		}
	}
	if a.Verify(ctx, all) == nil || b.Verify(ctx, gained) != nil {
		t.Fatal("holder verification failed")
	}
	// A disappears without releasing its leases.
	age(b)
	if !slices.Equal(renew(b), all) {
		t.Fatal("orphaned shard after expiry")
	}
}

func TestBlockedStartupNeverReadyAndStopsRenewing(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	kube := fake.NewSimpleClientset()
	m := Manager{identity: "a", release: "test", pod: meta.OwnerReference{UID: "pod"}, leases: kube.CoordinationV1().Leases("test")}
	var ready atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.run(ctx, func(c context.Context, shards []int, synced func()) error {
			<-c.Done()
			cancel()
			return c.Err()
		}, func(ok bool) {
			if ok {
				ready.Store(true)
			}
		}, 30*time.Millisecond)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("failed to cancel blocked startup")
	}
	if ready.Load() {
		t.Fatal("ready before initial scan")
	}
}

func TestAssignmentReadyAfterSync(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	m := Manager{identity: "a", release: "test", pod: meta.OwnerReference{UID: "pod"}, leases: fake.NewSimpleClientset().CoordinationV1().Leases("test")}
	var ready atomic.Bool
	m.Run(ctx, func(c context.Context, shards []int, synced func()) error {
		synced()
		<-c.Done()
		return c.Err()
	}, func(ok bool) {
		if ok {
			ready.Store(true)
			cancel()
		}
	})
	if !ready.Load() {
		t.Fatal("successful assignment never ready")
	}
}
