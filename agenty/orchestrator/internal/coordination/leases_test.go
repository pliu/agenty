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
	if a.Verify(ctx, gained[0]) == nil || b.Verify(ctx, gained[0]) != nil {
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
		m.run(ctx, func(c context.Context, shard int, synced func()) error {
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
	m.Run(ctx, func(c context.Context, shard int, synced func()) error {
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

func TestAssignmentChangeRetainsUnmovedShard(t *testing.T) {
	ctx := t.Context()
	starts := make(chan int, 4)
	g := newAssignments(func(ctx context.Context, id int, synced func()) error {
		starts <- id
		synced()
		<-ctx.Done()
		return ctx.Err()
	}, time.Second)
	defer g.stop()
	tick := make(chan time.Time, 1)
	ready := func(ok bool) {
		if ok {
			select {
			case tick <- time.Now():
			default:
			}
		}
	}
	g.update(ctx, []int{1, 3}, time.Now().Add(time.Minute))
	g.wait(ctx, tick, ready, func(int) { t.Fatal("initial assignment failed") })
	retained, lost := g.active[3], g.active[1]
	g.update(ctx, []int{3, 5}, time.Now().Add(time.Minute))
	g.wait(ctx, tick, ready, func(int) { t.Fatal("changed assignment failed") })
	if retained != g.active[3] || len(starts) != 3 {
		t.Fatal("restarted an unaffected shard")
	}
	select {
	case <-lost.done:
	default:
		t.Fatal("lost assignment still running")
	}
}

func TestAssignmentFailureIsIsolated(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	g := newAssignments(func(ctx context.Context, id int, synced func()) error {
		if id == 1 {
			return context.DeadlineExceeded
		}
		synced()
		<-ctx.Done()
		return ctx.Err()
	}, time.Second)
	defer g.stop()
	g.update(ctx, []int{1, 2}, time.Now().Add(time.Minute))
	retained := g.active[2]
	tick := make(chan time.Time, 1)
	var failed int
	g.wait(ctx, tick, func(bool) {}, func(id int) { failed = id; tick <- time.Now() })
	if failed != 1 || g.active[1] != nil || g.active[2] != retained {
		t.Fatal("unexpected assignment loss", failed)
	}
	g.update(ctx, []int{2}, time.Now().Add(time.Minute))
	if g.active[2] != retained {
		t.Fatal("healthy assignment restarted")
	}
}

func TestPausedShardIsClaimedByPeer(t *testing.T) {
	ctx := t.Context()
	kube := fake.NewSimpleClientset().CoordinationV1().Leases("test")
	a := Manager{leases: kube, release: "test", identity: "a", pod: meta.OwnerReference{UID: "a"}}
	b := Manager{leases: kube, release: "test", identity: "b", pod: meta.OwnerReference{UID: "b"}}
	if _, err := b.renew(ctx); err != nil {
		t.Fatal(err)
	}
	shard := -1
	for i := range session.ShardCount {
		if winner(i, []string{"a", "b"}) == "a" {
			shard = i
			break
		}
	}
	if shard < 0 {
		t.Fatal("bad fixture")
	}
	a.paused[shard] = time.Now().Add(time.Minute)
	if _, err := a.renew(ctx); err != nil {
		t.Fatal(err)
	}
	owned, err := b.renew(ctx)
	if err != nil || !slices.Contains(owned, shard) {
		t.Fatal(owned, err)
	}
}
