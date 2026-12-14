// Package coordination assigns stable session shards using Kubernetes Leases.
package coordination

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"log"
	"slices"
	"strconv"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	v1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
)

const (
	heartbeat  = 5 * time.Second
	ttl        = 15 * time.Second
	groupLabel = "agenty.local/coordinator"
	kindLabel  = "agenty.local/lease"
)

// Winner computes the preferred owner. Only a successful lease write authorizes work.
func winner(shard int, members []string) string {
	best := ""
	var score [32]byte
	for _, id := range members {
		h := sha256.Sum256([]byte(strconv.Itoa(shard) + ":" + id))
		if best == "" || slices.Compare(h[:], score[:]) > 0 {
			best = id
			score = h
		}
	}
	return best
}

type observed struct {
	version string
	since   time.Time
}

type Manager struct {
	leases            client.LeaseInterface
	release, identity string
	pod               meta.OwnerReference
	seen              map[string]observed
}

func New(namespace, release, pod, uid string) (*Manager, error) {
	if uid == "" || pod == "" {
		return nil, fmt.Errorf("POD_UID and POD_NAME are required for controller membership")
	}
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	// A lone controller renews all 16 leases together. Isolate that burst from pod traffic.
	cfg.QPS, cfg.Burst = 20, 40
	c, err := client.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Manager{leases: c.Leases(namespace), release: release, identity: rand.Text(),
		pod: meta.OwnerReference{APIVersion: "v1", Kind: "Pod", Name: pod, UID: types.UID(uid)}}, nil
}

func (m *Manager) claim(ctx context.Context, old *v1.Lease, name, kind string) error {
	seconds := int32(ttl / time.Second)
	now := meta.NewMicroTime(time.Now())
	l := &v1.Lease{ObjectMeta: meta.ObjectMeta{Name: name, Labels: map[string]string{groupLabel: m.release, kindLabel: kind}},
		Spec: v1.LeaseSpec{HolderIdentity: &m.identity, LeaseDurationSeconds: &seconds, RenewTime: &now, AcquireTime: &now}}
	if kind == "member" {
		l.OwnerReferences = []meta.OwnerReference{m.pod}
	}
	if old == nil {
		_, err := m.leases.Create(ctx, l, meta.CreateOptions{})
		return err
	}
	l.ResourceVersion = old.ResourceVersion
	if old.Spec.HolderIdentity != nil && *old.Spec.HolderIdentity == m.identity {
		l.Spec.AcquireTime = old.Spec.AcquireTime
	}
	_, err := m.leases.Update(ctx, l, meta.UpdateOptions{})
	return err
}

// One bounded snapshot per heartbeat covers membership and the 16 shard leases.
// Measure unchanged resourceVersions on our own clock, never compare pod clocks.
func (m *Manager) renew(ctx context.Context) ([]int, error) {
	list, err := m.leases.List(ctx, meta.ListOptions{LabelSelector: groupLabel + "=" + m.release})
	if err != nil {
		return nil, err
	}
	now := time.Now()
	records := make(map[string]*v1.Lease)
	seen := make(map[string]observed)
	member := m.release + "-member-" + string(m.pod.UID)
	members := []string{m.identity}
	for i := range list.Items {
		l := &list.Items[i]
		records[l.Name] = l
		obs, ok := m.seen[l.Name]
		if !ok || obs.version != l.ResourceVersion {
			obs = observed{l.ResourceVersion, now}
		}
		seen[l.Name] = obs
		if l.Labels[kindLabel] == "member" && l.Name != member && l.Spec.HolderIdentity != nil && now.Sub(obs.since) < ttl {
			members = append(members, *l.Spec.HolderIdentity)
		}
	}
	m.seen = seen
	if err := m.claim(ctx, records[member], member, "member"); err != nil {
		return nil, err
	}
	var owned []int
	for i := range session.ShardCount {
		if winner(i, members) != m.identity {
			continue
		}
		name := fmt.Sprintf("%s-shard-%02d", m.release, i)
		old := records[name]
		if old != nil && old.Spec.HolderIdentity != nil && *old.Spec.HolderIdentity != m.identity && now.Sub(seen[name].since) < ttl {
			continue
		}
		err := m.claim(ctx, old, name, "shard")
		if apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) || apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		owned = append(owned, i)
	}
	return owned, nil
}

type Serve func(context.Context, int, func()) error

// Run keeps the watch, queue, subscription and fence for each retained shard.
// A failed renewal stops every shard. Never release an in-flight lease early.
func (m *Manager) Run(ctx context.Context, serve Serve, ready func(bool)) {
	m.run(ctx, serve, ready, 2*ttl)
}

func (m *Manager) run(ctx context.Context, serve Serve, ready func(bool), startup time.Duration) {
	tick := time.NewTicker(heartbeat)
	defer tick.Stop()
	group := newAssignments(serve, startup)
	defer func() { ready(false); group.stop() }()
	for ctx.Err() == nil {
		start := time.Now()
		call, end := context.WithTimeout(ctx, 4*time.Second)
		next, err := m.renew(call)
		end()
		if err != nil || time.Since(start) >= 2*heartbeat {
			log.Printf("lease renewal failed or expired: %v", err)
			ready(false)
			group.stop()
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			continue
		}
		group.update(ctx, next, start.Add(2*heartbeat))
		if group.wait(ctx, tick.C, ready) {
			continue
		}
		ready(false)
		group.stop()
		// A failed controller suspends renewals long enough for peers to take over.
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * ttl):
		}
	}
}

// Verify reads the current holders directly, after taking the database write
// barrier. Never rely on an old informer snapshot when installing a fence.
func (m *Manager) Verify(ctx context.Context, shards []int) error {
	list, err := m.leases.List(ctx, meta.ListOptions{LabelSelector: groupLabel + "=" + m.release})
	if err != nil {
		return err
	}
	held := make(map[string]bool)
	for _, l := range list.Items {
		if l.Spec.HolderIdentity != nil && *l.Spec.HolderIdentity == m.identity {
			held[l.Name] = true
		}
	}
	for _, i := range shards {
		if !held[fmt.Sprintf("%s-shard-%02d", m.release, i)] {
			return fmt.Errorf("lost shard %d", i)
		}
	}
	return nil
}
