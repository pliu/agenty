package kubernetes

import (
	"context"
	"errors"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/controller"
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
)

type runHistory struct {
	session.LifecycleStore
	runs  []session.Run
	saved session.ReconcileState
}

func (h *runHistory) FinishedWorker(_ context.Context, _, run string) (string, bool, error) {
	for _, r := range h.runs {
		if r.ID == run && r.FinishedAt != "" {
			return r.WorkerID, true, nil
		}
	}
	return "", false, nil
}

func (h *runHistory) SaveObservation(_ context.Context, s session.ReconcileState, _ session.Observation) (bool, error) {
	h.saved = s
	return true, nil
}

func TestWorkerRequiresMatchingRunLabel(t *testing.T) {
	s := session.ReconcileState{ID: "s", ResourceKey: "key", Provider: "codex", Run: session.Run{ID: "run", WorkerID: "uid"}}
	rt := &Runtime{config: Config{Namespace: "test"}}
	for _, label := range []string{"", "wrong"} {
		pod, err := rt.workerPod(testSpec(s))
		if err != nil {
			t.Fatal(err)
		}
		pod.UID = "uid"
		if label == "" {
			delete(pod.Labels, runLabel)
		} else {
			pod.Labels[runLabel] = label
		}
		rt.pods = fake.NewSimpleClientset(pod).CoreV1().Pods("test")
		if verifyPod(pod, testSpec(s).WorkerRef) == nil {
			t.Fatalf("cache accepted run label %q", label)
		}
		if _, err := rt.Refresh(t.Context(), testSpec(s).WorkerRef); !errors.Is(err, runtime.ErrIdentity) {
			t.Fatalf("run label %q: %v", label, err)
		}
	}
}

func TestRunIdentityAndObsoleteCleanup(t *testing.T) {
	for _, tc := range []struct {
		name, run, uid, sessionID string
		obsolete                  bool
	}{
		{"confirmed old", "old", "old-uid", "s", true},
		{"unverified uid", "old", "other-uid", "s", false},
		{"same run changed uid", "new", "other-uid", "s", false},
		{"foreign", "old", "old-uid", "other", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			s := session.ReconcileState{ID: "s", Mode: session.ModeOneShot, Provider: "codex", State: session.StateStarting, Run: session.Run{ID: "new"}}
			rt := &Runtime{config: Config{Namespace: "test"}, informer: cache.NewSharedIndexInformer(&cache.ListWatch{}, &core.Pod{}, 0, cache.Indexers{})}
			old := s
			old.Run.ID = tc.run
			pod, err := rt.workerPod(testSpec(old))
			if err != nil || pod.Labels[runLabel] != tc.run {
				t.Fatal(err)
			}
			pod.UID = types.UID(tc.uid)
			pod.Labels[managedLabel] = tc.sessionID
			client := fake.NewSimpleClientset(pod)
			rt.pods = client.CoreV1().Pods("test")
			if tc.run == s.Run.ID {
				s.Run.WorkerID = "expected"
			}
			if w, err := rt.Refresh(ctx, testSpec(s).WorkerRef); w != nil || err == nil {
				t.Fatal("adopted incorrect pod", w, err)
			}
			h := &runHistory{runs: []session.Run{{ID: "old", WorkerID: "old-uid", FinishedAt: "done"}}}
			r := controller.Reconciler{Check: testOwnership, Sessions: session.NewLifecycle(h), Runtime: rt}
			if err = r.Reconcile(ctx, s); err != nil {
				t.Fatal(err)
			}
			_, err = rt.pods.Get(ctx, pod.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) != tc.obsolete || (!tc.obsolete && h.saved.State != session.StateFailed) {
				t.Fatal(err, h.saved)
			}
			if tc.obsolete {
				for _, action := range client.Actions() {
					if d, ok := action.(interface{ GetDeleteOptions() metav1.DeleteOptions }); ok {
						opts := d.GetDeleteOptions()
						if opts.Preconditions == nil || opts.Preconditions.UID == nil || *opts.Preconditions.UID != pod.UID {
							t.Fatal("unsafe delete")
						}
					}
				}
			}
		})
	}
}

func TestLateCreationCleanup(t *testing.T) {
	for _, state := range []string{session.StateStopped, session.StateCleanup} {
		for _, owned := range []bool{true, false} {
			s := session.ReconcileState{ID: "s", ResourceKey: "unique", State: state, Provider: "codex", Run: session.Run{ID: "r"}}
			client := fake.NewSimpleClientset().CoreV1()
			rt := &Runtime{config: Config{Namespace: "test"}, claims: client.PersistentVolumeClaims("test"), pods: client.Pods("test")}
			r := controller.Reconciler{Check: testOwnership, Runtime: rt}
			ctx := t.Context()
			pod, err := rt.workerPod(testSpec(s))
			if err != nil {
				t.Fatal(err)
			}
			claim := rt.workerClaim(testVolume(s))
			pod.UID, claim.UID = "late", "late-claim"
			if !owned {
				pod.Annotations = nil
				claim.Annotations = nil
			}
			if _, err = rt.pods.Create(ctx, pod, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err = rt.claims.Create(ctx, claim, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err = r.Reconcile(ctx, s); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = rt.pods.Get(ctx, pod.Name, metav1.GetOptions{}); apierrors.IsNotFound(err) != owned {
				t.Fatal("late pod", state, owned, err)
			}
			if _, err = rt.claims.Get(ctx, claim.Name, metav1.GetOptions{}); apierrors.IsNotFound(err) != (owned && state == session.StateCleanup) {
				t.Fatal("late claim", state, owned, err)
			}
		}
	}
}
