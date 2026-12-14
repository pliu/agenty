package kubernetes

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/controller"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
)

type readinessStore struct {
	session.LifecycleStore
	current session.Session
}

func (s *readinessStore) SaveObservation(_ context.Context, n session.Session, _ session.Observation) (bool, error) {
	if n.Revision != s.current.Revision {
		return false, nil
	}
	n.Revision++
	s.current = n
	return true, nil
}

func TestStaleReadinessNeverDeletesHealthyWorker(t *testing.T) {
	for _, state := range []string{"starting", "ready"} {
		t.Run(state, func(t *testing.T) {
			s := session.Session{ID: "s", Mode: "interactive", DesiredState: "running", State: state, Provider: "codex", Run: session.Run{ID: "r", WorkerID: "uid", StartedAt: time.Now().Add(-5 * time.Minute).Format(time.RFC3339Nano)}}
			rt := &Runtime{config: Config{Namespace: "test"}, informer: cache.NewSharedIndexInformer(&cache.ListWatch{}, &core.Pod{}, 0, cache.Indexers{})}
			p, err := rt.workerPod(s)
			if err != nil {
				t.Fatal(err)
			}
			p.UID = "uid"
			p.Status.Conditions = []core.PodCondition{{Type: core.PodReady, Status: core.ConditionFalse, LastTransitionTime: meta.NewTime(time.Now().Add(-time.Minute))}}
			if err := rt.informer.GetStore().Add(p.DeepCopy()); err != nil {
				t.Fatal(err)
			}
			p.Status.Conditions[0].Status = core.ConditionTrue
			p.Status.Phase = core.PodRunning
			p.Status.PodIP = "10.0.0.2"
			rt.pods = fake.NewSimpleClientset(p).CoreV1().Pods("test")
			store := &readinessStore{current: s}
			r := controller.Reconciler{Check: testOwnership, Sessions: session.NewLifecycle(store), Runtime: rt}
			for range 2 {
				if err := r.Reconcile(t.Context(), store.current); err != nil {
					t.Fatal(err)
				}
			}
			_, err = rt.pods.Get(t.Context(), p.Name, meta.GetOptions{})
			if err != nil {
				t.Errorf("live pod ready; DB state=%s reason=%q; post-reconcile lookup=%v", store.current.State, store.current.Reason, err)
			}
		})
	}
}

func TestWorkerOwnershipAndCredentialDiagnostic(t *testing.T) {
	svc := &core.Service{ObjectMeta: meta.ObjectMeta{Name: "app", Namespace: "test", UID: "owner"}}
	event := &core.Event{ObjectMeta: meta.ObjectMeta{Name: "mount", Namespace: "test"}, InvolvedObject: core.ObjectReference{UID: "pod"}, Reason: "FailedMount", Message: "MountVolume.SetUp failed for volume \"codex-auth\": hostPath type check failed"}
	client := fake.NewSimpleClientset(svc, event).CoreV1()
	r := &Runtime{config: Config{Namespace: "test", CoordinatorService: "app"}, services: client.Services("test"), events: client.Events("test"), pods: client.Pods("test")}
	s := session.Session{ID: "s", ResourceKey: "creation", Provider: "codex", State: session.StateStarting, Run: session.Run{ID: "run"}}
	if _, err := r.Ensure(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	p, err := r.pods.Get(t.Context(), podName(s.ID), meta.GetOptions{})
	if err != nil || len(p.OwnerReferences) != 1 || p.OwnerReferences[0].UID != "owner" {
		t.Fatal(err, p)
	}
	p.UID = "other"
	p.Spec.NodeName = "worker"
	p.Status.Phase = core.PodPending
	if codexDiagnostic(t.Context(), r.events, p) != "" {
		t.Fatal("different pod's mount error")
	}
	p.UID = "pod"
	if _, err := r.pods.Update(t.Context(), p, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	w, err := r.Refresh(t.Context(), s)
	if err != nil || w.State != session.StateFailed || !strings.Contains(w.Reason, "auth.json") {
		t.Fatal(w, err)
	}
}

func TestWorkerExitEvidence(t *testing.T) {
	for _, tc := range []struct {
		message string
		turn    int64
	}{{"completed", 0}, {"completed\n22", 22}, {"completed\n-2", 0}} {
		pod := &core.Pod{Status: core.PodStatus{Phase: core.PodSucceeded, ContainerStatuses: []core.ContainerStatus{
			{Name: "worker", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{Message: tc.message}}},
		}}}
		w := describe(pod)
		if w.FinalTurnID != tc.turn || w.Outcome != session.RunCompleted {
			t.Fatal(tc, w)
		}
	}
}

func TestExitReceiptContract(t *testing.T) {
	data, err := os.ReadFile("../../../../contracts/worker.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Protocol struct {
			Exit     string
			Previous string `json:"previous_only"`
			Receipt  struct {
				Turn int64 `json:"turn_id"`
			}
		}
	}
	if err = json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	p := fixture.Protocol
	for message, want := range map[string]int64{p.Exit: p.Receipt.Turn, p.Previous: 0, "completed\n7\n6": 0} {
		w := describe(&core.Pod{Status: core.PodStatus{Phase: core.PodSucceeded, ContainerStatuses: []core.ContainerStatus{
			{Name: "worker", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{Message: message}}},
		}}})
		if w.AdmittedTurnID != want || w.FinalTurnID != p.Receipt.Turn {
			t.Fatal(w)
		}
	}
}
