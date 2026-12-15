package kubernetes

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/controller"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/storage/postgres"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
	core "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
)

func TestInteractiveWorkerExitObservations(t *testing.T) {
	// A failed init container needs operator action. The running worker
	// can disappear before Kubernetes reports the container's exit code.
	terminated := core.ContainerState{Terminated: &core.ContainerStateTerminated{ExitCode: 137}}
	for _, tc := range []struct {
		name string
		pod  core.Pod
		want string
	}{
		{"eviction", core.Pod{Status: core.PodStatus{Phase: core.PodFailed}}, session.StateRecovering},
		{"process exit", core.Pod{Status: core.PodStatus{ContainerStatuses: []core.ContainerStatus{{Name: "worker", State: terminated}}}}, session.StateRecovering},
		{"setup failure", core.Pod{Status: core.PodStatus{Phase: core.PodFailed, InitContainerStatuses: []core.ContainerStatus{{Name: "setup", State: terminated}}}}, session.StateStopping},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, err := postgres.Open(testdb.URL(t))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			service := session.New(db)
			s, err := service.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeInteractive}, "")
			if err != nil {
				t.Fatal(err)
			}
			builder := Runtime{config: Config{Namespace: "agenty"}}
			pod, err := builder.workerPod(testSpec(s.ReconcileState))
			if err != nil {
				t.Fatal(err)
			}
			pod.UID = "worker-1"
			pod.Status = tc.pod.Status
			client := fake.NewSimpleClientset(pod).CoreV1()
			workers := &Runtime{
				config:   Config{Namespace: "agenty"},
				pods:     client.Pods("agenty"),
				informer: cache.NewSharedIndexInformer(&cache.ListWatch{}, &core.Pod{}, 0, cache.Indexers{}),
			}
			r := controller.Reconciler{Check: testOwnership, Sessions: session.NewLifecycle(testdb.Controller(db)), Runtime: workers}
			if err := r.Reconcile(ctx, s.ReconcileState); err != nil {
				t.Fatal(err)
			}
			current, err := service.Get(ctx, s.ID)
			if err != nil || current.State != tc.want || current.Run.WorkerID != "worker-1" {
				t.Fatal(current, err)
			}
		})
	}
}

func TestInitImagePullFailure(t *testing.T) {
	waiting := func(reason string) core.ContainerStatus {
		return core.ContainerStatus{State: core.ContainerState{Waiting: &core.ContainerStateWaiting{Reason: reason}}}
	}
	pod := &core.Pod{Status: core.PodStatus{Phase: core.PodPending, InitContainerStatuses: []core.ContainerStatus{waiting("ErrImagePull")}, ContainerStatuses: []core.ContainerStatus{waiting("PodInitializing")}}}
	if w := describe(pod); w.Failure != session.ImagePull {
		t.Fatalf("%+v", w)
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
