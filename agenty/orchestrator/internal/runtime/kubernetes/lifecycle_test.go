package kubernetes

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/controller"
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/storage/postgres"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
)

// The fake API server does not allocate UIDs. Match the creation contract
// so teardown exercises the same UID preconditions as a real cluster.
func lifecycleClient() *fake.Clientset {
	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "pods", func(a k8stesting.Action) (bool, k8sruntime.Object, error) {
		pod := a.(k8stesting.CreateAction).GetObject().(*core.Pod)
		pod.UID = types.UID(pod.Labels[runLabel])
		return false, nil, nil
	})
	client.PrependReactor("create", "persistentvolumeclaims", func(a k8stesting.Action) (bool, k8sruntime.Object, error) {
		claim := a.(k8stesting.CreateAction).GetObject().(*core.PersistentVolumeClaim)
		if claim.UID == "" {
			claim.UID = "original-claim"
		}
		return false, nil, nil
	})
	return client
}

func TestOneShotReusesClaimAndDeletesItOnlyWithSession(t *testing.T) {
	ctx := context.Background()
	db, err := postgres.Open(testdb.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := session.New(db)
	client := lifecycleClient().CoreV1()
	app := &Runtime{
		config: Config{Namespace: "agenty"},
		pods:   client.Pods("agenty"), claims: client.PersistentVolumeClaims("agenty"),
		informer: cache.NewSharedIndexInformer(&cache.ListWatch{}, &core.Pod{}, 0, cache.Indexers{}),
	}
	clientHTTP := worker.New()
	defer clientHTTP.Transport.CloseIdleConnections()
	reconciler := controller.Reconciler{Check: testOwnership, Sessions: session.NewLifecycle(testdb.Controller(db)), Runtime: app, Sender: clientHTTP}

	sess, err := s.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeOneShot}, "")
	if err != nil || sess.State != session.StateStopped {
		t.Fatalf("create one-shot: %+v, %v", sess, err)
	}
	id, name := sess.ID, claimName(sess.ID)
	_, err = app.claims.Get(ctx, name, metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("idle session should start without a claim, got %v", err)
	}
	reconcile := func() {
		t.Helper()
		current, err := s.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reconciler.Step(ctx, current.ReconcileState, false); err != nil {
			t.Fatal(err)
		}
	}
	startRun := func(key string) *core.Pod {
		t.Helper()
		if run, err := s.Submit(ctx, id, key, "prompt"); err != nil || run.Status != "queued" {
			t.Fatalf("submit: %+v, %v", run, err)
		}
		reconcile()
		pod, err := app.pods.Get(ctx, podName(id), metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(pod.Spec.Volumes) == 0 || pod.Spec.Volumes[0].PersistentVolumeClaim == nil ||
			pod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName != name {
			t.Fatalf("worker did not mount its session claim: %+v", pod.Spec.Volumes)
		}
		return pod
	}

	pod := startRun("first")
	claim, err := app.claims.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pod.Status.Phase = core.PodRunning
	pod.Status.PodIP = "127.0.0.1"
	pod.Status.Conditions = []core.PodCondition{{Type: core.PodReady, Status: core.ConditionTrue}}
	if _, err := app.pods.Update(ctx, pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	deliveries := 0
	clientHTTP.Transport.RegisterProtocol("http", roundTripFunc(func(req *http.Request) (*http.Response, error) {
		deliveries++
		return &http.Response{StatusCode: 202, Body: io.NopCloser(strings.NewReader(`{"turn_id":5}`))}, nil
	}))
	reconcile() // Observe readiness.
	reconcile() // Deliver the prompt without a browser.
	reconcile() // A later pod event must not dispatch another turn.
	if deliveries != 1 {
		t.Fatalf("expected one dispatch, got %d", deliveries)
	}
	pod.Status.Phase = core.PodSucceeded
	pod.Status.ContainerStatuses = []core.ContainerStatus{{
		Name: "worker", State: core.ContainerState{Terminated: &core.ContainerStateTerminated{Message: "completed"}},
	}}
	if _, err := app.pods.Update(ctx, pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	reconcile() // Observe the completed run.
	reconcile() // Remove the completed pod.
	reconcile() // Mark the session idle once the pod is gone.
	sess, err = s.Get(ctx, id)
	if err != nil || sess.State != session.StateStopped || sess.Run.Status != "completed" || sess.Run.TurnID != 5 {
		t.Fatalf("finished run: %+v, %v", sess, err)
	}

	startRun("second")
	claim, err = app.claims.Get(ctx, name, metav1.GetOptions{})
	if err != nil || claim.UID != "original-claim" {
		t.Fatalf("restart did not reuse the original claim: %+v, %v", claim, err)
	}

	if _, err := s.MarkDeleting(ctx, id); err != nil {
		t.Fatal(err)
	}
	reconcile() // Delete the replacement pod.
	reconcile() // Delete the claim.
	outage := errors.New("history unavailable")
	reconciler.DeleteHistory = func(context.Context, string) error { return outage }
	deleting, err := s.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Step(ctx, deleting.ReconcileState, false); !errors.Is(err, outage) {
		t.Fatal("expected history cleanup failure", err)
	}
	reconciler.DeleteHistory = func(_ context.Context, target string) error {
		if target != id {
			t.Fatal("wrong transcript", target)
		}
		return nil
	}
	reconcile() // The controller must retry cleanup before removing the session.
	if _, err := app.claims.Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("session claim remains: %v", err)
	}
	if _, err := s.Get(ctx, id); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("session record remains: %v", err)
	}
}

func TestRestartRejectsLostOrReplacedClaim(t *testing.T) {
	ctx := context.Background()
	db, err := postgres.Open(testdb.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := session.New(db)
	client := lifecycleClient().CoreV1()
	app := &Runtime{
		config: Config{Namespace: "agenty"},
		pods:   client.Pods("agenty"), claims: client.PersistentVolumeClaims("agenty"),
		informer: cache.NewSharedIndexInformer(&cache.ListWatch{}, &core.Pod{}, 0, cache.Indexers{}),
	}
	clientHTTP := worker.New()
	defer clientHTTP.Transport.CloseIdleConnections()
	reconciler := controller.Reconciler{Check: testOwnership, DeleteHistory: func(context.Context, string) error { return nil }, Sessions: session.NewLifecycle(testdb.Controller(db)), Runtime: app, Sender: clientHTTP}
	sess, err := s.Create(ctx, session.Options{Provider: "claude", Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	claim := app.workerClaim(testVolume(sess.ReconcileState))
	claim.UID = "original"
	if _, err := app.claims.Create(ctx, claim, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Step(ctx, sess.ReconcileState, false); err != nil {
		t.Fatal(err)
	}
	current, err := s.Get(ctx, sess.ID)
	if err != nil || current.VolumeID != "original" {
		t.Fatalf("claim identity was not persisted: %+v, %v", current, err)
	}
	if err := app.claims.Delete(ctx, claim.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []string{"missing", "replaced"} {
		if _, err := s.Stop(ctx, sess.ID); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			stopping, err := s.Get(ctx, sess.ID)
			if err != nil {
				t.Fatal(err)
			}
			if stopping.State == session.StateStopped {
				break
			}
			if _, err := reconciler.Step(ctx, stopping.ReconcileState, false); err != nil {
				t.Fatal(err)
			}
		}
		if scenario == "replaced" {
			claim.UID = "replacement"
			if _, err := app.claims.Create(ctx, claim, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		start, err := s.Start(ctx, sess.ID)
		if err != nil || start.State != session.StateStarting {
			t.Fatalf("restart: %+v, %v", start, err)
		}
		if _, err := reconciler.Step(ctx, start.ReconcileState, false); err != nil {
			t.Fatal(err)
		}
		sess, err = s.Get(ctx, sess.ID)
		if err != nil || sess.State != session.StateFailed {
			t.Fatalf("%s claim should fail restart: %+v, %v", scenario, sess, err)
		}
		if _, err := app.pods.Get(ctx, podName(sess.ID), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("worker started with %s claim: %v", scenario, err)
		}
	}
	deleting, err := s.MarkDeleting(ctx, sess.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Step(ctx, deleting.ReconcileState, false); err != nil {
		t.Fatal(err)
	}
	if _, err := app.claims.Get(ctx, claim.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("replacement volume should survive session deletion: %v", err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func testOwnership(ctx context.Context, _ string) error { return ctx.Err() }

func testSpec(s session.ReconcileState) runtime.WorkerSpec {
	return runtime.WorkerSpec{WorkerRef: runtime.WorkerRef{ID: s.ID, Provider: s.Provider, ResourceKey: s.ResourceKey, RunID: s.Run.ID, WorkerID: s.Run.WorkerID}, Mode: s.Mode, Policy: s.Policy, Model: s.Model}
}

func testVolume(s session.ReconcileState) runtime.VolumeRef {
	return runtime.VolumeRef{ID: s.ID, ResourceKey: s.ResourceKey, VolumeID: s.VolumeID}
}

func TestDeleteBlockedByLostClaimLabel(t *testing.T) {
	ctx := t.Context()
	db, err := postgres.Open(testdb.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	svc := session.New(db)
	s, err := svc.Create(ctx, session.Options{Provider: "claude", Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	c := lifecycleClient().CoreV1()
	rt := &Runtime{config: Config{Namespace: "test"}, claims: c.PersistentVolumeClaims("test"), pods: c.Pods("test")}
	r := controller.Reconciler{DeleteHistory: func(context.Context, string) error { return nil }, Runtime: rt, Check: testOwnership, Sessions: session.NewLifecycle(testdb.Controller(db))}
	claim := rt.workerClaim(testVolume(s.ReconcileState))
	delete(claim.Labels, managedLabel)
	claim, err = rt.claims.Create(ctx, claim, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := r.Sessions.BindVolume(ctx, &s.ReconcileState, string(claim.UID)); err != nil || !ok {
		t.Fatal(ok, err)
	}
	deleting, err := svc.MarkDeleting(ctx, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if delay, err := r.Step(ctx, deleting.ReconcileState, true); err != nil || delay <= 0 {
		t.Fatal(delay, err)
	}
	blocked, err := svc.Get(ctx, s.ID)
	if err != nil || blocked.State != session.StateDeleting || !strings.Contains(blocked.Reason, managedLabel) {
		t.Fatal(blocked, err)
	}
	claim.Labels[managedLabel] = s.ID
	if _, err := rt.claims.Update(ctx, claim, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := r.Step(ctx, blocked.ReconcileState, false); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := svc.Get(ctx, s.ID); !errors.Is(err, session.ErrNotFound) {
		t.Fatal("claim repair did not unblock deletion", err)
	}
}
