package kubernetes

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/controller"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/storage/sqlite"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

func TestOneShotReusesClaimAndDeletesItOnlyWithSession(t *testing.T) {
	ctx := context.Background()
	db, err := sqlite.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := session.New(db, nil)
	client := fake.NewSimpleClientset().CoreV1()
	app := &Runtime{
		config: Config{Namespace: "agenty"},
		pods:   client.Pods("agenty"), claims: client.PersistentVolumeClaims("agenty"),
		informer: cache.NewSharedIndexInformer(&cache.ListWatch{}, &core.Pod{}, 0, cache.Indexers{}),
	}
	clientHTTP := worker.New()
	defer clientHTTP.Transport.CloseIdleConnections()
	reconciler := controller.Reconciler{Sessions: s, Runtime: app, Sender: clientHTTP}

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
		if err := reconciler.Reconcile(ctx, current); err != nil {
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
	claim.UID = types.UID("original-claim")
	if _, err := app.claims.Update(ctx, claim, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	pod.UID = types.UID("first-run")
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
	reconcile() // Remove the session record.
	if _, err := app.claims.Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("session claim remains: %v", err)
	}
	if _, err := s.Get(ctx, id); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("session record remains: %v", err)
	}
}

func TestRestartRejectsLostOrReplacedClaim(t *testing.T) {
	ctx := context.Background()
	db, err := sqlite.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := session.New(db, nil)
	client := fake.NewSimpleClientset().CoreV1()
	app := &Runtime{
		config: Config{Namespace: "agenty"},
		pods:   client.Pods("agenty"), claims: client.PersistentVolumeClaims("agenty"),
		informer: cache.NewSharedIndexInformer(&cache.ListWatch{}, &core.Pod{}, 0, cache.Indexers{}),
	}
	clientHTTP := worker.New()
	defer clientHTTP.Transport.CloseIdleConnections()
	reconciler := controller.Reconciler{Sessions: s, Runtime: app, Sender: clientHTTP}
	sess, err := s.Create(ctx, session.Options{Provider: "claude", Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	claim := app.workerClaim(sess)
	claim.UID = "original"
	if _, err := app.claims.Create(ctx, claim, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.Reconcile(ctx, sess); err != nil {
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
			if err := reconciler.Reconcile(ctx, stopping); err != nil {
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
		if err := reconciler.Reconcile(ctx, start); err != nil {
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
	if err := reconciler.Reconcile(ctx, deleting); err != nil {
		t.Fatal(err)
	}
	if _, err := app.claims.Get(ctx, claim.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("replacement volume should survive session deletion: %v", err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestConfiguredWorkerAndQueue(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "local")
	t.Setenv("WORKER_IMAGE", "worker")
	t.Setenv("CLAUDE_SECRET_NAME", "secret")
	t.Setenv("WORKER_STORAGE", "5Gi")
	t.Setenv("WORKER_RESOURCES", `{"limits":{"cpu":"3"}}`)
	config, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	app := &Runtime{config: config, changed: queue.Add}
	defer queue.ShutDown()
	sess := session.Session{ID: "example", Provider: "claude", Policy: session.PolicyUnattended, Mode: session.ModeInteractive}
	pod, err := app.workerPod(sess)
	if err != nil {
		t.Fatal(err)
	}
	if app.workerClaim(sess).Spec.Resources.Requests.Storage().String() != "5Gi" ||
		pod.Spec.Containers[0].Resources.Limits.Cpu().String() != "3" {
		t.Fatal("worker settings ignored")
	}
	app.podChanged(pod)
	app.podChanged(pod)
	if queue.Len() != 1 {
		t.Fatal("expected one reconciliation for the changed session")
	}
	id, _ := queue.Get()
	defer queue.Done(id)
	if id != sess.ID {
		t.Fatal(id)
	}
}

func TestProviderCredentialsAreIsolated(t *testing.T) {
	r := Runtime{config: Config{ClaudeKey: "ANTHROPIC_API_KEY", ClaudeSecret: "fixture", CodexAuthPath: "/fixture"}}
	for _, id := range []string{"claude", "codex", "unknown"} {
		pod, err := r.workerPod(session.Session{ID: "s", Provider: id})
		if id == "unknown" {
			if err == nil || pod != nil {
				t.Fatal("unsupported provider received a pod")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		hasSecret := false
		for _, env := range pod.Spec.Containers[0].Env {
			if env.ValueFrom != nil && env.ValueFrom.SecretKeyRef != nil {
				hasSecret = true
			}
		}
		hasHostPath := false
		for _, vol := range pod.Spec.Volumes {
			if vol.HostPath != nil {
				hasHostPath = true
			}
		}
		if hasSecret != (id == "claude") || hasHostPath != (id == "codex") {
			t.Fatalf("incorrect credential sources for %s", id)
		}
	}
}
