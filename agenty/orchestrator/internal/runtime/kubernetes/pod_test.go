package kubernetes

import (
	"slices"
	"strconv"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/provider"
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/util/workqueue"
)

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
	sess := session.ReconcileState{ID: "example", Provider: "claude", Policy: session.PolicyAsk, Mode: session.ModeInteractive}
	pod, err := app.workerPod(testSpec(sess))
	if err != nil {
		t.Fatal(err)
	}
	if app.workerClaim(testVolume(sess)).Spec.Resources.Requests.Storage().String() != "5Gi" ||
		pod.Spec.Containers[0].Resources.Limits.Cpu().String() != "3" {
		t.Fatal("worker settings ignored")
	}
	shard := session.Shard(sess.ID)
	for _, test := range []struct {
		shard   int
		matches bool
	}{{shard, true}, {(shard + 1) % session.ShardCount, false}} {
		selector, err := labels.Parse(podSelector(test.shard))
		if err != nil || selector.Matches(labels.Set(pod.Labels)) != test.matches || selector.Matches(labels.Set(app.workerClaim(testVolume(sess)).Labels)) != test.matches {
			t.Fatal("incorrect shard selector", selector, err)
		}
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
		pod, err := r.workerPod(runtime.WorkerSpec{WorkerRef: runtime.WorkerRef{ID: "s", Provider: id}})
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

func TestHistoryPodHasNoAgentOrCredentials(t *testing.T) {
	s := session.ReconcileState{ID: "s", Provider: "claude", Run: session.Run{ID: "view"}, Reader: session.Reader{ID: "view"}}
	pod, err := (&Runtime{}).workerPod(testSpec(s))
	if err != nil {
		t.Fatal(err)
	}
	c := pod.Spec.Containers[0]
	if !c.VolumeMounts[0].ReadOnly || !pod.Spec.Volumes[0].PersistentVolumeClaim.ReadOnly || len(pod.Spec.Volumes) != 1 || len(pod.Spec.InitContainers) != 0 || len(c.Env) != 2 || *pod.Spec.AutomountServiceAccountToken || *pod.Spec.ActiveDeadlineSeconds != 90 || c.Command[3] != "agenty_worker.reader" {
		t.Fatal(pod.Spec)
	}
}

func TestCatalogMatchesRuntime(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "test")
	t.Setenv("CLAUDE_SECRET_NAME", "secret")
	t.Setenv("WORKER_IMAGE", "worker")
	for _, claude := range []bool{false, true} {
		for _, codex := range []bool{false, true} {
			t.Setenv("CLAUDE_ENABLED", strconv.FormatBool(claude))
			t.Setenv("CODEX_ENABLED", strconv.FormatBool(codex))
			config, err := ConfigFromEnv()
			if err != nil {
				t.Fatal(err)
			}
			rt := Runtime{config: config}
			catalog := provider.DisabledFromEnv().Catalog()
			for id, enabled := range map[string]bool{"claude": claude, "codex": codex} {
				pod, err := rt.workerPod(testSpec(session.ReconcileState{ID: "s", Provider: id}))
				if (err == nil) != enabled || slices.ContainsFunc(catalog, func(p provider.Info) bool { return p.ID == id }) != enabled {
					t.Fatal(id, catalog, err)
				}
				if enabled && id == "codex" && !slices.Equal(pod.Spec.InitContainers[0].Command, []string{"python", "-I", "-m", "agenty_worker.seed_codex"}) {
					t.Fatal("unexpected credential initializer")
				}
			}
		}
	}
}
