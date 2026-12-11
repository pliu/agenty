package coordinator

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"path"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
)

const (
	managedLabel = "agenty.local/session"
	workerNode   = "agenty.local/worker"
	workerPort   = 8080
)

type Config struct {
	Listen        string
	Namespace     string
	Database      string
	WorkerImage   string
	ClaudeSecret  string
	ClaudeKey     string
	CodexAuthPath string
}

func ConfigFromEnv() (Config, error) {
	config := Config{
		Listen:        env("LISTEN_ADDR", ":8080"),
		Namespace:     os.Getenv("POD_NAMESPACE"),
		Database:      env("SESSION_DB", "/state/sessions.sqlite3"),
		WorkerImage:   os.Getenv("WORKER_IMAGE"),
		ClaudeSecret:  os.Getenv("CLAUDE_SECRET_NAME"),
		ClaudeKey:     env("CLAUDE_SECRET_KEY", "ANTHROPIC_API_KEY"),
		CodexAuthPath: env("CODEX_AUTH_PATH", "/mnt/codex/auth.json"),
	}
	if config.Namespace == "" || config.WorkerImage == "" || config.ClaudeSecret == "" {
		return Config{}, errors.New("set POD_NAMESPACE, WORKER_IMAGE, and CLAUDE_SECRET_NAME")
	}
	if !path.IsAbs(config.CodexAuthPath) {
		return Config{}, errors.New("CODEX_AUTH_PATH must be an absolute node path")
	}
	if config.ClaudeKey != "ANTHROPIC_API_KEY" && config.ClaudeKey != "CLAUDE_CODE_OAUTH_TOKEN" {
		return Config{}, errors.New("CLAUDE_SECRET_KEY must identify an API key or Claude Code OAuth token")
	}
	return config, nil
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

type App struct {
	config    Config
	store     *store
	pods      coreclient.PodInterface
	informer  cache.SharedIndexInformer
	wake      chan struct{}
	transport *http.Transport
}

func New(config Config) (*App, error) {
	kubeConfig, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	client, err := coreclient.NewForConfig(kubeConfig)
	if err != nil {
		return nil, err
	}
	source := cache.NewFilteredListWatchFromClient(client.RESTClient(), "pods", config.Namespace,
		func(options *metav1.ListOptions) { options.LabelSelector = managedLabel })
	informer := cache.NewSharedIndexInformer(source, &core.Pod{}, 0, cache.Indexers{})
	sessions, err := openStore(config.Database)
	if err != nil {
		return nil, err
	}
	app := &App{
		config: config, store: sessions, pods: client.Pods(config.Namespace), informer: informer,
		wake: make(chan struct{}, 1),
		transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
			ResponseHeaderTimeout: 15 * time.Second,
			IdleConnTimeout:       60 * time.Second,
		},
	}
	_, err = informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(any) { app.signal() },
		UpdateFunc: func(any, any) { app.signal() },
		DeleteFunc: func(any) { app.signal() },
	})
	if err != nil {
		app.Close()
		return nil, err
	}
	return app, nil
}

func (a *App) Close() {
	a.transport.CloseIdleConnections()
	a.store.db.Close()
}

func (a *App) signal() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

func (a *App) Run(ctx context.Context) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.informer.Run(ctx.Done())
	}()
	defer func() { <-done }()
	if !cache.WaitForCacheSync(ctx.Done(), a.informer.HasSynced) {
		return
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		a.reconcile(ctx)
		select {
		case <-ctx.Done():
		case <-a.wake:
		case <-ticker.C:
		}
	}
}

func (a *App) reconcile(ctx context.Context) {
	sessions, err := a.store.list(ctx, true)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("list sessions for reconciliation: %v", err)
		}
		return
	}
	for _, session := range sessions {
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := a.reconcileSession(call, session)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Printf("reconcile session %s: %v", session.ID, err)
		}
	}
}

func (a *App) reconcileSession(ctx context.Context, session Session) error {
	name := podName(session.ID)
	object, found, err := a.informer.GetStore().GetByKey(a.config.Namespace + "/" + name)
	if err != nil {
		return err
	}
	var pod *core.Pod
	if found {
		pod = object.(*core.Pod)
	}
	// A cache miss must be confirmed before declaring a pod lost or creating it.
	if pod == nil || session.State == stopping {
		pod, err = a.pods.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			pod = nil
		} else if err != nil {
			return err
		}
	}

	if pod != nil && (pod.Labels[managedLabel] != session.ID ||
		(session.PodUID != "" && string(pod.UID) != session.PodUID)) {
		if session.State == stopping {
			return a.store.transition(ctx, session, stopped, "", session.PodUID)
		}
		return a.store.transition(ctx, session, failed, "Worker identity changed", session.PodUID)
	}
	if session.State == stopping {
		if pod == nil {
			return a.store.transition(ctx, session, stopped, "", session.PodUID)
		}
		if pod.DeletionTimestamp != nil {
			return nil
		}
		uid := pod.UID
		err := a.pods.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if pod == nil {
		if session.PodUID != "" {
			return a.store.transition(ctx, session, failed, "Worker pod was removed", session.PodUID)
		}
		if startupExpired(session) {
			return a.store.transition(ctx, session, failed, "Worker could not be created in time", "")
		}
		pod, err = a.pods.Create(ctx, a.workerPod(session), metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		if err != nil {
			if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
				return a.store.transition(ctx, session, failed, "Kubernetes rejected the worker pod", "")
			}
			return err
		}
	}

	state, reason := podState(pod)
	if state == starting {
		switch {
		case session.State == ready:
			state, reason = failed, "Worker lost readiness"
		case startupExpired(session):
			state, reason = failed, "Worker startup timed out"
		}
	}
	uid := string(pod.UID)
	if session.State == state && session.Reason == reason && session.PodUID == uid {
		return nil
	}
	return a.store.transition(ctx, session, state, reason, uid)
}

func startupExpired(session Session) bool {
	created, err := time.Parse(time.RFC3339Nano, session.CreatedAt)
	return err == nil && time.Since(created) >= 3*time.Minute
}

func podName(id string) string {
	return "agenty-worker-" + id
}

func podState(pod *core.Pod) (string, string) {
	if pod.DeletionTimestamp != nil {
		return failed, "Worker pod is being deleted"
	}
	if pod.Status.Phase == core.PodFailed || pod.Status.Phase == core.PodSucceeded {
		return failed, "Worker pod exited"
	}
	for _, status := range pod.Status.InitContainerStatuses {
		if exit := status.State.Terminated; exit != nil && exit.ExitCode != 0 {
			return failed, "Worker credential setup failed"
		}
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Terminated != nil {
			return failed, "Worker process exited"
		}
		if waiting := status.State.Waiting; waiting != nil {
			return starting, waiting.Reason
		}
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == core.PodReady && condition.Status == core.ConditionTrue && pod.Status.PodIP != "" {
			return ready, ""
		}
	}
	return starting, ""
}

func matchingPod(pod *core.Pod, session Session) bool {
	return pod.UID == types.UID(session.PodUID) && pod.Labels[managedLabel] == session.ID
}
