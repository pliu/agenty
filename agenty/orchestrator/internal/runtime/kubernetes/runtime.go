package kubernetes

import (
	"context"
	"net"
	"strconv"
	"strings"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
)

var _ runtime.WorkerRuntime = (*Runtime)(nil)

type Runtime struct {
	config   Config
	pods     coreclient.PodInterface
	claims   coreclient.PersistentVolumeClaimInterface
	informer cache.SharedIndexInformer
	changed  func(string)
}

func podSelector(shards []int) string {
	ids := make([]string, len(shards))
	for i, v := range shards {
		ids[i] = strconv.Itoa(v)
	}
	return managedLabel + "," + shardLabel + " in (" + strings.Join(ids, ",") + ")"
}

func New(config Config, shards []int, changed func(string)) (*Runtime, error) {
	kubeConfig, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	client, err := coreclient.NewForConfig(kubeConfig)
	if err != nil {
		return nil, err
	}
	source := cache.NewFilteredListWatchFromClient(client.RESTClient(), "pods", config.Namespace,
		func(options *metav1.ListOptions) { options.LabelSelector = podSelector(shards) })
	informer := cache.NewSharedIndexInformer(source, &core.Pod{}, 0, cache.Indexers{})

	r := &Runtime{
		config: config, informer: informer, changed: changed,
		pods:   client.Pods(config.Namespace),
		claims: client.PersistentVolumeClaims(config.Namespace),
	}
	_, err = informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    r.podChanged,
		UpdateFunc: func(_, obj any) { r.podChanged(obj) },
		DeleteFunc: r.podChanged,
	})
	if err != nil {
		return nil, err
	}
	return r, nil
}

func (a *Runtime) Run(ctx context.Context) { a.informer.Run(ctx.Done()) }
func (a *Runtime) Ready() bool             { return a.informer.HasSynced() }
func (a *Runtime) WaitForSync(ctx context.Context) bool {
	return cache.WaitForCacheSync(ctx.Done(), a.Ready)
}

func (a *Runtime) podChanged(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	if pod, ok := obj.(*core.Pod); ok {
		if id := pod.Labels[managedLabel]; id != "" {
			a.changed(id)
		}
	}
}

func (a *Runtime) cached(id string) (*core.Pod, error) {
	object, found, err := a.informer.GetStore().GetByKey(a.config.Namespace + "/" + podName(id))
	if err != nil || !found {
		return nil, err
	}
	return object.(*core.Pod), nil
}

func (a *Runtime) Observe(ctx context.Context, sess session.Session) (*runtime.Worker, error) {
	pod, err := a.cached(sess.ID)
	if err != nil {
		return nil, err
	}
	// Confirm cache misses and identity changes before acting on them.
	if pod == nil || sess.Run.WorkerID == "" || sess.Run.Status == session.RunDispatching || !matchingPod(pod, sess) ||
		sess.State == session.StateRecovering || sess.State == session.StateStopping || sess.State == session.StateDeleting {
		return a.Refresh(ctx, sess)
	}
	return describe(pod), nil
}

func (a *Runtime) Refresh(ctx context.Context, sess session.Session) (*runtime.Worker, error) {
	pod, err := a.pods.Get(ctx, podName(sess.ID), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if pod.Labels[managedLabel] != sess.ID {
		return nil, runtime.ErrForeignWorker
	}
	if run := podRun(pod); run == "" || run != sess.Run.ID {
		return nil, &runtime.OtherRun{RunID: run, UID: string(pod.UID)}
	}
	if sess.Run.WorkerID != "" && !matchingPod(pod, sess) {
		return nil, runtime.ErrIdentity
	}
	return describe(pod), nil
}

func (a *Runtime) Ensure(ctx context.Context, sess session.Session) (*runtime.Worker, error) {
	spec, err := a.workerPod(sess)
	if err != nil {
		return nil, err
	}
	pod, err := a.pods.Create(ctx, spec, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil, nil
	}
	if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
		return nil, &runtime.Rejected{Reason: "Kubernetes rejected the worker pod"}
	}
	if err != nil {
		return nil, err
	}
	return describe(pod), nil
}

func (a *Runtime) Stop(ctx context.Context, sess session.Session, workerID string) error {
	uid := types.UID(workerID)
	err := a.pods.Delete(ctx, podName(sess.ID), metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &uid},
	})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func describe(pod *core.Pod) *runtime.Worker {
	state, reason := podState(pod)
	worker := &runtime.Worker{ID: string(pod.UID), State: state, Reason: reason, Deleting: pod.DeletionTimestamp != nil}
	// Permanent setup failures need operator action. A previously running
	// worker can also be evicted without an exit code.
	worker.Exited = pod.Status.Phase == core.PodSucceeded || pod.Status.Phase == core.PodFailed && !setupFailed(pod)
	if state == session.StateReady {
		worker.Address = net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(workerPort))
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == core.PodReady {
			worker.UnreadySince = condition.LastTransitionTime.Time
		}
	}
	for _, status := range pod.Status.ContainerStatuses {
		if exit := status.State.Terminated; status.Name == "worker" && exit != nil {
			worker.Outcome = "interrupted"
			if exit.ExitCode == 0 {
				switch session.RunStatus(exit.Message) {
				case session.RunCompleted, session.RunFailed, session.RunIdle, session.RunStartupFailed:
					worker.Outcome = session.RunStatus(exit.Message)
				}
			}
		}
	}
	return worker
}

func podName(id string) string {
	return "agenty-worker-" + id
}

func setupFailed(pod *core.Pod) bool {
	for _, status := range pod.Status.InitContainerStatuses {
		if exit := status.State.Terminated; exit != nil && exit.ExitCode != 0 {
			return true
		}
	}
	return false
}

func podState(pod *core.Pod) (string, string) {
	if pod.DeletionTimestamp != nil {
		return session.StateFailed, "Worker pod is being deleted"
	}
	if setupFailed(pod) {
		return session.StateFailed, "Worker credential setup failed"
	}
	if pod.Status.Phase == core.PodFailed || pod.Status.Phase == core.PodSucceeded {
		return session.StateFailed, "Worker pod exited"
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Terminated != nil {
			return session.StateFailed, "Worker process exited"
		}
		if waiting := status.State.Waiting; waiting != nil {
			return session.StateStarting, waiting.Reason
		}
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == core.PodScheduled && condition.Status == core.ConditionFalse && condition.Reason == "Unschedulable" {
			return session.StateStarting, condition.Reason
		}
		if condition.Type == core.PodReady && condition.Status == core.ConditionTrue && pod.Status.PodIP != "" {
			return session.StateReady, ""
		}
	}
	return session.StateStarting, ""
}

// Older pods had only the immutable worker environment. Accept it for
// upgrades, but never accept a conflicting label and environment.
func podRun(pod *core.Pod) string {
	label := pod.Labels[runLabel]
	for _, c := range pod.Spec.Containers {
		if c.Name != "worker" {
			continue
		}
		for _, env := range c.Env {
			if env.Name == "WORKER_RUN_ID" {
				if label != "" && label != env.Value {
					return ""
				}
				return env.Value
			}
		}
	}
	return label
}

func matchingPod(pod *core.Pod, sess session.Session) bool {
	return sess.Run.ID != "" && podRun(pod) == sess.Run.ID && pod.UID == types.UID(sess.Run.WorkerID) && pod.Labels[managedLabel] == sess.ID
}
