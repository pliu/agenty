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
	services coreclient.ServiceInterface
	events   coreclient.EventInterface
	claims   coreclient.PersistentVolumeClaimInterface
	informer cache.SharedIndexInformer
	changed  func(string)
}

func podSelector(shard int) string {
	return managedLabel + "," + shardLabel + "=" + strconv.Itoa(shard)
}

// Factory shares one API client and request budget across shard watches.
type Factory struct {
	config Config
	client coreclient.CoreV1Interface
}

func NewFactory(config Config) (*Factory, error) {
	kubeConfig, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	kubeConfig.QPS, kubeConfig.Burst = 20, 40
	client, err := coreclient.NewForConfig(kubeConfig)
	if err != nil {
		return nil, err
	}
	return &Factory{config: config, client: client}, nil
}
func (f *Factory) Runtime(shard int, changed func(string)) (*Runtime, error) {
	config, client := f.config, f.client
	source := cache.NewFilteredListWatchFromClient(client.RESTClient(), "pods", config.Namespace,
		func(options *metav1.ListOptions) { options.LabelSelector = podSelector(shard) })
	informer := cache.NewSharedIndexInformer(source, &core.Pod{}, 0, cache.Indexers{})

	r := &Runtime{
		config: config, informer: informer, changed: changed,
		services: client.Services(config.Namespace), events: client.Events(config.Namespace),
		pods:   client.Pods(config.Namespace),
		claims: client.PersistentVolumeClaims(config.Namespace),
	}
	_, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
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
	if pod == nil || !matchingPod(pod, sess) {
		return nil, nil
	}
	return a.describeWorker(ctx, sess, pod), nil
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
	verified := sess.ResourceKey != "" && pod.Annotations[resourceKey] == sess.ResourceKey
	if run := podRun(pod); run == "" || run != sess.Run.ID {
		return nil, &runtime.OtherRun{RunID: run, UID: string(pod.UID), Verified: verified, Reader: pod.Labels[readerLabel] == "true"}
	}
	if (sess.Reader.ID != "" && sess.Reader.ID == sess.Run.ID) != (pod.Labels[readerLabel] == "true") {
		return nil, runtime.ErrIdentity
	}
	if (sess.Run.WorkerID != "" && !matchingPod(pod, sess)) || (sess.Run.WorkerID == "" && sess.ResourceKey != "" && !verified) {
		return nil, runtime.ErrIdentity
	}
	return a.describeWorker(ctx, sess, pod), nil
}

func (a *Runtime) describeWorker(ctx context.Context, s session.Session, pod *core.Pod) *runtime.Worker {
	w := describe(pod)
	if diagnose := providers[s.Provider].diagnose; diagnose != nil {
		if reason := diagnose(ctx, a.events, pod); reason != "" {
			w.State, w.Reason, w.Failure = runtime.Failed, reason, session.Credentials
		}
	}
	return w
}

func (a *Runtime) Ensure(ctx context.Context, sess session.Session) (*runtime.Worker, error) {
	spec, err := a.workerPod(sess)
	if err != nil {
		return nil, err
	}
	// The release's stable API Service survives controller rollouts. Removing
	// it on uninstall also removes the running pods, leaving claims intact.
	if a.services != nil {
		svc, err := a.services.Get(ctx, a.config.CoordinatorService, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		if svc.DeletionTimestamp != nil {
			return nil, nil
		}
		spec.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "Service", Name: svc.Name, UID: svc.UID}}
	}
	pod, err := a.pods.Create(ctx, spec, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil, nil
	}
	if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
		return nil, &runtime.Rejected{Failure: session.Rejected, Reason: "Kubernetes rejected the worker pod"}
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
	switch {
	case setupFailed(pod):
		worker.Failure = session.Credentials
	case worker.Exited:
		worker.Failure = session.Exited
	case reason == "ImagePullBackOff" || reason == "ErrImagePull":
		worker.Failure = session.ImagePull
	case reason == "Unschedulable":
		worker.Failure = session.Scheduling
	}
	if state == runtime.Ready {
		worker.Address = net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(workerPort))
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == core.PodReady {
			worker.UnreadySince = condition.LastTransitionTime.Time
		}
	}
	for _, status := range pod.Status.ContainerStatuses {
		if exit := status.State.Terminated; status.Name == "worker" && exit != nil {
			worker.Outcome = session.RunInterrupted
			outcome, fields, hasWatermark := strings.Cut(exit.Message, "\n")
			watermark, admitted, _ := strings.Cut(fields, "\n")
			if id, err := strconv.ParseInt(watermark, 10, 64); hasWatermark && err == nil && id >= 0 {
				worker.ExitRecorded = true
				worker.FinalTurnID = id
				if turn, err := strconv.ParseInt(admitted, 10, 64); err == nil && turn > 0 && turn == id {
					worker.AdmittedTurnID = turn
				}
			}
			if exit.ExitCode == 0 || outcome == string(session.RunStartupFailed) {
				switch session.RunStatus(outcome) {
				case session.RunCompleted, session.RunFailed, session.RunIdle, session.RunStartupFailed:
					worker.Outcome = session.RunStatus(outcome)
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

func podState(pod *core.Pod) (runtime.WorkerPhase, string) {
	if pod.DeletionTimestamp != nil {
		return runtime.Failed, "Worker pod is being deleted"
	}
	if setupFailed(pod) {
		return runtime.Failed, "Worker credential setup failed"
	}
	for _, status := range pod.Status.InitContainerStatuses {
		if waiting := status.State.Waiting; waiting != nil && (waiting.Reason == "ImagePullBackOff" || waiting.Reason == "ErrImagePull") {
			return runtime.Starting, waiting.Reason
		}
	}
	if pod.Status.Phase == core.PodFailed || pod.Status.Phase == core.PodSucceeded {
		return runtime.Failed, "Worker pod exited"
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Terminated != nil {
			return runtime.Failed, "Worker process exited"
		}
		if waiting := status.State.Waiting; waiting != nil {
			return runtime.Starting, waiting.Reason
		}
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == core.PodScheduled && condition.Status == core.ConditionFalse && condition.Reason == "Unschedulable" {
			return runtime.Starting, condition.Reason
		}
		if condition.Type == core.PodReady && condition.Status == core.ConditionTrue && pod.Status.PodIP != "" {
			return runtime.Ready, ""
		}
	}
	return runtime.Starting, ""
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
