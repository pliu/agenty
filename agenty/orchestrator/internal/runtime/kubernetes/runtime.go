package kubernetes

import (
	"context"
	"strconv"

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
func (a *Runtime) WaitForSync(ctx context.Context) bool {
	return cache.WaitForCacheSync(ctx.Done(), a.informer.HasSynced)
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

func (a *Runtime) Observe(ctx context.Context, sess runtime.WorkerRef) (*runtime.Worker, error) {
	pod, err := a.cached(sess.ID)
	if err != nil {
		return nil, err
	}
	if pod == nil || sess.WorkerID == "" || verifyPod(pod, sess) != nil {
		return nil, nil
	}
	return a.describeWorker(ctx, sess, pod), nil
}

func (a *Runtime) Refresh(ctx context.Context, sess runtime.WorkerRef) (*runtime.Worker, error) {
	pod, err := a.pods.Get(ctx, podName(sess.ID), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := verifyPod(pod, sess); err != nil {
		return nil, err
	}
	return a.describeWorker(ctx, sess, pod), nil
}

func (a *Runtime) describeWorker(ctx context.Context, s runtime.WorkerRef, pod *core.Pod) *runtime.Worker {
	w := describe(pod)
	if diagnose := providers[s.Provider].diagnose; !s.Reader && diagnose != nil {
		if reason := diagnose(ctx, a.events, pod); reason != "" {
			w.State, w.Reason, w.Failure = runtime.Failed, reason, session.Credentials
		}
	}
	return w
}

func (a *Runtime) Ensure(ctx context.Context, sess runtime.WorkerSpec) (*runtime.Worker, error) {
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

func (a *Runtime) Stop(ctx context.Context, id, workerID string) error {
	uid := types.UID(workerID)
	err := a.pods.Delete(ctx, podName(id), metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &uid},
	})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}
