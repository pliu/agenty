package kubernetes

import (
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	core "k8s.io/api/core/v1"
)

// The run label must agree with the identity passed to the worker.
func podRun(pod *core.Pod) string {
	run := pod.Labels[runLabel]
	for _, c := range pod.Spec.Containers {
		if c.Name != "worker" {
			continue
		}
		for _, env := range c.Env {
			if env.Name == "WORKER_RUN_ID" && env.Value == run {
				return run
			}
		}
	}
	return ""
}

func verifyPod(pod *core.Pod, sess runtime.WorkerRef) error {
	if pod.Labels[managedLabel] != sess.ID {
		return runtime.ErrForeignWorker
	}
	verified := sess.ResourceKey != "" && pod.Annotations[resourceKey] == sess.ResourceKey
	run := podRun(pod)
	if run == "" {
		return runtime.ErrIdentity
	}
	if run != sess.RunID {
		return &runtime.OtherRun{RunID: run, UID: string(pod.UID), Verified: verified, Reader: pod.Labels[readerLabel] == "true"}
	}
	if sess.Reader != (pod.Labels[readerLabel] == "true") {
		return runtime.ErrIdentity
	}
	if sess.WorkerID == "" && !verified || sess.WorkerID != "" && string(pod.UID) != sess.WorkerID {
		return runtime.ErrIdentity
	}
	return nil
}
