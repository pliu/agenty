package kubernetes

import (
	"strconv"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

const readerLabel = "agenty.local/reader"
const resourceKey = "agenty.local/creation-id"
const runLabel = "agenty.local/run"
const shardLabel = "agenty.local/shard"

func sessionLabels(id string) map[string]string {
	return map[string]string{managedLabel: id, shardLabel: strconv.Itoa(session.Shard(id))}
}

func (a *Runtime) workerPod(sess session.Session) (*core.Pod, error) {
	worker := core.Container{
		Name:            "worker",
		Image:           a.config.WorkerImage,
		ImagePullPolicy: core.PullAlways,
		Ports:           []core.ContainerPort{{Name: "http", ContainerPort: workerPort}},
		Env: []core.EnvVar{
			{Name: "AGENT_PROVIDER", Value: sess.Provider},
			{Name: "WORKER_MODE", Value: sess.Mode},
			{Name: "WORKER_POLICY", Value: sess.Policy},
			{Name: "WORKER_METRICS_URL", Value: "http://" + a.config.CoordinatorService + "/internal/turns/" + sess.ID},
			{Name: "WORKER_RUN_ID", Value: sess.Run.ID},
			{Name: "WORKER_POD_UID", ValueFrom: &core.EnvVarSource{
				FieldRef: &core.ObjectFieldSelector{FieldPath: "metadata.uid"},
			}},
			{Name: "WORKER_STATE_DIR", Value: "/state"},
			{Name: "WORKER_HISTORY_PATH", Value: "/state/history.sqlite3"},
			{Name: "WORKER_ALLOW_UNAUTHENTICATED", Value: "true"},
		},
		VolumeMounts: []core.VolumeMount{{Name: "session-state", MountPath: "/state"}},
		ReadinessProbe: &core.Probe{
			ProbeHandler:  core.ProbeHandler{HTTPGet: &core.HTTPGetAction{Path: "/healthz", Port: intstr.FromString("http")}},
			PeriodSeconds: 2,
		},
		SecurityContext: &core.SecurityContext{RunAsNonRoot: ptr(true), RunAsUser: ptr(int64(1000)), AllowPrivilegeEscalation: ptr(false)},
		Resources:       a.config.WorkerResources,
	}
	if sess.Model != "" {
		worker.Env = append(worker.Env, core.EnvVar{Name: "AGENT_MODEL", Value: sess.Model})
	}
	pod := &core.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: podName(sess.ID), Namespace: a.config.Namespace,
			Labels:      sessionLabels(sess.ID),
			Annotations: map[string]string{resourceKey: sess.ResourceKey},
		},
		Spec: core.PodSpec{
			NodeSelector:  map[string]string{workerNode: "true"},
			RestartPolicy: core.RestartPolicyNever, AutomountServiceAccountToken: ptr(false),
			TerminationGracePeriodSeconds: ptr(int64(20)),
			Containers:                    []core.Container{worker},
			SecurityContext:               &core.PodSecurityContext{FSGroup: ptr(int64(1000)), FSGroupChangePolicy: ptr(core.FSGroupChangeOnRootMismatch)},
			Volumes: []core.Volume{{
				Name: "session-state", VolumeSource: core.VolumeSource{PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{ClaimName: claimName(sess.ID)}},
			}},
		},
	}

	pod.Labels[runLabel] = sess.Run.ID
	if sess.Reader.ID != "" && sess.Reader.ID == sess.Run.ID {
		pod.Labels[readerLabel] = "true"
		pod.Spec.ActiveDeadlineSeconds = ptr(int64(90))
		pod.Spec.Volumes[0].PersistentVolumeClaim.ReadOnly = true
		c := &pod.Spec.Containers[0]
		c.VolumeMounts[0].ReadOnly = true
		c.Command = []string{"python", "-I", "-m", "agenty_worker.reader"}
		c.Env = []core.EnvVar{{Name: "WORKER_RUN_ID", Value: sess.Run.ID}, {Name: "WORKER_POD_UID", ValueFrom: &core.EnvVarSource{FieldRef: &core.ObjectFieldSelector{FieldPath: "metadata.uid"}}}}
		return pod, nil
	}
	if spec, ok := providers[sess.Provider]; ok && !a.config.Disabled[sess.Provider] {
		spec.configure(a.config, pod)
		return pod, nil
	}
	return nil, &runtime.Rejected{Failure: session.Rejected, Reason: "Unknown or disabled agent provider"}
}

func claimName(id string) string {
	return "agenty-state-" + id
}

func (a *Runtime) workerClaim(sess session.Session) *core.PersistentVolumeClaim {
	return &core.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: claimName(sess.ID), Namespace: a.config.Namespace,
			Labels:      sessionLabels(sess.ID),
			Annotations: map[string]string{resourceKey: sess.ResourceKey},
		},
		Spec: core.PersistentVolumeClaimSpec{
			AccessModes: []core.PersistentVolumeAccessMode{core.ReadWriteOnce},
			Resources: core.VolumeResourceRequirements{
				Requests: core.ResourceList{core.ResourceStorage: a.config.WorkerStorage},
			},
		},
	}
}

func ptr[T any](value T) *T {
	return &value
}
