package coordinator

import (
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// Bootstrap a private Codex home from the host's current access credential only.
// The worker can write its session state there without rotating the host login.
const seedCodex = `
import json
import os
from pathlib import Path

auth = json.loads(Path("/source/auth.json").read_bytes())
tokens = auth["tokens"]
for key in ("id_token", "access_token", "account_id"):
    if not tokens.get(key):
        raise SystemExit("Codex auth.json must contain a ChatGPT login")
output = Path("/codex/auth.json")
output.write_text(json.dumps({
    "auth_mode": "chatgpt",
    "tokens": {
        "id_token": tokens["id_token"],
        "access_token": tokens["access_token"],
        "account_id": tokens["account_id"],
        "refresh_token": "",
    },
    "last_refresh": auth.get("last_refresh"),
}))
output.chmod(0o600)
os.chown(output, 1000, 1000)
os.chown("/codex", 1000, 1000)
`

func (a *App) workerPod(session Session) *core.Pod {
	worker := core.Container{
		Name:            "worker",
		Image:           a.config.WorkerImage,
		ImagePullPolicy: core.PullAlways,
		Ports:           []core.ContainerPort{{Name: "http", ContainerPort: workerPort}},
		Env: []core.EnvVar{
			{Name: "AGENT_PROVIDER", Value: session.Provider},
			{Name: "WORKER_ALLOW_UNAUTHENTICATED", Value: "true"},
		},
		ReadinessProbe: &core.Probe{
			ProbeHandler:  core.ProbeHandler{HTTPGet: &core.HTTPGetAction{Path: "/healthz", Port: intstr.FromString("http")}},
			PeriodSeconds: 2,
		},
		SecurityContext: &core.SecurityContext{RunAsNonRoot: ptr(true), RunAsUser: ptr(int64(1000)), AllowPrivilegeEscalation: ptr(false)},
		Resources: core.ResourceRequirements{
			Requests: core.ResourceList{
				core.ResourceCPU: resource.MustParse("100m"), core.ResourceMemory: resource.MustParse("256Mi"),
			},
			Limits: core.ResourceList{
				core.ResourceCPU: resource.MustParse("2"), core.ResourceMemory: resource.MustParse("2Gi"),
			},
		},
	}
	if session.Model != "" {
		worker.Env = append(worker.Env, core.EnvVar{Name: "AGENT_MODEL", Value: session.Model})
	}
	pod := &core.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: podName(session.ID), Namespace: a.config.Namespace,
			Labels: map[string]string{managedLabel: session.ID},
		},
		Spec: core.PodSpec{
			NodeSelector:  map[string]string{workerNode: "true"},
			RestartPolicy: core.RestartPolicyNever, AutomountServiceAccountToken: ptr(false),
			TerminationGracePeriodSeconds: ptr(int64(10)),
			Containers:                    []core.Container{worker},
		},
	}

	container := &pod.Spec.Containers[0]
	if session.Provider == "claude" {
		container.Env = append(container.Env, core.EnvVar{
			Name: a.config.ClaudeKey,
			ValueFrom: &core.EnvVarSource{SecretKeyRef: &core.SecretKeySelector{
				LocalObjectReference: core.LocalObjectReference{Name: a.config.ClaudeSecret},
				Key:                  a.config.ClaudeKey,
			}},
		})
		return pod
	}
	codexHome := core.VolumeMount{Name: "codex-home", MountPath: "/codex"}
	container.Env = append(container.Env, core.EnvVar{Name: "CODEX_HOME", Value: codexHome.MountPath})
	container.VolumeMounts = []core.VolumeMount{codexHome}
	pod.Spec.Volumes = []core.Volume{
		{Name: "codex-home", VolumeSource: core.VolumeSource{EmptyDir: &core.EmptyDirVolumeSource{Medium: core.StorageMediumMemory}}},
		{Name: "codex-auth", VolumeSource: core.VolumeSource{HostPath: &core.HostPathVolumeSource{
			Path: a.config.CodexAuthPath, Type: ptr(core.HostPathFile),
		}}},
	}
	pod.Spec.InitContainers = []core.Container{{
		Name: "seed-codex", Image: a.config.WorkerImage, ImagePullPolicy: core.PullAlways,
		Command:         []string{"python", "-c", seedCodex},
		SecurityContext: &core.SecurityContext{RunAsUser: ptr(int64(0)), AllowPrivilegeEscalation: ptr(false)},
		VolumeMounts: []core.VolumeMount{
			codexHome, {Name: "codex-auth", MountPath: "/source/auth.json", ReadOnly: true},
		},
	}}
	return pod
}

func ptr[T any](value T) *T {
	return &value
}
