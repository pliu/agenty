package kubernetes

import (
	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	core "k8s.io/api/core/v1"
)

// The registry drives both the public catalog and credential injection.
// Only the public ID and name leave the runtime.
var providers = []struct {
	runtime.Provider
	configure func(Config, *core.Pod)
}{
	{runtime.Provider{ID: "claude", Name: "Claude"}, configureClaude},
	{runtime.Provider{ID: "codex", Name: "Codex"}, configureCodex},
}

func (*Runtime) Providers() []runtime.Provider {
	list := make([]runtime.Provider, 0, len(providers))
	for _, p := range providers {
		list = append(list, p.Provider)
	}
	return list
}

func configureClaude(config Config, pod *core.Pod) {
	container := &pod.Spec.Containers[0]
	container.Env = append(container.Env, core.EnvVar{
		Name: config.ClaudeKey,
		ValueFrom: &core.EnvVarSource{SecretKeyRef: &core.SecretKeySelector{
			LocalObjectReference: core.LocalObjectReference{Name: config.ClaudeSecret},
			Key:                  config.ClaudeKey,
		}},
	})
}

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

func configureCodex(config Config, pod *core.Pod) {
	container := &pod.Spec.Containers[0]
	codexHome := core.VolumeMount{Name: "codex-home", MountPath: "/codex"}
	container.Env = append(container.Env, core.EnvVar{Name: "CODEX_HOME", Value: codexHome.MountPath})
	container.VolumeMounts = append(container.VolumeMounts, codexHome)
	pod.Spec.Volumes = append(pod.Spec.Volumes,
		core.Volume{Name: "codex-home", VolumeSource: core.VolumeSource{EmptyDir: &core.EmptyDirVolumeSource{Medium: core.StorageMediumMemory}}},
		core.Volume{Name: "codex-auth", VolumeSource: core.VolumeSource{HostPath: &core.HostPathVolumeSource{
			Path: config.CodexAuthPath, Type: ptr(core.HostPathFile),
		}}},
	)
	pod.Spec.InitContainers = []core.Container{{
		Name: "seed-codex", Image: config.WorkerImage, ImagePullPolicy: core.PullAlways,
		Command:         []string{"python", "-c", seedCodex},
		SecurityContext: &core.SecurityContext{RunAsUser: ptr(int64(0)), AllowPrivilegeEscalation: ptr(false)},
		VolumeMounts: []core.VolumeMount{
			codexHome, {Name: "codex-auth", MountPath: "/source/auth.json", ReadOnly: true},
		},
	}}
}
