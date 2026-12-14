package kubernetes

import (
	"encoding/json"
	"errors"
	"github.com/pliu/agenty/agenty/orchestrator/internal/provider"
	"os"
	"path"

	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	managedLabel = "agenty.local/session"
	workerNode   = "agenty.local/worker"
	workerPort   = 8080
)

type Config struct {
	Disabled           map[string]bool
	LeaseGroup         string
	CoordinatorService string
	Namespace          string
	WorkerImage        string
	ClaudeSecret       string
	ClaudeKey          string
	CodexAuthPath      string
	WorkerStorage      resource.Quantity
	WorkerResources    core.ResourceRequirements
}

func ConfigFromEnv() (Config, error) {
	config := Config{
		Disabled:           map[string]bool{provider.Claude: os.Getenv("CLAUDE_ENABLED") == "false", provider.Codex: os.Getenv("CODEX_ENABLED") == "false"},
		CoordinatorService: env("COORDINATOR_SERVICE", "agenty-coordinator"),
		Namespace:          os.Getenv("POD_NAMESPACE"),
		WorkerImage:        os.Getenv("WORKER_IMAGE"),
		ClaudeSecret:       os.Getenv("CLAUDE_SECRET_NAME"),
		ClaudeKey:          env("CLAUDE_SECRET_KEY", "ANTHROPIC_API_KEY"),
		CodexAuthPath:      env("CODEX_AUTH_PATH", "/mnt/codex/auth.json"),
	}
	config.LeaseGroup = env("LEASE_GROUP", config.CoordinatorService)
	if config.Namespace == "" || config.WorkerImage == "" {
		return Config{}, errors.New("set POD_NAMESPACE and WORKER_IMAGE")
	}
	if !config.Disabled[provider.Claude] && config.ClaudeSecret == "" {
		return Config{}, errors.New("set CLAUDE_SECRET_NAME when Claude is enabled")
	}
	if !config.Disabled[provider.Codex] && !path.IsAbs(config.CodexAuthPath) {
		return Config{}, errors.New("CODEX_AUTH_PATH must be an absolute node path")
	}
	if !config.Disabled[provider.Claude] && config.ClaudeKey != "ANTHROPIC_API_KEY" && config.ClaudeKey != "CLAUDE_CODE_OAUTH_TOKEN" {
		return Config{}, errors.New("CLAUDE_SECRET_KEY must identify an API key or Claude Code OAuth token")
	}
	var err error
	config.WorkerStorage, err = resource.ParseQuantity(env("WORKER_STORAGE", "1Gi"))
	if err != nil || config.WorkerStorage.Sign() <= 0 {
		return Config{}, errors.New("invalid WORKER_STORAGE")
	}
	resources := env("WORKER_RESOURCES", `{"requests":{"cpu":"100m","memory":"256Mi"},"limits":{"cpu":"2","memory":"2Gi"}}`)
	if err := json.Unmarshal([]byte(resources), &config.WorkerResources); err != nil {
		return Config{}, err
	}
	return config, nil
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
