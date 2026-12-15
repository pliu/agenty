// Package provider defines public provider identities independent of deployment.
package provider

import "os"

type Info struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

const Claude = "claude"
const Codex = "codex"

// Disabled keeps the zero value useful for local runtimes and tests.
type Disabled map[string]bool

func DisabledFromEnv() Disabled {
	return Disabled{Claude: os.Getenv("CLAUDE_ENABLED") == "false", Codex: os.Getenv("CODEX_ENABLED") == "false"}
}

func (disabled Disabled) Catalog() []Info {
	list := []Info{}
	if !disabled[Claude] {
		list = append(list, Info{Claude, "Claude"})
	}
	if !disabled[Codex] {
		list = append(list, Info{Codex, "Codex"})
	}
	return list
}
