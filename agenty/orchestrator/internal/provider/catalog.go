// Package provider defines public provider identities independent of deployment.
package provider

type Info struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

const Claude = "claude"
const Codex = "codex"

func Catalog(claude, codex bool) []Info {
	list := []Info{}
	if claude {
		list = append(list, Info{Claude, "Claude"})
	}
	if codex {
		list = append(list, Info{Codex, "Codex"})
	}
	return list
}
