package session

import (
	"context"
	"errors"
	"fmt"
)

// Route is the complete projection needed by the proxy. It never includes
// the prompt, provider credentials or cost data.
type Route struct {
	Access
	State    string
	RunID    string
	Worker   Endpoint
	Finished bool
}

func (s *Service) Route(ctx context.Context, id string) (Route, error) {
	return s.store.Route(ctx, id)
}

type Endpoint struct{ Address, WorkerID string }

type Operation uint8

const (
	Live Operation = iota
	Prompt
)

var (
	ErrUnavailable = errors.New("Worker is unavailable")
	ErrUseRuns     = errors.New("Submit one-shot prompts through /runs")
)

func (s Route) Endpoint(op Operation) (Endpoint, error) {
	if s.State != StateReady {
		return Endpoint{}, fmt.Errorf("Worker is %s", s.State)
	}
	if op == Prompt && s.Mode == ModeOneShot {
		return Endpoint{}, ErrUseRuns
	}
	if s.Worker.WorkerID == "" || s.Finished || s.Worker.Address == "" {
		return Endpoint{}, ErrUnavailable
	}
	return s.Worker, nil
}
