package session

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Route is the complete projection needed by the proxy. It never includes
// the prompt, provider credentials or cost data.
type Route struct {
	Access
	State    string
	Reader   Reader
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
	History
	Prompt
)

var (
	ErrUnavailable   = errors.New("Worker is unavailable")
	ErrReaderPending = errors.New("Waiting for history reader")
	ErrUseRuns       = errors.New("Submit one-shot prompts through /runs")
)

// Endpoint resolves only committed worker identities. A stopped session
// may serve history during the reader lease, never live operations.
func (s Route) Endpoint(op Operation, now time.Time) (Endpoint, error) {
	if op == History && s.State == StateStopped && s.Reader.ID != "" {
		until, _ := time.Parse(time.RFC3339Nano, s.Reader.Until)
		if s.Reader.Address == "" || s.Reader.WorkerID == "" || !now.Before(until) {
			return Endpoint{}, ErrReaderPending
		}
		return Endpoint{Address: s.Reader.Address, WorkerID: s.Reader.WorkerID}, nil
	}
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
