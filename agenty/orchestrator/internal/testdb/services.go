package testdb

import (
	"context"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Services lets integration tests simulate both roles against a shared store.
type Services struct {
	*session.Service
	*session.Lifecycle
}

func Both(db session.Store) *Services { return &Services{session.New(db), session.NewLifecycle(db)} }

func (s *Services) Get(ctx context.Context, id string) (session.Session, error) {
	return s.Service.Get(ctx, id)
}
