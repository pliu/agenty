package testdb

import (
	"context"
	"sync"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Services lets integration tests simulate both roles against a shared store.
type Services struct {
	*session.Service
	*session.Lifecycle
}

func Both(api session.SessionStore, db session.ControllerStore) *Services {
	return &Services{session.New(api), session.NewLifecycle(Controller(db))}
}

// Controller simulates owning all shards, acquiring real fences on first use.
func Controller(db session.ControllerStore) session.LifecycleStore { return &controller{db: db} }

type controller struct {
	db     session.ControllerStore
	mu     sync.Mutex
	scopes [session.ShardCount]session.ScopedStore
}

func (c *controller) scope(ctx context.Context, id string) (session.ScopedStore, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	shard := session.Shard(id)
	if c.scopes[shard] == nil {
		scoped, err := c.db.Fence(ctx, shard, func(context.Context, int) error { return nil })
		if err != nil {
			return nil, err
		}
		c.scopes[shard] = scoped
	}
	return c.scopes[shard], nil
}

func (c *controller) GetForReconcile(ctx context.Context, id string) (session.Session, error) {
	s, err := c.scope(ctx, id)
	if err != nil {
		return session.Session{}, err
	}
	return s.GetForReconcile(ctx, id)
}

func (c *controller) SaveObservation(ctx context.Context, next session.Session, o session.Observation) (bool, error) {
	s, err := c.scope(ctx, next.ID)
	if err != nil {
		return false, err
	}
	return s.SaveObservation(ctx, next, o)
}

func (c *controller) Delete(ctx context.Context, id string, revision int64) (bool, error) {
	s, err := c.scope(ctx, id)
	if err != nil {
		return false, err
	}
	return s.Delete(ctx, id, revision)
}

func (c *controller) WithDispatch(ctx context.Context, next session.Session, send func(context.Context) (int64, error)) (int64, error) {
	s, err := c.scope(ctx, next.ID)
	if err != nil {
		return 0, err
	}
	return s.WithDispatch(ctx, next, send)
}

func (c *controller) FinishedWorker(ctx context.Context, id, run, uid string, verified bool) (bool, error) {
	s, err := c.scope(ctx, id)
	if err != nil {
		return false, err
	}
	return s.FinishedWorker(ctx, id, run, uid, verified)
}
