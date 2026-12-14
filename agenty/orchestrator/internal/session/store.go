package session

import "context"

type Population struct {
	Provider, Mode, State string
	Count                 int
}

// Store persists session metadata and its current run atomically.
// Insert returns the existing record for a duplicate nonempty creation key.
// CompareAndSwap and Delete return false for stale revisions. New run keys
// are unique within a session. Deletion includes the session's run records.
type Store interface {
	Insert(ctx context.Context, session Session, key string) (Session, error)
	Get(ctx context.Context, id string) (Session, error)
	// Summary and List exclude private worker addresses and queued prompts.
	Summary(ctx context.Context, id string) (Summary, error)
	Population(ctx context.Context) ([]Population, error)
	List(ctx context.Context, states ...string) ([]Summary, error)
	// WithDispatch serializes a bounded worker admission request against Stop, Delete and takeover.
	// Return zero without calling send when the snapshot is obsolete.
	WithDispatch(ctx context.Context, expected Session, send func(context.Context) (int64, error)) (int64, error)
	CompareAndSwap(ctx context.Context, next Session) (bool, error)
	Delete(ctx context.Context, id string, revision int64) (bool, error)
	// AdvanceReport atomically records the highest turn and applies its cost once.
	// This cursor is independent of the lifecycle revision and never moves backwards.
	AdvanceReport(ctx context.Context, id, runID, workerID string, turn int64, cost CostUpdate) (bool, error)
	FindRun(ctx context.Context, id, key string) (Run, error)
	Runs(ctx context.Context, id string) ([]Run, error)
}

// ScopedStore holds a controller's current write fence. The plain Store used
// by API replicas does not acquire or validate shard ownership.
type ScopedStore interface {
	Store
	Check(context.Context, string) error
}
type Changes interface {
	Listen(context.Context, []int, func(string), func(bool)) error
}
type ControllerStore interface {
	Changes
	Fence(context.Context, []int, func(context.Context, []int) error) (ScopedStore, error)
	ActiveIDs(context.Context, []int) ([]string, error)
}
