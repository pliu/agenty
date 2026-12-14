package session

import "context"

type Population struct {
	Provider, Mode, State string
	Count                 int
}

// RevisionStore is shared by user commands and fenced observations.
type RevisionStore interface {
	Get(ctx context.Context, id string) (Session, error)
	CompareAndSwap(ctx context.Context, next Session) (bool, error)
}

// LifecycleStore is the write path for a single controller assignment.
type LifecycleStore interface {
	RevisionStore
	Delete(ctx context.Context, id string, revision int64) (bool, error)
	FinishedWorker(ctx context.Context, id, runID, uid string, verified bool) (bool, error)
	// WithDispatch serializes bounded admission against Stop, Delete and takeover.
	WithDispatch(ctx context.Context, expected Session, send func(context.Context) (int64, error)) (int64, error)
}

type Catalog interface {
	ListBound(context.Context, string, string, []string) ([]Summary, error)
	Summary(ctx context.Context, id string) (Summary, error)
	List(ctx context.Context, states ...string) ([]Summary, error)
	Runs(ctx context.Context, id string) ([]RunSummary, error)
}

type SessionStore interface {
	RevisionStore
	UpdateTitle(ctx context.Context, id, title string, onlyIfEmpty bool) (Session, error)
	Catalog
	// Insert returns the existing record for a duplicate nonempty key.
	Insert(ctx context.Context, session Session, key string) (Session, error)
	FindRun(ctx context.Context, id, key string) (Run, error)
}

type PopulationStore interface {
	Population(context.Context) ([]Population, error)
}

// ReportSource is the identity and pricing context for a turn. It never
// loads a queued prompt or a routing address.
type ReportSource struct {
	ID, Provider, Mode, RunID, WorkerID string
}

type ReportStore interface {
	ReportSource(context.Context, string) (ReportSource, error)
	AdvanceReport(ctx context.Context, id, runID, workerID string, turn int64, cost CostUpdate) (bool, error)
}

// Store is the complete data interface implemented by the backend.
type Store interface {
	LifecycleStore
	SessionStore
	PopulationStore
	ReportStore
}

// ScopedStore holds a controller's current write fence. The plain Store used
// by API replicas does not acquire or validate shard ownership.
type ScopedStore interface {
	LifecycleStore
	Check(context.Context, string) error
}

// A nil Target withdraws a shard subscription. Changes for one shard
// are ordered by its assignment lifetime.
type WorkSubscription struct {
	Shard  int
	Target interface {
		Enqueue(string)
		Rescan()
	}
}

type ControllerStore interface {
	ListenWork(context.Context, <-chan WorkSubscription, func(bool)) error
	Fence(context.Context, int, func(context.Context, int) error) (ScopedStore, error)
	ActiveIDs(context.Context, int) ([]string, error)
}
