package runtime

import (
	"context"
	"errors"
	"github.com/pliu/agenty/agenty/orchestrator/internal/provider"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

type Provider = provider.Info

type WorkerPhase string

const (
	Starting WorkerPhase = "starting"
	Ready    WorkerPhase = "ready"
	Failed   WorkerPhase = "failed"
)

type Worker struct {
	ID             string
	State          WorkerPhase
	Reason         string
	Address        string // host:port, only valid when ready
	Failure        session.FailureCode
	ExitRecorded   bool
	AdmittedTurnID int64
	FinalTurnID    int64             // worker-reported watermark on exit
	Outcome        session.RunStatus // terminal result, if reported
	UnreadySince   time.Time
	Deleting       bool
	Exited         bool // terminal even if the runtime lost the process exit details
}

var (
	ErrForeignWorker = errors.New("worker belongs to a different session")
	ErrIdentity      = errors.New("worker identity changed")
)

// OtherRun identifies a same-session pod whose lifetime must be checked.
type OtherRun struct {
	RunID, UID       string
	Verified, Reader bool
}

func (*OtherRun) Error() string { return "worker belongs to another run" }

// Rejected indicates a permanent provisioning error safe to display to the user.
// Other provisioning errors are retried with backoff.
type Rejected struct {
	Failure session.FailureCode
	Reason  string
}

func (e *Rejected) Error() string { return e.Reason }

// WorkerRuntime owns the worker and its persistent volume independently.
// Observe returns nil on a cache miss or uncertain identity. Refresh reads live state.
// An existing identity must match before any destructive operation.
type WorkerRuntime interface {
	Observe(context.Context, session.Session) (*Worker, error)
	// Refresh verifies identity and state directly before automatic teardown or rerouting.
	Refresh(context.Context, session.Session) (*Worker, error)
	EnsureVolume(context.Context, session.Session) (string, error)
	Ensure(context.Context, session.Session) (*Worker, error)
	Stop(context.Context, session.Session, string) error
	DeleteState(context.Context, session.Session) (gone bool, err error)
}

// Directory resolves only ready workers with a matching identity.
type Directory interface {
	Ready() bool
	Endpoint(session.Session) (address string, err error)
	Providers() []Provider
}

// StoredDirectory lets API replicas route using the latest committed observation
// without mounting a Kubernetes token or maintaining their own pod informers.
type StoredDirectory struct {
	Catalog []Provider
	Synced  func() bool
}

func (d StoredDirectory) Ready() bool           { return d.Synced == nil || d.Synced() }
func (d StoredDirectory) Providers() []Provider { return d.Catalog }
func (d StoredDirectory) Endpoint(s session.Session) (string, error) {
	if s.State != session.StateReady || s.Run.WorkerID == "" || s.Run.FinishedAt != "" {
		return "", nil
	}
	return s.Run.Address, nil
}
