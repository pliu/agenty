package runtime

import (
	"context"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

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

// WorkerRef identifies one expected agent or read-only history pod.
type WorkerRef struct {
	ID, ResourceKey, RunID, WorkerID, Provider string
	Reader                                     bool
}

type WorkerSpec struct {
	WorkerRef
	Model, Mode, Policy string
}

type VolumeRef struct {
	ID, ResourceKey, VolumeID string
}

// WorkerRuntime owns the worker and its persistent volume independently.
// Observe returns nil on a cache miss or uncertain identity. Refresh reads live state.
// An existing identity must match before any destructive operation.
type WorkerRuntime interface {
	Observe(context.Context, WorkerRef) (*Worker, error)
	// Refresh verifies identity and state directly before automatic teardown or rerouting.
	Refresh(context.Context, WorkerRef) (*Worker, error)
	EnsureVolume(context.Context, VolumeRef) (string, error)
	Ensure(context.Context, WorkerSpec) (*Worker, error)
	Stop(context.Context, string, string) error
	DeleteState(context.Context, VolumeRef) (gone bool, err error)
}
