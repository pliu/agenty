package session

import (
	"errors"
	"slices"
)

const (
	StateStarting   = "starting"
	StateReady      = "ready"
	StateFailed     = "failed"
	StateRecovering = "recovering"
	StateStopping   = "stopping"
	StateStopped    = "stopped"
	StateDeleting   = "deleting"
	StateCleanup    = "cleanup" // controller-only tombstone

	DesiredRunning = "running"
	DesiredStopped = "stopped"
	DesiredDeleted = "deleted"

	ModeInteractive = "interactive"
	ModeOneShot     = "one-shot"
	PolicyAsk       = "ask"
	PolicyBypass    = "bypass"
)

var (
	ErrBusy                = errors.New("session already has a run or is being deleted")
	ErrNotFound            = errors.New("session does not exist")
	ErrIdempotencyConflict = errors.New("idempotency key already used for different request")
)

// Binding is immutable across runs. Only the API supplies it at creation.
type Binding struct {
	Profile  string `json:"profile,omitempty"`
	Identity string `json:"-"`
	Issuer   string `json:"-"`
	Subject  string `json:"-"`
}

// Reader is a short-lived, credential-free mount of a stopped session.
// It never changes the identity or result of the last agent run.
type Reader struct {
	ID, WorkerID, Address, Until string
}

type Session struct {
	ReconcileState
	Binding
	InitialTitle     string   `json:"-"`
	EstimatedCostUSD *float64 `json:"estimated_cost_usd"`
	CostPartial      bool     `json:"cost_partial"`
	CreatedAt        string   `json:"created_at"`
	Title            string   `json:"title,omitempty"`
}

// ReconcileState contains the lifecycle data a controller can act on.
type ReconcileState struct {
	Reader          Reader `json:"-"`
	ResourceKey     string `json:"-"`
	ID              string `json:"id"`
	Provider        string `json:"provider"`
	Model           string `json:"model,omitempty"`
	State           string `json:"state"`
	DesiredState    string `json:"desired_state"`
	RecoveryStarted string `json:"-"`
	StartupFailures int    `json:"-"`
	RestartCount    int    `json:"-"`
	Reason          string `json:"reason,omitempty"`
	Policy          string `json:"policy"`
	Revision        int64  `json:"-"`
	VolumeID        string `json:"-"`
	Mode            string `json:"mode"`
	Run             Run    `json:"run,omitzero"`
}

// A run owns one worker lifetime. Its turns and responses live on the worker volume.
type Run struct {
	ReadyAt      string `json:"-"`
	ExitRecorded bool   `json:"-"`

	ID         string    `json:"id"`
	Status     RunStatus `json:"status"`
	StartedAt  string    `json:"started_at"`
	FinishedAt string    `json:"finished_at,omitempty"`
	TurnID     int64     `json:"turn_id,omitempty"`
	Address    string    `json:"-"`
	WorkerID   string    `json:"-"`
	Key        string    `json:"-"`
	Digest     string    `json:"-"`
	Pending    string    `json:"-"`
}

type RunStatus string

const (
	RunStarting      RunStatus = "starting"
	RunQueued        RunStatus = "queued"
	RunDispatching   RunStatus = "dispatching"
	RunRunning       RunStatus = "running"
	RunFailed        RunStatus = "failed"
	RunInterrupted   RunStatus = "interrupted"
	RunCancelled     RunStatus = "cancelled"
	RunCompleted     RunStatus = "completed"
	RunIdle          RunStatus = "idle"
	RunStartupFailed RunStatus = "startup_failed"
)

func ActiveStates() []string {
	return []string{StateStarting, StateRecovering, StateStopping, StateDeleting, StateReady}
}
func (s ReconcileState) Active() bool { return slices.Contains(ActiveStates(), s.State) }

func (session *ReconcileState) start() {
	session.DesiredState = DesiredRunning
	session.State, session.Reason = StateStarting, ""
	session.Run = Run{ID: newID(), StartedAt: now(), Status: RunStarting}
}

func (r *Run) Finish(outcome RunStatus) { r.finishAt(outcome, now()) }

func (r *Run) finishAt(outcome RunStatus, at string) {
	r.Address = ""
	if r.ID != "" && r.FinishedAt == "" {
		r.FinishedAt, r.Status, r.Pending = at, outcome, ""
	}
}

func (s ReconcileState) canBeginRun() bool { return s.State == StateStopped || s.State == StateFailed }
