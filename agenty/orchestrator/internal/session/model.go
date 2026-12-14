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
	Profile string `json:"profile,omitempty"`
	Issuer  string `json:"-"`
	Subject string `json:"-"`
}

type Options struct {
	Binding  Binding `json:"-"`
	Policy   string  `json:"policy"`
	Provider string  `json:"provider"`
	Model    string  `json:"model"`
	Mode     string  `json:"mode"`
	Title    string  `json:"title"`
}

// Reader is a short-lived, credential-free mount of a stopped session.
// It never changes the identity or result of the last agent run.
type Reader struct {
	ID, WorkerID, Address, Until string
}

type Session struct {
	Binding
	Reader Reader `json:"-"`

	InitialTitle string      `json:"-"`
	ResourceKey  string      `json:"-"`
	Failure      FailureCode `json:"-"`

	EstimatedCostUSD *float64 `json:"estimated_cost_usd"`
	CostPartial      bool     `json:"cost_partial"`
	ID               string   `json:"id"`
	Provider         string   `json:"provider"`
	Model            string   `json:"model,omitempty"`
	State            string   `json:"state"`
	DesiredState     string   `json:"desired_state"`
	RecoveryStarted  string   `json:"-"`
	RestartCount     int      `json:"-"`
	Reason           string   `json:"reason,omitempty"`
	CreatedAt        string   `json:"created_at"`
	Policy           string   `json:"policy"`
	Revision         int64    `json:"-"`
	VolumeID         string   `json:"-"`
	Mode             string   `json:"mode"`
	Title            string   `json:"title,omitempty"`
	Run              Run      `json:"run,omitzero"`
}

// A run owns one worker lifetime. Its turns and responses live on the worker volume.
type Run struct {
	MissingEvidence bool   `json:"-"`
	ReadyAt         string `json:"-"`
	ExitRecorded    bool   `json:"-"`

	ID          string    `json:"id"`
	Status      RunStatus `json:"status"`
	StartedAt   string    `json:"started_at"`
	FinishedAt  string    `json:"finished_at,omitempty"`
	TurnID      int64     `json:"turn_id,omitempty"`
	Address     string    `json:"-"`
	WorkerID    string    `json:"-"`
	Key         string    `json:"-"`
	Digest      string    `json:"-"`
	Pending     string    `json:"-"`
	FinalTurnID int64     `json:"-"` // optional exit evidence for the final lifecycle write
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
func (s Session) Active() bool { return slices.Contains(ActiveStates(), s.State) }

// CostUpdate carries either a provider session total or an incremental turn
// estimate. A missing price is different from a known zero-cost turn.
type CostUpdate struct {
	PreviousTurnID *int64 // previous generated report, independent of event ID gaps
	NanoUSD        *int64
	Cumulative     bool
	Partial        bool
}

// RunSummary is a read-only projection. It cannot be used for lifecycle writes.
type RunSummary struct {
	ID         string    `json:"id"`
	Status     RunStatus `json:"status"`
	StartedAt  string    `json:"started_at"`
	FinishedAt string    `json:"finished_at,omitempty"`
	TurnID     int64     `json:"turn_id,omitempty"`
}

func (s Run) Summary() RunSummary {
	return RunSummary{
		ID:         s.ID,
		Status:     s.Status,
		StartedAt:  s.StartedAt,
		FinishedAt: s.FinishedAt,
		TurnID:     s.TurnID,
	}
}

// Summary is a read-only projection. It cannot be used for lifecycle writes.
type Summary struct {
	Binding
	EstimatedCostUSD *float64   `json:"estimated_cost_usd"`
	CostPartial      bool       `json:"cost_partial"`
	ID               string     `json:"id"`
	Provider         string     `json:"provider"`
	Model            string     `json:"model,omitempty"`
	State            string     `json:"state"`
	DesiredState     string     `json:"desired_state"`
	Reason           string     `json:"reason,omitempty"`
	CreatedAt        string     `json:"created_at"`
	Policy           string     `json:"policy"`
	Mode             string     `json:"mode"`
	Title            string     `json:"title,omitempty"`
	Run              RunSummary `json:"run,omitzero"`
}

func (s Session) Summary() Summary {
	return Summary{
		Binding:          s.Binding,
		EstimatedCostUSD: s.EstimatedCostUSD,
		CostPartial:      s.CostPartial,
		ID:               s.ID,
		Provider:         s.Provider,
		Model:            s.Model,
		State:            s.State,
		DesiredState:     s.DesiredState,
		Reason:           s.Reason,
		CreatedAt:        s.CreatedAt,
		Policy:           s.Policy,
		Mode:             s.Mode,
		Title:            s.Title,
		Run:              s.Run.Summary(),
	}
}
