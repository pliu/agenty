package session

import (
	"context"
	"errors"
	"time"
)

var ErrRejected = errors.New("worker rejected the queued prompt")
var ErrEndpointChanged = errors.New("worker endpoint identity changed")

// Admission is the locked state at the instant of dispatch. The prompt is
// immutable for a run and need not be loaded a second time under the lock.
type Admission struct {
	Revision                 int64
	State, DesiredState      string
	RunID, WorkerID, Address string
	Status                   RunStatus
	Pending, Finished        bool
}

type Receipt struct {
	TurnID int64
	Status RunStatus
}

func (s ReconcileState) Admission() Admission {
	return Admission{
		Revision: s.Revision, State: s.State, DesiredState: s.DesiredState, RunID: s.Run.ID,
		WorkerID: s.Run.WorkerID, Address: s.Run.Address, Status: s.Run.Status,
		Pending: s.Run.Pending != "", Finished: s.Run.FinishedAt != "",
	}
}

func (a Admission) eligible() bool {
	return a.State == StateReady && a.DesiredState == DesiredRunning && a.Pending && !a.Finished &&
		(a.Status == RunQueued || a.Status == RunDispatching)
}

// Dispatch reserves a run before the first attempt. Even a retry after an
// ambiguous response must win admission against Stop and controller takeover.
func (svc *Lifecycle) Dispatch(ctx context.Context, s *ReconcileState, send func(context.Context) (int64, error)) error {
	if !s.Admission().eligible() {
		return nil
	}
	if s.Run.Status == RunQueued {
		s.Run.Status = RunDispatching
		ok, err := svc.store.SaveObservation(ctx, *s, Observation{})
		if !ok || err != nil {
			return err
		}
		s.Revision++
	}
	expected := s.Admission()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var receipt Receipt
	err := svc.store.WithAdmission(ctx, s.ID, func(current Admission) (Receipt, error) {
		if current != expected {
			return Receipt{}, nil
		}
		turn, err := send(ctx)
		if err != nil || turn <= 0 {
			return Receipt{}, err
		}
		receipt = Receipt{TurnID: turn, Status: RunRunning}
		return receipt, nil
	})
	if err == nil && receipt.TurnID != 0 {
		s.Run.Pending = ""
		s.Run.TurnID = receipt.TurnID
		s.Run.Status = receipt.Status
		s.Revision++
	}
	return err
}
