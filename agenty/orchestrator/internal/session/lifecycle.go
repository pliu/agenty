package session

import (
	"context"
	"errors"
	"time"
)

// A pod from another lifetime is disposable only if we recorded its exact
// identity and finished that run. Unknown resources require intervention.
func (svc *Service) Obsolete(ctx context.Context, s Session, runID, uid string) (bool, error) {
	if runID == "" || uid == "" || runID == s.Run.ID {
		return false, nil
	}
	runs, err := svc.Runs(ctx, s.ID)
	if err != nil {
		return false, err
	}
	for _, r := range runs {
		if r.ID == runID && r.WorkerID == uid && r.FinishedAt != "" {
			return true, nil
		}
	}
	return false, nil
}

func (svc *Service) Observe(ctx context.Context, s Session, state, reason, uid, address string) error {
	s.Run.Address = address
	return svc.Transition(ctx, s, state, reason, uid)
}

func (svc *Service) Retire(ctx context.Context, s Session, outcome RunStatus, reason, uid string) error {
	if outcome == RunIdle && s.Run.Pending != "" {
		outcome, reason = RunFailed, "Worker timed out before accepting the queued prompt"
	}
	s.Run.Finish(outcome)
	return svc.Transition(ctx, s, StateStopping, reason, uid)
}

func (svc *Service) Interrupt(ctx context.Context, s Session, uid string) error {
	if started, err := time.Parse(time.RFC3339Nano, s.Run.StartedAt); err == nil && time.Since(started) >= time.Minute {
		s.RestartCount = 0
	}
	return svc.Transition(ctx, s, StateRecovering, "Worker interrupted", uid)
}

var ErrRejected = errors.New("worker rejected the queued prompt")
var ErrEndpointChanged = errors.New("worker endpoint identity changed")

// Each attempt (including a retry after an ambiguous response) must win
// admission against the current session revision and controller fence.
func (svc *Service) Dispatch(ctx context.Context, s *Session, send func(context.Context) (int64, error)) error {
	if s.State != StateReady || s.DesiredState != DesiredRunning || s.Run.Pending == "" || s.Run.FinishedAt != "" {
		return nil
	}
	if s.Run.Status == RunQueued {
		s.Run.Status = RunDispatching
		ok, err := svc.save(ctx, *s)
		if !ok || err != nil {
			return err
		}
		s.Revision++
	}
	if s.Run.Status != RunDispatching {
		return nil
	}
	admission, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	turn, err := svc.store.WithDispatch(admission, *s, send)
	if err != nil || turn == 0 {
		return err
	}
	s.Run.Pending = ""
	s.Run.TurnID = turn
	s.Run.Status = RunRunning
	_, err = svc.save(ctx, *s)
	return err
}

// BindVolume persists the first claim identity before a worker can mount it.
func (svc *Service) BindVolume(ctx context.Context, s *Session, uid string) (bool, error) {
	if s.VolumeID != "" {
		return s.VolumeID == uid, nil
	}
	s.VolumeID = uid
	ok, err := svc.save(ctx, *s)
	if ok && err == nil {
		s.Revision++
	}
	return ok, err
}
