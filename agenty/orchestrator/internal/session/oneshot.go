package session

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

var ErrWrongMode = errors.New("run submission requires a one-shot session")

func (s *Service) Submit(ctx context.Context, id, key, text string) (Run, error) {
	key = strings.TrimSpace(key)
	if key == "" || len(key) > MaxKeyBytes {
		return Run{}, fmt.Errorf("%w: send an Idempotency-Key of up to %d bytes", ErrInvalidOptions, MaxKeyBytes)
	}
	hash := sha256.Sum256([]byte(text))
	digest := hex.EncodeToString(hash[:])
	for {
		session, err := s.Get(ctx, id)
		if err != nil {
			return Run{}, err
		}
		if session.Mode != ModeOneShot {
			return Run{}, ErrWrongMode
		}
		previous, err := s.store.FindRun(ctx, id, key)
		if err != nil {
			return Run{}, err
		}
		if previous.ID != "" {
			if previous.Digest != digest {
				return Run{}, ErrIdempotencyConflict
			}
			return previous, nil
		}
		if session.State != StateStopped && session.State != StateFailed {
			return Run{}, ErrBusy
		}
		session.start()
		session.Run.Key, session.Run.Digest, session.Run.Pending = key, digest, text
		session.Run.Status = RunQueued
		if session.Title == "" {
			title := []rune(strings.Join(strings.Fields(text), " "))
			session.Title = string(title[:min(len(title), MaxTitleRunes)])
		}
		ok, err := s.store.CompareAndSwap(ctx, session)
		if err != nil {
			return Run{}, err
		}
		if ok {
			return session.Run, nil
		}
	}
}

var ErrRejected = errors.New("worker rejected the queued prompt")
var ErrEndpointChanged = errors.New("worker endpoint identity changed")

// Each attempt (including a retry after an ambiguous response) must win
// admission against the current session revision and controller fence.
func (svc *Lifecycle) Dispatch(ctx context.Context, s *Session, send func(context.Context) (int64, error)) error {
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
	s.Revision++ // WithDispatch committed the receipt under the admission lock.
	return nil
}
