package session

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"
)

type Service struct {
	store        Store
	changed      func(string)
	OnTransition func(before, after Session)
}

func New(store Store, changed func(string)) *Service {
	return &Service{store: store, changed: changed}
}

func (s *Service) Get(ctx context.Context, id string) (Session, error) {
	return s.store.Get(ctx, id)
}

func (s *Service) List(ctx context.Context, states ...string) ([]Session, error) {
	return s.store.List(ctx, states...)
}

func (s *Service) Runs(ctx context.Context, id string) ([]Run, error) {
	return s.store.Runs(ctx, id)
}

func newID() string {
	var id [16]byte
	rand.Read(id[:])
	return hex.EncodeToString(id[:])
}

func now() string { return time.Now().UTC().Format(time.RFC3339Nano) }

func (s *Service) notify(id string) {
	if s.changed != nil {
		s.changed(id)
	}
}

func (s *Service) Create(ctx context.Context, opts Options, key string) (Session, error) {
	if opts.Policy == "" {
		opts.Policy = PolicyAsk
		if opts.Mode == ModeOneShot {
			opts.Policy = PolicyBypass
		}
	}
	session := Session{ID: newID(), Provider: opts.Provider, Model: opts.Model, Mode: opts.Mode,
		Title: opts.Title, Policy: opts.Policy, CreatedAt: now(), State: StateStopped, DesiredState: DesiredStopped}
	if opts.Mode == ModeInteractive {
		session.start()
	}
	result, err := s.store.Insert(ctx, session, key)
	if err != nil {
		return Session{}, err
	}
	if result.Provider != opts.Provider || result.Mode != opts.Mode || result.Model != opts.Model || result.Policy != opts.Policy {
		return Session{}, ErrIdempotencyConflict
	}
	if result.ID == session.ID {
		s.notify(result.ID)
	}
	return result, nil
}

func (session *Session) start() {
	session.DesiredState = DesiredRunning
	session.State, session.Reason = StateStarting, ""
	session.Run = Run{ID: newID(), StartedAt: now(), Status: "starting"}
}

func (r *Run) Finish(outcome string) {
	r.Address = ""
	if r.ID != "" && r.FinishedAt == "" {
		r.FinishedAt, r.Status, r.Pending = now(), outcome, ""
	}
}

func (s *Service) Save(ctx context.Context, next Session) (bool, error) {
	ok, err := s.store.CompareAndSwap(ctx, next)
	if ok && err == nil {
		s.notify(next.ID)
	}
	return ok, err
}

// Retry user edits against the latest revision. Runtime observations use
// a single conditional write because they can become stale during an API call.
func (s *Service) update(ctx context.Context, id string, edit func(*Session)) (Session, error) {
	for {
		current, err := s.Get(ctx, id)
		if err != nil {
			return Session{}, err
		}
		next := current
		edit(&next)
		if next == current {
			return current, nil
		}
		ok, err := s.transition(ctx, current, next)
		if err != nil {
			return Session{}, err
		}
		if ok {
			next.Revision++
			return next, nil
		}
	}
}

func (s *Service) Start(ctx context.Context, id string) (Session, error) {
	return s.update(ctx, id, func(session *Session) {
		if session.State == StateStopped {
			session.start()
		}
	})
}

func (s *Service) Stop(ctx context.Context, id string) (Session, error) {
	return s.update(ctx, id, func(session *Session) {
		switch session.State {
		case StateStopped, StateStopping, StateDeleting:
			return
		}
		session.DesiredState = DesiredStopped
		session.RestartCount = 0
		session.State, session.Reason = StateStopping, ""
		session.Run.Finish("cancelled")
	})
}

func (s *Service) MarkDeleting(ctx context.Context, id string) (Session, error) {
	return s.update(ctx, id, func(session *Session) {
		session.DesiredState = DesiredDeleted
		session.State = StateDeleting
		session.Run.Finish("cancelled")
	})
}

func (s *Service) Remove(ctx context.Context, session Session) error {
	if session.State != StateDeleting {
		return nil
	}
	ok, err := s.store.Delete(ctx, session.ID, session.Revision)
	if ok && err == nil {
		s.notify(session.ID)
	}
	return err
}

func (s *Service) SetTitle(ctx context.Context, id, title string, onlyIfEmpty bool) (Session, error) {
	return s.update(ctx, id, func(session *Session) {
		if !onlyIfEmpty || session.Title == "" {
			session.Title = title
		}
	})
}

func (s *Service) Transition(ctx context.Context, session Session, state, reason, uid string) error {
	before := session
	session.State, session.Reason = state, reason
	if uid != "" {
		session.Run.WorkerID = uid
	}
	switch state {
	case StateReady:
		if session.Run.Pending == "" {
			session.Run.Status = "running"
		}
	case StateFailed:
		session.Run.Finish("failed")
	case StateRecovering:
		session.Run.Finish("interrupted")
		session.RestartCount++
	case StateStopping, StateStopped:
		session.DesiredState = DesiredStopped
		session.RestartCount = 0
		session.Run.Finish("interrupted")
	}
	_, err := s.transition(ctx, before, session)
	return err
}

// Restart begins a distinct worker lifetime only after the interrupted run has
// been committed and its worker has disappeared. A racing Stop or Delete wins.
func (s *Service) Restart(ctx context.Context, current Session) error {
	if current.State != StateRecovering || !current.WantsRecovery() {
		return nil
	}
	before := current
	current.start()
	_, err := s.transition(ctx, before, current)
	return err
}

func (s Session) WantsRecovery() bool {
	return s.Mode == ModeInteractive && s.DesiredState == DesiredRunning
}

var ErrWrongMode = errors.New("run submission requires a one-shot session")

func (s *Service) Submit(ctx context.Context, id, key, text string) (Run, error) {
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
		if session.State != StateStopped {
			return Run{}, ErrBusy
		}
		session.start()
		session.Run.Key, session.Run.Digest, session.Run.Pending = key, digest, text
		session.Run.Status = "queued"
		if session.Title == "" {
			title := []rune(strings.Join(strings.Fields(text), " "))
			session.Title = string(title[:min(len(title), 80)])
		}
		ok, err := s.Save(ctx, session)
		if err != nil {
			return Run{}, err
		}
		if ok {
			return session.Run, nil
		}
	}
}

func (s *Service) transition(ctx context.Context, before, after Session) (bool, error) {
	ok, err := s.Save(ctx, after)
	if ok && err == nil && before.State != after.State && s.OnTransition != nil {
		s.OnTransition(before, after)
	}
	return ok, err
}
