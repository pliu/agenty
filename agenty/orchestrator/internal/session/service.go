package session

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

type Lifecycle struct {
	store        LifecycleStore
	OnTransition func(before, after Session)
}

func NewLifecycle(store LifecycleStore) *Lifecycle { return &Lifecycle{store: store} }

type Service struct {
	*Lifecycle
	catalog SessionStore
}

func New(store SessionStore) *Service {
	return &Service{Lifecycle: NewLifecycle(store), catalog: store}
}

func (s *Lifecycle) Get(ctx context.Context, id string) (Session, error) {
	return s.store.Get(ctx, id)
}

func (s *Service) List(ctx context.Context, states ...string) ([]Summary, error) {
	return s.catalog.List(ctx, states...)
}

func (s *Service) Runs(ctx context.Context, id string) ([]RunSummary, error) {
	return s.catalog.Runs(ctx, id)
}

func newID() string {
	var id [16]byte
	rand.Read(id[:])
	return hex.EncodeToString(id[:])
}

func now() string { return time.Now().UTC().Format(time.RFC3339Nano) }

const (
	MaxTitleRunes = 80
	MaxKeyBytes   = 128
)

var ErrInvalidOptions = errors.New("invalid session options")

func validTitle(title string) bool {
	return utf8.RuneCountInString(title) <= MaxTitleRunes && !strings.ContainsRune(title, 0)
}

func (opts *Options) Normalize() error {
	if opts.Mode == "" {
		opts.Mode = ModeInteractive
	}
	if opts.Mode != ModeInteractive && opts.Mode != ModeOneShot {
		return fmt.Errorf("%w: expected interactive or one-shot", ErrInvalidOptions)
	}
	if opts.Policy == "" {
		opts.Policy = PolicyAsk
		if opts.Mode == ModeOneShot {
			opts.Policy = PolicyBypass
		}
	}
	if opts.Policy != PolicyAsk && !(opts.Mode == ModeOneShot && opts.Policy == PolicyBypass) {
		return fmt.Errorf("%w: expected ask, or bypass for one-shot only", ErrInvalidOptions)
	}
	opts.Model = strings.TrimSpace(opts.Model)
	opts.Title = strings.TrimSpace(opts.Title)
	if len(opts.Model) > 128 || !validTitle(opts.Title) || strings.ContainsRune(opts.Model, 0) {
		return fmt.Errorf("%w: invalid model or title", ErrInvalidOptions)
	}
	return nil
}

func (s *Service) Create(ctx context.Context, opts Options, key string) (Session, error) {
	if err := opts.Normalize(); err != nil {
		return Session{}, err
	}
	if len(key) > MaxKeyBytes {
		return Session{}, fmt.Errorf("%w: idempotency key too long", ErrInvalidOptions)
	}
	session := Session{ID: newID(), Provider: opts.Provider, Model: opts.Model, Mode: opts.Mode,
		Title: opts.Title, Policy: opts.Policy, CreatedAt: now(), State: StateStopped, DesiredState: DesiredStopped}
	if opts.Mode == ModeInteractive {
		session.start()
	}
	result, err := s.catalog.Insert(ctx, session, key)
	if err != nil {
		return Session{}, err
	}
	if result.Provider != opts.Provider || result.Mode != opts.Mode || result.Model != opts.Model || result.Policy != opts.Policy {
		return Session{}, ErrIdempotencyConflict
	}
	return result, nil
}

func (session *Session) start() {
	session.DesiredState = DesiredRunning
	session.State, session.Reason = StateStarting, ""
	session.Run = Run{ID: newID(), StartedAt: now(), Status: RunStarting}
}

func (r *Run) Finish(outcome RunStatus) {
	r.Address = ""
	if r.ID != "" && r.FinishedAt == "" {
		r.FinishedAt, r.Status, r.Pending = now(), outcome, ""
	}
}

func (s *Lifecycle) save(ctx context.Context, next Session) (bool, error) {
	return s.store.CompareAndSwap(ctx, next)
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
		if session.Mode == ModeInteractive && (session.State == StateStopped || session.State == StateFailed) {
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
		session.RecoveryStarted = ""
		session.Run.Finish(RunCancelled)
	})
}

func (s *Service) MarkDeleting(ctx context.Context, id string) (Session, error) {
	return s.update(ctx, id, func(session *Session) {
		session.DesiredState = DesiredDeleted
		session.State = StateDeleting
		session.RecoveryStarted = ""
		session.Run.Finish(RunCancelled)
	})
}

func (s *Lifecycle) Remove(ctx context.Context, session Session) error {
	if session.State != StateDeleting {
		return nil
	}
	_, err := s.store.Delete(ctx, session.ID, session.Revision)
	return err
}

func (s *Service) SetTitle(ctx context.Context, id, title string, onlyIfEmpty bool) (Session, error) {
	title = strings.TrimSpace(title)
	if title == "" || !validTitle(title) {
		return Session{}, fmt.Errorf("%w: title must be between 1 and %d characters", ErrInvalidOptions, MaxTitleRunes)
	}
	return s.update(ctx, id, func(session *Session) {
		if !onlyIfEmpty || session.Title == "" {
			session.Title = title
		}
	})
}

func (s *Lifecycle) Transition(ctx context.Context, session Session, state, reason, uid string) error {
	before := session
	session.State, session.Reason = state, reason
	if state != StateRecovering && state != StateStarting {
		session.RecoveryStarted = ""
	}
	if uid != "" {
		session.Run.WorkerID = uid
	}
	switch state {
	case StateReady:
		if session.Run.Pending == "" {
			session.Run.Status = RunRunning
		}
	case StateFailed:
		session.DesiredState = DesiredStopped
		session.RestartCount = 0
		session.Run.Finish(RunFailed)
	case StateRecovering:
		session.Run.Finish(RunInterrupted)
		if session.RecoveryStarted == "" {
			session.RecoveryStarted = session.Run.FinishedAt
		}
		session.RestartCount++
	case StateStopping, StateStopped:
		session.DesiredState = DesiredStopped
		session.RestartCount = 0
		session.Run.Finish(RunInterrupted)
	}
	_, err := s.transition(ctx, before, session)
	return err
}

// Restart begins a distinct worker lifetime only after the interrupted run has
// been committed and its worker has disappeared. A racing Stop or Delete wins.
func (s *Lifecycle) Restart(ctx context.Context, current Session) error {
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
		previous, err := s.catalog.FindRun(ctx, id, key)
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
		before := session
		session.start()
		session.Run.Key, session.Run.Digest, session.Run.Pending = key, digest, text
		session.Run.Status = RunQueued
		if session.Title == "" {
			title := []rune(strings.Join(strings.Fields(text), " "))
			session.Title = string(title[:min(len(title), MaxTitleRunes)])
		}
		ok, err := s.transition(ctx, before, session)
		if err != nil {
			return Run{}, err
		}
		if ok {
			return session.Run, nil
		}
	}
}

func (s *Lifecycle) transition(ctx context.Context, before, after Session) (bool, error) {
	ok, err := s.save(ctx, after)
	if ok && err == nil && before.State != after.State && s.OnTransition != nil {
		s.OnTransition(before, after)
	}
	return ok, err
}

func (s *Service) Summary(ctx context.Context, id string) (Summary, error) {
	return s.catalog.Summary(ctx, id)
}
