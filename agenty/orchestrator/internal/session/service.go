package session

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

type Service struct {
	store     SessionStore
	OnCreated func(provider, mode string)
}

func New(store SessionStore) *Service { return &Service{store: store} }

func (s *Service) Get(ctx context.Context, id string) (Session, error) {
	return s.store.Get(ctx, id)
}

func (s *Service) ListOwned(ctx context.Context, issuer, subject string) ([]Summary, error) {
	return s.store.ListOwned(ctx, issuer, subject)
}

func (s *Service) Runs(ctx context.Context, id string) ([]RunSummary, error) {
	return s.store.Runs(ctx, id)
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
	session := Session{Binding: opts.Binding, ID: newID(), Provider: opts.Provider, Model: opts.Model, Mode: opts.Mode,
		Title: opts.Title, InitialTitle: opts.Title, ResourceKey: newID(), Policy: opts.Policy, CreatedAt: now(), State: StateStopped, DesiredState: DesiredStopped}
	if opts.Mode == ModeInteractive {
		session.start()
	}
	result, err := s.store.Insert(ctx, session, key)
	if err != nil {
		return Session{}, err
	}
	if result.Binding != opts.Binding || result.InitialTitle != opts.Title || result.Provider != opts.Provider || result.Mode != opts.Mode || result.Model != opts.Model || result.Policy != opts.Policy {
		return Session{}, ErrIdempotencyConflict
	}
	if result.ID == session.ID && s.OnCreated != nil {
		s.OnCreated(result.Provider, result.Mode)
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
		ok, err := s.store.CompareAndSwap(ctx, next)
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
			session.StartupFailures = 0
			session.RestartCount = 0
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
		session.StartupFailures = 0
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

func (s *Service) SetTitle(ctx context.Context, id, title string, onlyIfEmpty bool) (Session, error) {
	title = strings.TrimSpace(title)
	if title == "" || !validTitle(title) {
		return Session{}, fmt.Errorf("%w: title must be between 1 and %d characters", ErrInvalidOptions, MaxTitleRunes)
	}
	return s.store.UpdateTitle(ctx, id, title, onlyIfEmpty)
}

func (s *Service) Summary(ctx context.Context, id string) (Summary, error) {
	return s.store.Summary(ctx, id)
}

var ErrNoHistory = errors.New("no session volume was created")
var ErrReaderExpiring = errors.New("history reader is shutting down")

// RequestHistory schedules a read-only worker. Multiple clients share a
// bounded access window. Only the controller can publish its endpoint.
func (s *Service) RequestHistory(ctx context.Context, id string) (Session, error) {
	result, err := s.update(ctx, id, func(item *Session) {
		if item.State == StateStopped && item.VolumeID != "" && item.Reader.ID == "" {
			item.Reader = Reader{ID: newID(), Until: time.Now().UTC().Add(90 * time.Second).Format(time.RFC3339Nano)}
		}
	})
	if err != nil {
		return Session{}, err
	}
	if result.State != StateStopped {
		return Session{}, ErrBusy
	}
	if result.VolumeID == "" {
		return Session{}, ErrNoHistory
	}
	until, _ := time.Parse(time.RFC3339Nano, result.Reader.Until)
	if time.Until(until) < time.Second {
		return Session{}, ErrReaderExpiring
	}
	return result, nil
}
