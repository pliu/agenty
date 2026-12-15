package session

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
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
		if !session.canBeginRun() {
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
