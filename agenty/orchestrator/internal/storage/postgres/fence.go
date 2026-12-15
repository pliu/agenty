package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

type scopedStore struct {
	*Store
	token string
}

var ErrFenced = errors.New("controller no longer holds the shard write token")

// Fence returns a controller-only view of the same connection pool. Serialize
// takeovers before rechecking Kubernetes so a delayed old owner can't install
// its token after the new owner. Never publish the token until commit succeeds.
func (s *Store) Fence(ctx context.Context, shard int, verify func(context.Context, int) error) (session.ScopedStore, error) {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	next := scopedStore{Store: s, token: rand.Text()}
	result, err := tx.ExecContext(ctx, "UPDATE shard_fences SET token=$1 WHERE shard_id=$2", next.token, shard)
	if err != nil {
		return nil, err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if n != 1 {
		return nil, ErrFenced
	}
	if err := verify(ctx, shard); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &next, nil
}

// FOR SHARE holds the barrier through commit without serializing unrelated
// session writes in this shard. API edits use the ordinary revision checks.
func (s *scopedStore) checkFence(ctx context.Context, tx *sql.Tx, id string) error {
	if s.token == "" {
		return ErrFenced
	}
	var token string
	err := tx.QueryRowContext(ctx, "SELECT token FROM shard_fences WHERE shard_id=$1 FOR SHARE", session.Shard(id)).Scan(&token)
	if err != nil {
		return err
	}
	if s.token != token {
		return ErrFenced
	}
	return nil
}

// Check also rejects stale work before issuing external requests. Those
// requests retain their own UID preconditions and run idempotency keys.
func (s *scopedStore) Check(ctx context.Context, id string) error {
	var valid bool
	if err := s.db.QueryRowContext(ctx, "SELECT token=$1 FROM shard_fences WHERE shard_id=$2", s.token, session.Shard(id)).Scan(&valid); err != nil {
		return err
	}
	if !valid || s.token == "" {
		return ErrFenced
	}
	return nil
}
