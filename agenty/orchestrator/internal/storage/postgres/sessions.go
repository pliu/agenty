package postgres

import (
	"context"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func (s *Store) Insert(ctx context.Context, sess session.Session, key string) (_ session.Session, opErr error) {
	defer s.measure("insert", time.Now(), &opErr)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return session.Session{}, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO sessions
		(id, idempotency_key, provider, model, mode, title, state, desired_state, created_at, policy, run_id, shard_id,initial_title,resource_key,profile_id,owner_issuer,owner_subject,profile_identity)
		VALUES ($1,NULLIF($2,''),$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$6,$13,$14,$15,$16,$17) ON CONFLICT(owner_issuer,owner_subject,profile_id,idempotency_key) DO NOTHING`,
		sess.ID, key, sess.Provider, sess.Model, sess.Mode, sess.Title, sess.State, sess.DesiredState,
		sess.CreatedAt, sess.Policy, sess.Run.ID, session.Shard(sess.ID), sess.ResourceKey, sess.Profile, sess.Issuer, sess.Subject, sess.Identity)
	if err != nil {
		return session.Session{}, err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return session.Session{}, err
	}
	if n == 0 {
		return readSession(tx.QueryRowContext(ctx, selectSessions+" WHERE s.idempotency_key = $1 AND s.profile_id=$2 AND s.owner_issuer=$3 AND s.owner_subject=$4", key, sess.Profile, sess.Issuer, sess.Subject))
	}
	if err := saveRun(ctx, tx, sess.ReconcileState); err != nil {
		return session.Session{}, err
	}
	return sess, s.commitChange(ctx, tx, sess.ID, true)
}

func (s *Store) Get(ctx context.Context, id string) (_ session.Session, opErr error) {
	defer s.measure("get", time.Now(), &opErr)
	return readSession(s.db.QueryRowContext(ctx, selectSessions+" WHERE s.id=$1", id))
}

func (s *Store) UpdateTitle(ctx context.Context, id, title string, onlyIfEmpty bool) (_ session.Session, opErr error) {
	defer s.measure("update_title", time.Now(), &opErr)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return session.Session{}, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `UPDATE sessions SET title=$2 WHERE id=$1 AND (NOT $3 OR title='') AND title<>$2`, id, title, onlyIfEmpty)
	if err != nil {
		return session.Session{}, err
	}
	item, err := readSession(tx.QueryRowContext(ctx, selectSessions+" WHERE s.id=$1", id))
	if err != nil {
		return session.Session{}, err
	}
	if n, err := result.RowsAffected(); err != nil || n == 0 {
		return item, err
	}
	return item, s.commitChange(ctx, tx, id, false)
}
