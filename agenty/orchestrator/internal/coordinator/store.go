package coordinator

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"

	_ "modernc.org/sqlite"
)

const (
	starting = "starting"
	ready    = "ready"
	failed   = "failed"
	stopping = "stopping"
	stopped  = "stopped"
)

var errIdempotencyConflict = errors.New("idempotency key already used for different session options")

type Session struct {
	ID        string `json:"id"`
	Provider  string `json:"provider"`
	Model     string `json:"model,omitempty"`
	State     string `json:"state"`
	Reason    string `json:"reason,omitempty"`
	CreatedAt string `json:"created_at"`
	PodUID    string `json:"-"`
}

const sessionColumns = "id, provider, model, state, reason, created_at, pod_uid"

type store struct {
	db *sql.DB
}

func openStore(path string) (*store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`
		PRAGMA journal_mode = WAL;
		PRAGMA synchronous = FULL;
		CREATE TABLE IF NOT EXISTS sessions (
			id TEXT PRIMARY KEY,
			idempotency_key TEXT UNIQUE,
			provider TEXT NOT NULL,
			model TEXT NOT NULL,
			state TEXT NOT NULL,
			reason TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			pod_uid TEXT NOT NULL DEFAULT ''
		);
	`)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &store{db: db}, nil
}

func readSession(row interface{ Scan(...any) error }) (Session, error) {
	var session Session
	err := row.Scan(&session.ID, &session.Provider, &session.Model, &session.State,
		&session.Reason, &session.CreatedAt, &session.PodUID)
	return session, err
}

func (s *store) create(ctx context.Context, provider, model, key string) (Session, error) {
	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		return Session{}, err
	}
	id := hex.EncodeToString(random)
	created := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO sessions (id, idempotency_key, provider, model, state, created_at)
		VALUES (?, NULLIF(?, ''), ?, ?, ?, ?)
		ON CONFLICT(idempotency_key) DO NOTHING`, id, key, provider, model, starting, created)
	if err != nil {
		return Session{}, err
	}
	if key == "" {
		return s.get(ctx, id)
	}
	session, err := readSession(s.db.QueryRowContext(ctx,
		"SELECT "+sessionColumns+" FROM sessions WHERE idempotency_key = ?", key))
	if err == nil && (session.Provider != provider || session.Model != model) {
		return Session{}, errIdempotencyConflict
	}
	return session, err
}

func (s *store) get(ctx context.Context, id string) (Session, error) {
	return readSession(s.db.QueryRowContext(ctx, "SELECT "+sessionColumns+" FROM sessions WHERE id = ?", id))
}

func (s *store) list(ctx context.Context, activeOnly bool) ([]Session, error) {
	query := "SELECT " + sessionColumns + " FROM sessions"
	if activeOnly {
		query += " WHERE state IN ('starting', 'ready', 'stopping')"
	}
	rows, err := s.db.QueryContext(ctx, query+" ORDER BY created_at DESC, id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	sessions := []Session{}
	for rows.Next() {
		session, err := readSession(rows)
		if err != nil {
			return nil, err
		}
		sessions = append(sessions, session)
	}
	return sessions, rows.Err()
}

func (s *store) transition(ctx context.Context, session Session, state, reason, uid string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE sessions SET state = ?, reason = ?, pod_uid = ?
		WHERE id = ? AND state = ? AND pod_uid = ?`,
		state, reason, uid, session.ID, session.State, session.PodUID)
	return err
}

func (s *store) stop(ctx context.Context, id string) (Session, error) {
	_, err := s.db.ExecContext(ctx,
		"UPDATE sessions SET state = ?, reason = '' WHERE id = ? AND state NOT IN (?, ?)",
		stopping, id, stopping, stopped)
	if err != nil {
		return Session{}, err
	}
	return s.get(ctx, id)
}
