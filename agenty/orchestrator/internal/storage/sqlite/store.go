package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	_ "modernc.org/sqlite"
)

var _ session.Store = (*Store)(nil)

type Store struct {
	db *sql.DB
}

// Open opens or migrates the SQLite session metadata database.
func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`
		PRAGMA foreign_keys = ON;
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
	if err := migrateStore(db); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func migrateStore(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version int
	if err := tx.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if version == 0 {
		_, err = tx.Exec(`
			ALTER TABLE sessions ADD COLUMN mode TEXT NOT NULL DEFAULT 'interactive';
			ALTER TABLE sessions ADD COLUMN title TEXT NOT NULL DEFAULT '';
			ALTER TABLE sessions ADD COLUMN started_at TEXT NOT NULL DEFAULT '';
			UPDATE sessions SET started_at = created_at;
			PRAGMA user_version = 1;
		`)
		if err != nil {
			return err
		}
	}
	if version < 2 {
		if _, err := tx.Exec(`
			ALTER TABLE sessions ADD COLUMN claim_uid TEXT NOT NULL DEFAULT '';
			PRAGMA user_version = 2;
		`); err != nil {
			return err
		}
	}
	if version < 3 {
		if _, err := tx.Exec(`
			ALTER TABLE sessions ADD COLUMN policy TEXT NOT NULL DEFAULT 'ask';
			ALTER TABLE sessions ADD COLUMN revision INTEGER NOT NULL DEFAULT 0;
			ALTER TABLE sessions ADD COLUMN run_id TEXT NOT NULL DEFAULT '';
			UPDATE sessions SET policy = 'unattended' WHERE mode = 'one-shot';
			UPDATE sessions SET run_id = lower(hex(randomblob(16)))
				WHERE state <> 'stopped' OR mode = 'interactive' OR started_at <> created_at;
			CREATE TABLE runs (
				id TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
				status TEXT NOT NULL, started_at TEXT NOT NULL, finished_at TEXT NOT NULL,
				pod_uid TEXT NOT NULL, turn_id INTEGER NOT NULL, request_key TEXT,
				digest TEXT NOT NULL, pending TEXT NOT NULL, UNIQUE(session_id, request_key)
			);
			INSERT INTO runs SELECT run_id, id,
				CASE state WHEN 'ready' THEN 'running' WHEN 'starting' THEN 'starting'
					WHEN 'failed' THEN 'failed' ELSE 'stopped' END,
				started_at, '', pod_uid, 0, NULL, '', '' FROM sessions WHERE run_id <> '';
			ALTER TABLE sessions DROP COLUMN pod_uid;
			ALTER TABLE sessions DROP COLUMN started_at;
			PRAGMA user_version = 3;
		`); err != nil {
			return err
		}
	}
	if version < 4 {
		if _, err := tx.Exec(`
            ALTER TABLE sessions ADD COLUMN desired_state TEXT NOT NULL DEFAULT 'stopped';
            ALTER TABLE sessions ADD COLUMN restart_count INTEGER NOT NULL DEFAULT 0;
            UPDATE sessions SET desired_state = CASE
                WHEN state IN ('starting','ready') THEN 'running'
                WHEN state = 'deleting' THEN 'deleted'
                ELSE 'stopped' END;
            PRAGMA user_version = 4;
        `); err != nil {
			return err
		}
	}
	if version < 5 {
		if _, err := tx.Exec(`ALTER TABLE runs ADD COLUMN reported_turn INTEGER NOT NULL DEFAULT 0;
            PRAGMA user_version = 5;`); err != nil {
			return err
		}
	}
	if version < 6 {
		if _, err := tx.Exec(`ALTER TABLE sessions ADD COLUMN cost_nano_usd INTEGER;
            ALTER TABLE sessions ADD COLUMN cost_partial INTEGER NOT NULL DEFAULT 0;
            UPDATE sessions SET cost_partial=1 WHERE id IN
                (SELECT session_id FROM runs WHERE reported_turn>0 OR turn_id>0 OR status IN ('running','completed','interrupted','cancelled'));
            PRAGMA user_version = 6;`); err != nil {
			return err
		}
	}
	return tx.Commit()
}

const selectSessions = `SELECT s.id, s.provider, s.model, s.state, s.desired_state, s.restart_count, s.reason, s.created_at,
	s.mode, s.title, s.claim_uid, s.policy, s.revision, s.run_id, s.cost_nano_usd / 1000000000.0, s.cost_partial,
	COALESCE(r.status,''), COALESCE(r.started_at,''), COALESCE(r.finished_at,''),
	COALESCE(r.pod_uid,''), COALESCE(r.turn_id,0), COALESCE(r.request_key,''),
	COALESCE(r.digest,''), COALESCE(r.pending,'')
	FROM sessions s LEFT JOIN runs r ON r.id = s.run_id`

type scanner interface{ Scan(...any) error }

func readSession(row scanner) (session.Session, error) {
	var s session.Session
	r := &s.Run
	err := row.Scan(&s.ID, &s.Provider, &s.Model, &s.State, &s.DesiredState, &s.RestartCount, &s.Reason, &s.CreatedAt,
		&s.Mode, &s.Title, &s.VolumeID, &s.Policy, &s.Revision, &r.ID, &s.EstimatedCostUSD, &s.CostPartial,
		&r.Status, &r.StartedAt, &r.FinishedAt, &r.WorkerID, &r.TurnID, &r.Key, &r.Digest, &r.Pending)
	if errors.Is(err, sql.ErrNoRows) {
		return session.Session{}, session.ErrNotFound
	}
	return s, err
}

func saveRun(ctx context.Context, tx *sql.Tx, sess session.Session) error {
	r := sess.Run
	if r.ID == "" {
		return nil
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO runs
		(id, session_id, status, started_at, finished_at, pod_uid, turn_id, request_key, digest, pending)
		VALUES (?, ?, ?, ?, ?, ?, ?, NULLIF(?, ''), ?, ?)
		ON CONFLICT(id) DO UPDATE SET status=excluded.status, finished_at=excluded.finished_at,
		pod_uid=excluded.pod_uid, turn_id=excluded.turn_id, pending=excluded.pending`,
		r.ID, sess.ID, r.Status, r.StartedAt, r.FinishedAt, r.WorkerID, r.TurnID, r.Key, r.Digest, r.Pending)
	return err
}

func (s *Store) Insert(ctx context.Context, sess session.Session, key string) (session.Session, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return session.Session{}, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO sessions
		(id, idempotency_key, provider, model, mode, title, state, desired_state, created_at, policy, run_id)
		VALUES (?, NULLIF(?, ''), ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(idempotency_key) DO NOTHING`,
		sess.ID, key, sess.Provider, sess.Model, sess.Mode, sess.Title, sess.State, sess.DesiredState,
		sess.CreatedAt, sess.Policy, sess.Run.ID)
	if err != nil {
		return session.Session{}, err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return session.Session{}, err
	}
	if n == 0 {
		return readSession(tx.QueryRowContext(ctx, selectSessions+" WHERE s.idempotency_key = ?", key))
	}
	if err := saveRun(ctx, tx, sess); err != nil {
		return session.Session{}, err
	}
	return sess, tx.Commit()
}

func (s *Store) Get(ctx context.Context, id string) (session.Session, error) {
	return readSession(s.db.QueryRowContext(ctx, selectSessions+" WHERE s.id = ?", id))
}

func (s *Store) List(ctx context.Context, states ...string) ([]session.Session, error) {
	query := selectSessions
	var args []any
	if len(states) > 0 {
		query += " WHERE s.state IN (?" + strings.Repeat(",?", len(states)-1) + ")"
		for _, state := range states {
			args = append(args, state)
		}
	}
	rows, err := s.db.QueryContext(ctx, query+" ORDER BY s.created_at DESC, s.id", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []session.Session{}
	for rows.Next() {
		sess, err := readSession(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, sess)
	}
	return items, rows.Err()
}

func (s *Store) CompareAndSwap(ctx context.Context, next session.Session) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `UPDATE sessions SET state=?, desired_state=?, restart_count=?, reason=?, title=?, claim_uid=?,
		run_id=?, revision=revision+1 WHERE id=? AND revision=?`,
		next.State, next.DesiredState, next.RestartCount, next.Reason, next.Title, next.VolumeID, next.Run.ID, next.ID, next.Revision)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	if err != nil || n == 0 {
		return false, err
	}
	if err := saveRun(ctx, tx, next); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func (s *Store) Delete(ctx context.Context, id string, revision int64) (bool, error) {
	result, err := s.db.ExecContext(ctx, "DELETE FROM sessions WHERE id=? AND revision=?", id, revision)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

const selectRuns = `SELECT id,status,started_at,finished_at,pod_uid,turn_id,
	COALESCE(request_key,''),digest FROM runs WHERE session_id=?`

func readRun(row scanner) (session.Run, error) {
	var r session.Run
	err := row.Scan(&r.ID, &r.Status, &r.StartedAt, &r.FinishedAt, &r.WorkerID, &r.TurnID, &r.Key, &r.Digest)
	return r, err
}

func (s *Store) FindRun(ctx context.Context, id, key string) (session.Run, error) {
	r, err := readRun(s.db.QueryRowContext(ctx, selectRuns+" AND request_key=?", id, key))
	if errors.Is(err, sql.ErrNoRows) {
		return session.Run{}, nil
	}
	return r, err
}

func (s *Store) Runs(ctx context.Context, id string) ([]session.Run, error) {
	rows, err := s.db.QueryContext(ctx, selectRuns+" ORDER BY started_at DESC", id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	runs := []session.Run{}
	for rows.Next() {
		r, err := readRun(rows)
		if err != nil {
			return nil, err
		}
		runs = append(runs, r)
	}
	return runs, rows.Err()
}

func (s *Store) AdvanceReport(ctx context.Context, id, runID, workerID string, turn int64, cost session.CostUpdate) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `UPDATE runs SET reported_turn=?
        WHERE session_id=? AND id=? AND pod_uid=? AND reported_turn<?
        AND EXISTS(SELECT 1 FROM sessions WHERE id=? AND run_id=?)`, turn, id, runID, workerID, turn, id, runID)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	if err != nil || n == 0 {
		return false, err
	}

	// Lifecycle writes never overwrite this independent balance. A cumulative
	// snapshot can fill a previous gap, but a lower snapshot signals a reset.
	switch {
	case cost.NanoUSD == nil:
		_, err = tx.ExecContext(ctx, `UPDATE sessions SET cost_partial=1 WHERE id=?`, id)
	case cost.Cumulative:
		_, err = tx.ExecContext(ctx, `UPDATE sessions SET
            cost_nano_usd=max(coalesce(cost_nano_usd,0),?1),
            cost_partial=coalesce(cost_nano_usd,0)>?1 WHERE id=?2`, *cost.NanoUSD, id)
	default:
		_, err = tx.ExecContext(ctx, `UPDATE sessions SET
            cost_nano_usd=coalesce(cost_nano_usd,0)+?, cost_partial=cost_partial OR ? WHERE id=?`, *cost.NanoUSD, cost.Partial, id)
	}
	if err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// Population avoids materializing run metadata and queued prompts on every scrape.
func (s *Store) Population(ctx context.Context) ([]session.Population, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT provider,mode,state,count(*) FROM sessions GROUP BY provider,mode,state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var counts []session.Population
	for rows.Next() {
		var count session.Population
		if err := rows.Scan(&count.Provider, &count.Mode, &count.State, &count.Count); err != nil {
			return nil, err
		}
		counts = append(counts, count)
	}
	return counts, rows.Err()
}
