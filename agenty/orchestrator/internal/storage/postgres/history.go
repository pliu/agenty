package postgres

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/history"
)

//go:embed history.sql
var historySchema string

// Transcripts uses an independent database connection pool and schema.
type Transcripts struct {
	operations
	db *sql.DB
}

func OpenHistory(dsn string, limit int) (*Transcripts, error) {
	return openHistory(dsn, limit, historySchema)
}

// OpenHistoryForCleanup leaves initialization to the API. Only a deletion
// needs a connection, and it must be retried if the database is unavailable.
func OpenHistoryForCleanup(dsn string, limit int) (*Transcripts, error) {
	return openHistory(dsn, limit, "")
}

func openHistory(dsn string, limit int, ddl string) (*Transcripts, error) {
	if dsn == "" {
		return nil, errors.New("set HISTORY_DATABASE_URL")
	}
	db, err := openPool(dsn, limit, ddl)
	if err != nil {
		return nil, err
	}
	return &Transcripts{db: db}, nil
}

func (s *Transcripts) Close() error { return s.db.Close() }

// A session lock orders deletes and writes even for the very first prompt.
// The control-plane lookup uses a plain read, including during one-shot dispatch.
func (s *Transcripts) change(ctx context.Context, id string, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", id); err != nil {
		return err
	}
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Transcripts) DeleteHistory(ctx context.Context, id string) (err error) {
	defer s.measure("history_delete", time.Now(), &err)
	return s.change(ctx, id, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "DELETE FROM turns WHERE session_id=$1", id)
		return err
	})
}

func (s *Transcripts) Apply(ctx context.Context, id string, w history.Write, check func() error) (r history.Receipt, err error) {
	defer s.measure("history_apply", time.Now(), &err)
	err = s.change(ctx, id, func(tx *sql.Tx) error {
		if err := check(); err != nil {
			return err
		}
		if w.TurnID == 0 {
			return admit(ctx, tx, id, w, &r)
		}
		// Accept an identical retry, but never replace a terminal result.
		return tx.QueryRowContext(ctx, `UPDATE turns SET status=$1,reply=$2,failure=$3
 WHERE session_id=$4 AND run_id=$5 AND id=$6
   AND (status='running' OR (status=$1 AND reply=$2 AND failure=$3))
 RETURNING id,status`, w.Status, w.Reply, w.Failure, id, w.RunID, w.TurnID).Scan(&r.TurnID, &r.Status)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return r, history.ErrConflict
	}
	return r, err
}

func admit(ctx context.Context, tx *sql.Tx, id string, w history.Write, r *history.Receipt) error {
	var matches, sameRun, sameAttempt bool
	err := tx.QueryRowContext(ctx, `SELECT id,status,prompt=$3,run_id=$4,attempt=$5,recovered,
 id=(SELECT min(id) FROM turns WHERE session_id=$1) FROM turns
 WHERE session_id=$1 AND request_key=$2`, id, w.Key, w.Prompt, w.RunID, w.Attempt).Scan(&r.TurnID, &r.Status, &matches, &sameRun, &sameAttempt, &r.Interrupted, &r.First)
	if err == nil {
		if !matches {
			return history.ErrConflict
		}
		if r.Status == "running" && !sameRun {
			r.Status = "interrupted"
		}
		r.Dispatch = !w.LookupOnly && sameRun && sameAttempt && r.Status == "running"
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if w.LookupOnly {
		return nil
	}
	// Once a new worker admits a turn, a previous run can no longer complete.
	// The RETURNING subquery sees the pre-insert snapshot. Concurrent
	// admissions for this session are serialized by change.
	r.Status, r.Dispatch = "running", true
	return tx.QueryRowContext(ctx, `WITH stale AS (
    UPDATE turns SET status='interrupted'
    WHERE session_id=$1 AND run_id<>$2 AND status='running' RETURNING id
 )
 INSERT INTO turns(session_id,run_id,request_key,attempt,prompt,recovered)
 VALUES($1,$2,$3,$4,$5,EXISTS(SELECT FROM stale))
 ON CONFLICT DO NOTHING RETURNING id,recovered,NOT EXISTS(SELECT FROM turns WHERE session_id=$1)`, id, w.RunID, w.Key, w.Attempt, w.Prompt).Scan(&r.TurnID, &r.Interrupted, &r.First)
}

func (s *Transcripts) List(ctx context.Context, id string) (turns []history.Turn, err error) {
	defer s.measure("history_list", time.Now(), &err)
	rows, err := s.db.QueryContext(ctx, "SELECT id,run_id,prompt,reply,status,failure,started_at FROM turns WHERE session_id=$1 ORDER BY id", id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var t history.Turn
		if err = rows.Scan(&t.ID, &t.RunID, &t.Prompt, &t.Reply, &t.Status, &t.Failure, &t.Started); err != nil {
			return nil, err
		}
		turns = append(turns, t)
	}
	return turns, rows.Err()
}
