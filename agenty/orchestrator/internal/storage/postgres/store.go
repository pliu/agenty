package postgres

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/lib/pq"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

//go:embed schema.sql
var schema string

var _ session.Store = (*Store)(nil)

type Store struct {
	db    *sql.DB
	dsn   string
	token string
}

func Open(dsn string) (*Store, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(4)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// PostgreSQL runs the multi-statement schema in one implicit transaction.
	if _, err := db.ExecContext(ctx, strings.ReplaceAll(schema, "@shard_count@", strconv.Itoa(session.ShardCount))); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db, dsn: dsn}, nil
}

func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *Store) Close() error { return s.db.Close() }

const summaryColumns = `SELECT s.id, s.provider, s.model, s.state, s.desired_state, s.restart_count, s.recovery_started, s.reason, s.created_at,
	s.mode, s.title, s.claim_uid, s.policy, s.revision, s.run_id, s.cost_nano_usd::double precision / 1000000000.0, s.cost_partial,
	COALESCE(r.status,''), COALESCE(r.started_at,''), COALESCE(r.finished_at,''),
	COALESCE(r.turn_id,0)`
const sessionJoin = ` FROM sessions s LEFT JOIN runs r ON r.id = s.run_id`
const selectSessions = summaryColumns + `, COALESCE(r.pod_uid,''), COALESCE(r.address,''), COALESCE(r.request_key,''), COALESCE(r.digest,''), COALESCE(r.pending,'')` + sessionJoin
const selectSummaries = summaryColumns + sessionJoin

type scanner interface{ Scan(...any) error }

func readSession(row scanner) (session.Session, error) {
	return scanSession(row, true)
}
func scanSession(row scanner, private bool) (session.Session, error) {
	var s session.Session
	r := &s.Run
	dest := []any{&s.ID, &s.Provider, &s.Model, &s.State, &s.DesiredState, &s.RestartCount, &s.RecoveryStarted, &s.Reason, &s.CreatedAt,
		&s.Mode, &s.Title, &s.VolumeID, &s.Policy, &s.Revision, &r.ID, &s.EstimatedCostUSD, &s.CostPartial,
		&r.Status, &r.StartedAt, &r.FinishedAt, &r.TurnID}
	if private {
		dest = append(dest, &r.WorkerID, &r.Address, &r.Key, &r.Digest, &r.Pending)
	}
	err := row.Scan(dest...)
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
		(id, session_id, status, started_at, finished_at, pod_uid, turn_id, request_key, digest, pending, address)
		VALUES ($1,$2,$3,$4,$5,$6,$7,NULLIF($8,''),$9,$10,$11)
		ON CONFLICT(id) DO UPDATE SET status=excluded.status, finished_at=excluded.finished_at,
		pod_uid=excluded.pod_uid, address=excluded.address, turn_id=excluded.turn_id, pending=excluded.pending`,
		r.ID, sess.ID, r.Status, r.StartedAt, r.FinishedAt, r.WorkerID, r.TurnID, r.Key, r.Digest, r.Pending, r.Address)
	return err
}

func (s *Store) Insert(ctx context.Context, sess session.Session, key string) (session.Session, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return session.Session{}, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO sessions
		(id, idempotency_key, provider, model, mode, title, state, desired_state, created_at, policy, run_id, shard_id)
		VALUES ($1,NULLIF($2,''),$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) ON CONFLICT(idempotency_key) DO NOTHING`,
		sess.ID, key, sess.Provider, sess.Model, sess.Mode, sess.Title, sess.State, sess.DesiredState,
		sess.CreatedAt, sess.Policy, sess.Run.ID, session.Shard(sess.ID))
	if err != nil {
		return session.Session{}, err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return session.Session{}, err
	}
	if n == 0 {
		return readSession(tx.QueryRowContext(ctx, selectSessions+" WHERE s.idempotency_key = $1", key))
	}
	if err := saveRun(ctx, tx, sess); err != nil {
		return session.Session{}, err
	}
	return sess, commitChange(ctx, tx, sess.ID, true)
}

func (s *Store) Get(ctx context.Context, id string) (session.Session, error) {
	return readSession(s.db.QueryRowContext(ctx, selectSessions+" WHERE s.id = $1", id))
}

func (s *Store) Summary(ctx context.Context, id string) (session.Summary, error) {
	item, err := scanSession(s.db.QueryRowContext(ctx, selectSummaries+" WHERE s.id=$1", id), false)
	return item.Summary(), err
}
func (s *Store) List(ctx context.Context, states ...string) ([]session.Summary, error) {
	rows, err := s.db.QueryContext(ctx, selectSummaries+
		" WHERE ($1::text[] IS NULL OR s.state = ANY($1)) ORDER BY s.created_at::timestamptz DESC, s.id", pq.Array(states))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []session.Summary{}
	for rows.Next() {
		sess, err := scanSession(rows, false)
		if err != nil {
			return nil, err
		}
		items = append(items, sess.Summary())
	}
	return items, rows.Err()
}

func (s *Store) CompareAndSwap(ctx context.Context, next session.Session) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if err := s.checkFence(ctx, tx, next.ID); err != nil {
		return false, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE sessions SET state=$1, desired_state=$2, restart_count=$3, reason=$4, title=$5, claim_uid=$6,
		run_id=$7, recovery_started=$10, revision=revision+1 WHERE id=$8 AND revision=$9`,
		next.State, next.DesiredState, next.RestartCount, next.Reason, next.Title, next.VolumeID, next.Run.ID, next.ID, next.Revision, next.RecoveryStarted)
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
	return true, commitChange(ctx, tx, next.ID, true)
}

func (s *Store) Delete(ctx context.Context, id string, revision int64) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if err := s.checkFence(ctx, tx, id); err != nil {
		return false, err
	}
	result, err := tx.ExecContext(ctx, "DELETE FROM sessions WHERE id=$1 AND revision=$2", id, revision)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	if err != nil || n == 0 {
		return false, err
	}
	return true, commitChange(ctx, tx, id, false)
}

const selectRuns = `SELECT id,status,started_at,finished_at,pod_uid,turn_id,
	COALESCE(request_key,''),digest FROM runs WHERE session_id=$1`

func readRun(row scanner) (session.Run, error) {
	var r session.Run
	err := row.Scan(&r.ID, &r.Status, &r.StartedAt, &r.FinishedAt, &r.WorkerID, &r.TurnID, &r.Key, &r.Digest)
	return r, err
}

func (s *Store) FindRun(ctx context.Context, id, key string) (session.Run, error) {
	r, err := readRun(s.db.QueryRowContext(ctx, selectRuns+" AND request_key=$2", id, key))
	if errors.Is(err, sql.ErrNoRows) {
		return session.Run{}, nil
	}
	return r, err
}

func (s *Store) Runs(ctx context.Context, id string) ([]session.Run, error) {
	rows, err := s.db.QueryContext(ctx, selectRuns+" ORDER BY started_at::timestamptz DESC", id)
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
	// Lock in session-then-run order, matching lifecycle writes. A report
	// waiting behind a worker replacement must recheck the current run.
	var current string
	err = tx.QueryRowContext(ctx, "SELECT run_id FROM sessions WHERE id=$1 FOR UPDATE", id).Scan(&current)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && current != runID) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE runs SET reported_turn=$1
        WHERE session_id=$2 AND id=$3 AND pod_uid=$4 AND reported_turn<$1`, turn, id, runID, workerID)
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
		_, err = tx.ExecContext(ctx, `UPDATE sessions SET cost_partial=true WHERE id=$1`, id)
	case cost.Cumulative:
		// A lower reading may contain restored history. Keep the balance,
		// flag that gap and use this reading as the next delta baseline.
		_, err = tx.ExecContext(ctx, `UPDATE sessions SET
            cost_nano_usd=coalesce(cost_nano_usd,0)+greatest(0,$1::bigint-coalesce(last_provider_total,cost_nano_usd,0)),
            cost_partial=coalesce(cost_nano_usd,0)>least($1,coalesce(last_provider_total,$1)),
            last_provider_total=$1 WHERE id=$2`, *cost.NanoUSD, id)
	default:
		_, err = tx.ExecContext(ctx, `UPDATE sessions SET
            cost_nano_usd=coalesce(cost_nano_usd,0)+$1, cost_partial=cost_partial OR $2 WHERE id=$3`, *cost.NanoUSD, cost.Partial, id)
	}
	if err != nil {
		return false, err
	}
	return true, commitChange(ctx, tx, id, false)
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
