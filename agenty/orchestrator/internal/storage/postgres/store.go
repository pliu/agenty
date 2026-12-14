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
	db            *sql.DB
	dsn           string
	token         string
	channelSuffix string
}

const DefaultPoolSize = 10

func Open(dsn string) (*Store, error) { return OpenWithLimit(dsn, DefaultPoolSize) }

func OpenWithLimit(dsn string, limit int) (*Store, error) {
	if limit < 1 {
		return nil, errors.New("database connection limit must be positive")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(limit)
	db.SetMaxIdleConns(4)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// PostgreSQL runs the multi-statement schema in one implicit transaction.
	if _, err := db.ExecContext(ctx, strings.ReplaceAll(schema, "@shard_count@", strconv.Itoa(session.ShardCount))); err != nil {
		db.Close()
		return nil, err
	}
	// PostgreSQL NOTIFY channels span all schemas in a database.
	var suffix string
	if err := db.QueryRowContext(ctx, `SELECT CASE WHEN current_schema()='public' THEN '' ELSE '_'||current_schema()::regnamespace::oid::text END`).Scan(&suffix); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db, dsn: dsn, channelSuffix: suffix}, nil
}

func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *Store) Close() error { return s.db.Close() }

const summaryColumns = `SELECT s.id, s.profile_id, s.owner_issuer, s.owner_subject, s.provider, s.model, s.state, s.desired_state, s.reason, s.created_at,
	s.mode, s.title, s.policy, s.run_id, s.cost_nano_usd::double precision / 1000000000.0, s.cost_partial,
	COALESCE(r.status,''), COALESCE(r.started_at,''), COALESCE(r.finished_at,''),
	COALESCE(r.turn_id,0)`
const sessionJoin = ` FROM sessions s LEFT JOIN runs r ON r.id = s.run_id`
const selectSessions = summaryColumns + `, s.restart_count, s.recovery_started, s.claim_uid, s.revision, COALESCE(s.initial_title,s.title),
    s.resource_key, s.reader_id, s.reader_uid, s.reader_address, s.reader_until,
    COALESCE(r.ready_at,''), COALESCE(r.exit_recorded,false),
    COALESCE(r.pod_uid,''), COALESCE(r.address,''), COALESCE(r.request_key,''), COALESCE(r.digest,''), COALESCE(r.pending,'')` + sessionJoin
const selectSummaries = summaryColumns + sessionJoin

type scanner interface{ Scan(...any) error }

func readSession(row scanner) (session.Session, error) {
	return scanSession(row, true)
}
func scanSession(row scanner, private bool) (session.Session, error) {
	var s session.Session
	r := &s.Run
	dest := []any{&s.ID, &s.Profile, &s.Issuer, &s.Subject, &s.Provider, &s.Model, &s.State, &s.DesiredState, &s.Reason, &s.CreatedAt,
		&s.Mode, &s.Title, &s.Policy, &r.ID, &s.EstimatedCostUSD, &s.CostPartial,
		&r.Status, &r.StartedAt, &r.FinishedAt, &r.TurnID}
	if private {
		dest = append(dest, &s.RestartCount, &s.RecoveryStarted, &s.VolumeID, &s.Revision, &s.InitialTitle, &s.ResourceKey, &s.Reader.ID, &s.Reader.WorkerID, &s.Reader.Address, &s.Reader.Until, &r.ReadyAt, &r.ExitRecorded, &r.WorkerID, &r.Address, &r.Key, &r.Digest, &r.Pending)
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
		(id, session_id, status, started_at, finished_at, pod_uid, turn_id, request_key, digest, pending, address,ready_at,exit_recorded)
		VALUES ($1,$2,$3,$4,$5,$6,$7,NULLIF($8,''),$9,$10,$11,$12,$13)
		ON CONFLICT(id) DO UPDATE SET status=excluded.status, finished_at=excluded.finished_at,
		pod_uid=excluded.pod_uid, address=excluded.address, turn_id=greatest(runs.turn_id,excluded.turn_id), pending=excluded.pending,ready_at=excluded.ready_at,exit_recorded=excluded.exit_recorded`,
		r.ID, sess.ID, r.Status, r.StartedAt, r.FinishedAt, r.WorkerID, r.TurnID, r.Key, r.Digest, r.Pending, r.Address, r.ReadyAt, r.ExitRecorded)
	return err
}

func (s *Store) Insert(ctx context.Context, sess session.Session, key string) (session.Session, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return session.Session{}, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO sessions
		(id, idempotency_key, provider, model, mode, title, state, desired_state, created_at, policy, run_id, shard_id,initial_title,resource_key,profile_id,owner_issuer,owner_subject)
		VALUES ($1,NULLIF($2,''),$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$6,$13,$14,$15,$16) ON CONFLICT(owner_issuer,owner_subject,profile_id,idempotency_key) DO NOTHING`,
		sess.ID, key, sess.Provider, sess.Model, sess.Mode, sess.Title, sess.State, sess.DesiredState,
		sess.CreatedAt, sess.Policy, sess.Run.ID, session.Shard(sess.ID), sess.ResourceKey, sess.Profile, sess.Issuer, sess.Subject)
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
	if err := saveRun(ctx, tx, sess); err != nil {
		return session.Session{}, err
	}
	return sess, s.commitChange(ctx, tx, sess.ID, true)
}

func (s *Store) Get(ctx context.Context, id string) (session.Session, error) {
	item, err := readSession(s.db.QueryRowContext(ctx, selectSessions+" WHERE s.id = $1", id))
	if s.token != "" && errors.Is(err, session.ErrNotFound) {
		err = s.db.QueryRowContext(ctx, `SELECT id,resource_key,run_id,pod_uid,claim_uid FROM resource_cleanup WHERE id=$1 AND expires_at>now()`, id).Scan(&item.ID, &item.ResourceKey, &item.Run.ID, &item.Run.WorkerID, &item.VolumeID)
		if errors.Is(err, sql.ErrNoRows) {
			return session.Session{}, session.ErrNotFound
		}
		item.State = session.StateCleanup
	}
	return item, err
}

func (s *Store) Summary(ctx context.Context, id string) (session.Summary, error) {
	item, err := scanSession(s.db.QueryRowContext(ctx, selectSummaries+" WHERE s.id=$1", id), false)
	return item.Summary(), err
}
func (s *Store) List(ctx context.Context, states ...string) ([]session.Summary, error) {
	return s.list(ctx, "($1::text[] IS NULL OR s.state = ANY($1))", pq.Array(states))
}

func (s *Store) ListBound(ctx context.Context, issuer, subject string, profiles []string) ([]session.Summary, error) {
	return s.list(ctx, "s.owner_issuer=$1 AND s.owner_subject=$2 AND s.profile_id=ANY($3)", issuer, subject, pq.Array(profiles))
}

func (s *Store) list(ctx context.Context, condition string, args ...any) ([]session.Summary, error) {
	rows, err := s.db.QueryContext(ctx, selectSummaries+" WHERE "+condition+" ORDER BY s.created_at::timestamptz DESC, s.id", args...)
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
	result, err := tx.ExecContext(ctx, `UPDATE sessions SET state=$1, desired_state=$2, restart_count=$3, reason=$4, title=CASE WHEN title='' THEN $5 ELSE title END, claim_uid=$6,
		run_id=$7, recovery_started=$10, cost_partial=cost_partial OR last_reported_turn<$11 OR $12,
        reader_id=$13, reader_uid=$14, reader_address=$15, reader_until=$16,
        revision=revision+1 WHERE id=$8 AND revision=$9`,
		next.State, next.DesiredState, next.RestartCount, next.Reason, next.Title, next.VolumeID, next.Run.ID, next.ID, next.Revision, next.RecoveryStarted, next.Run.FinalTurnID, next.Run.MissingEvidence, next.Reader.ID, next.Reader.WorkerID, next.Reader.Address, next.Reader.Until)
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
	return true, s.commitChange(ctx, tx, next.ID, true)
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
	result, err := tx.ExecContext(ctx, `WITH removed AS (
        DELETE FROM sessions WHERE id=$1 AND revision=$2 RETURNING id,shard_id,resource_key,run_id,claim_uid)
        INSERT INTO resource_cleanup(id,shard_id,resource_key,run_id,pod_uid,claim_uid)
        SELECT d.id,d.shard_id,d.resource_key,d.run_id,coalesce(r.pod_uid,''),d.claim_uid FROM removed d
        LEFT JOIN runs r ON r.id=d.run_id`, id, revision)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	if err != nil || n == 0 {
		return false, err
	}
	return true, s.commitChange(ctx, tx, id, false)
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

func (s *Store) FinishedWorker(ctx context.Context, id, runID, uid string, verified bool) (bool, error) {
	var exists bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM runs WHERE session_id=$1 AND id=$2 AND (pod_uid=$3 OR (pod_uid='' AND $4)) AND finished_at<>'')`, id, runID, uid, verified).Scan(&exists)
	return exists, err
}

func (s *Store) Runs(ctx context.Context, id string) ([]session.RunSummary, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,status,started_at,finished_at,turn_id FROM runs WHERE session_id=$1 ORDER BY started_at::timestamptz DESC`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	runs := []session.RunSummary{}
	for rows.Next() {
		var r session.RunSummary
		if err := rows.Scan(&r.ID, &r.Status, &r.StartedAt, &r.FinishedAt, &r.TurnID); err != nil {
			return nil, err
		}
		runs = append(runs, r)
	}
	return runs, rows.Err()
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

func (s *Store) UpdateTitle(ctx context.Context, id, title string, onlyIfEmpty bool) (session.Session, error) {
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
