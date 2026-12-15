package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func saveRun(ctx context.Context, tx *sql.Tx, sess session.ReconcileState) error {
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

const selectRuns = `SELECT id,status,started_at,finished_at,pod_uid,turn_id,
	COALESCE(request_key,''),digest FROM runs WHERE session_id=$1`

func readRun(row scanner) (session.Run, error) {
	var r session.Run
	err := row.Scan(&r.ID, &r.Status, &r.StartedAt, &r.FinishedAt, &r.WorkerID, &r.TurnID, &r.Key, &r.Digest)
	return r, err
}

func (s *Store) FindRun(ctx context.Context, id, key string) (_ session.Run, opErr error) {
	defer s.measure("find_run", time.Now(), &opErr)
	r, err := readRun(s.db.QueryRowContext(ctx, selectRuns+" AND request_key=$2", id, key))
	if errors.Is(err, sql.ErrNoRows) {
		return session.Run{}, nil
	}
	return r, err
}

func (s *scopedStore) FinishedWorker(ctx context.Context, id, runID string) (uid string, found bool, opErr error) {
	defer s.measure("finished_worker", time.Now(), &opErr)
	err := s.db.QueryRowContext(ctx, `SELECT pod_uid FROM runs WHERE session_id=$1 AND id=$2 AND finished_at<>''
 UNION ALL SELECT finished_workers->>($2::text) FROM resource_cleanup WHERE id=$1 AND expires_at>now()
 AND finished_workers ? ($2::text)`, id, runID).Scan(&uid)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return uid, err == nil, err
}

func (s *Store) Runs(ctx context.Context, id string) (_ []session.RunSummary, opErr error) {
	defer s.measure("runs", time.Now(), &opErr)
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
