package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func (s *scopedStore) GetForReconcile(ctx context.Context, id string) (_ session.ReconcileState, opErr error) {
	defer s.measure("get_for_reconcile", time.Now(), &opErr)
	var item session.ReconcileState
	err := s.db.QueryRowContext(ctx, selectReconcile+" WHERE s.id=$1", id).Scan(reconcileFields(&item)...)
	if errors.Is(err, sql.ErrNoRows) {
		err = s.db.QueryRowContext(ctx, `SELECT id,resource_key,run_id,pod_uid,claim_uid FROM resource_cleanup WHERE id=$1 AND expires_at>now()`, id).Scan(&item.ID, &item.ResourceKey, &item.Run.ID, &item.Run.WorkerID, &item.VolumeID)
		if errors.Is(err, sql.ErrNoRows) {
			return session.ReconcileState{}, session.ErrNotFound
		}
		item.State = session.StateCleanup
	}
	return item, err
}

func (s *Store) CompareAndSwap(ctx context.Context, next session.Session) (_ bool, opErr error) {
	defer s.measure("compare_and_swap", time.Now(), &opErr)
	return s.write(ctx, next.ReconcileState, next.Title, session.Observation{}, nil)
}

func (s *scopedStore) SaveObservation(ctx context.Context, next session.ReconcileState, o session.Observation) (_ bool, opErr error) {
	defer s.measure("save_observation", time.Now(), &opErr)
	return s.write(ctx, next, "", o, s.checkFence)
}

func (s *Store) write(ctx context.Context, next session.ReconcileState, title string, o session.Observation, check func(context.Context, *sql.Tx, string) error) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if check != nil {
		if err := check(ctx, tx, next.ID); err != nil {
			return false, err
		}
	}
	var reported int64
	if o.FinalTurnID > 0 {
		err = tx.QueryRowContext(ctx, "SELECT last_reported_turn FROM sessions WHERE id=$1 AND revision=$2 FOR UPDATE", next.ID, next.Revision).Scan(&reported)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
	}
	result, err := tx.ExecContext(ctx, `UPDATE sessions SET state=$1, desired_state=$2, restart_count=$3, reason=$4, title=CASE WHEN title='' THEN $5 ELSE title END, claim_uid=$6,
		run_id=$7, recovery_started=$10, cost_partial=cost_partial OR $11,
        reader_id=$12, reader_uid=$13, reader_address=$14, reader_until=$15, startup_failures=$16,
        revision=revision+1 WHERE id=$8 AND revision=$9`,
		next.State, next.DesiredState, next.RestartCount, next.Reason, title, next.VolumeID, next.Run.ID, next.ID, next.Revision, next.RecoveryStarted, o.Incomplete(reported), next.Reader.ID, next.Reader.WorkerID, next.Reader.Address, next.Reader.Until, next.StartupFailures)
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

func (s *scopedStore) Delete(ctx context.Context, id string, revision int64) (_ bool, opErr error) {
	defer s.measure("delete", time.Now(), &opErr)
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
        INSERT INTO resource_cleanup(id,shard_id,resource_key,run_id,pod_uid,claim_uid,finished_workers)
        SELECT d.id,d.shard_id,d.resource_key,d.run_id,coalesce(r.pod_uid,''),d.claim_uid,
            COALESCE((SELECT jsonb_object_agg(id,pod_uid) FROM runs
                      WHERE session_id=d.id AND finished_at<>'' AND id<>d.run_id),'{}'::jsonb)
        FROM removed d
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
