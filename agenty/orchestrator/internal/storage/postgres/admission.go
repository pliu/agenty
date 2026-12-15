package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Hold the shard fence and session lock through the bounded admission call.
func (s *scopedStore) WithAdmission(ctx context.Context, id string, admit func(session.Admission) (session.Receipt, error)) (opErr error) {
	start := time.Now()
	var workerErr error
	defer func() {
		storageErr := opErr
		if workerErr != nil {
			storageErr = nil
		}
		s.measure("dispatch", start, &storageErr)
	}()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = s.checkFence(ctx, tx, id); err != nil {
		return err
	}
	var a session.Admission
	err = tx.QueryRowContext(ctx, `SELECT s.revision,s.state,s.desired_state,s.run_id,r.pod_uid,r.address,r.status,r.pending<>'',r.finished_at<>''
 FROM sessions s JOIN runs r ON r.id=s.run_id WHERE s.id=$1 FOR UPDATE OF s`, id).Scan(&a.Revision, &a.State, &a.DesiredState, &a.RunID, &a.WorkerID, &a.Address, &a.Status, &a.Pending, &a.Finished)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	sent := time.Now()
	receipt, workerErr := admit(a)
	start = start.Add(time.Since(sent))
	if workerErr != nil || receipt.TurnID == 0 {
		return workerErr
	}
	if _, err = tx.ExecContext(ctx, `UPDATE runs SET turn_id=$1,pending='',status=$2 WHERE id=$3`, receipt.TurnID, receipt.Status, a.RunID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE sessions SET revision=revision+1 WHERE id=$1", id); err != nil {
		return err
	}
	return s.commitChange(ctx, tx, id, true)
}
