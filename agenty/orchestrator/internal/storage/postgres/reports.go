package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/pricing"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func (s *Store) ReportSource(ctx context.Context, id string) (_ session.ReportSource, opErr error) {
	defer s.measure("report_source", time.Now(), &opErr)
	var source session.ReportSource
	err := s.db.QueryRowContext(ctx, `SELECT s.id,s.provider,s.mode,r.id,r.pod_uid
    FROM sessions s JOIN runs r ON r.id=s.run_id WHERE s.id=$1`, id).Scan(&source.ID, &source.Provider, &source.Mode, &source.RunID, &source.WorkerID)
	if errors.Is(err, sql.ErrNoRows) {
		return source, session.ErrNotFound
	}
	return source, err
}

func (s *Store) AdvanceReport(ctx context.Context, id, runID, workerID string, turn int64, cost session.CostUpdate) (_ bool, opErr error) {
	defer s.measure("advance_report", time.Now(), &opErr)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	// Lock in session-then-run order, matching lifecycle writes. A report
	// waiting behind a worker replacement must recheck the current run.
	var current, mode string
	var previous int64
	var balance pricing.Balance
	err = tx.QueryRowContext(ctx, "SELECT run_id,last_reported_turn,mode,cost_nano_usd,last_provider_total,cost_partial FROM sessions WHERE id=$1 FOR UPDATE", id).Scan(&current, &previous, &mode, &balance.NanoUSD, &balance.LastTotal, &balance.Partial)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && current != runID) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE runs SET reported_turn=$1,
        turn_id=CASE WHEN request_key IS NOT NULL AND turn_id=0 THEN $1 ELSE turn_id END
        WHERE session_id=$2 AND id=$3 AND pod_uid=$4 AND reported_turn<$1`, turn, id, runID, workerID)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	if err != nil || n == 0 {
		return false, err
	}

	// A report can arrive before the admission response. Close this
	// window under the same row lock so a stale dispatch cannot reopen it.
	repaired := false
	if mode == session.ModeOneShot {
		result, err := tx.ExecContext(ctx, `UPDATE runs SET pending='', status=$2 WHERE id=$1 AND pending<>'' AND finished_at=''`, runID, session.RunRunning)
		if err != nil {
			return false, err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return false, err
		}
		if n > 0 {
			repaired = true
			if _, err = tx.ExecContext(ctx, "UPDATE sessions SET revision=revision+1 WHERE id=$1", id); err != nil {
				return false, err
			}
		}
	}

	balance = balance.Advance(previous, cost)
	_, err = tx.ExecContext(ctx, `UPDATE sessions SET cost_nano_usd=$1,last_provider_total=$2,cost_partial=$3,last_reported_turn=$4 WHERE id=$5`, balance.NanoUSD, balance.LastTotal, balance.Partial, turn, id)
	if err != nil {
		return false, err
	}
	return true, s.commitChange(ctx, tx, id, repaired)
}
