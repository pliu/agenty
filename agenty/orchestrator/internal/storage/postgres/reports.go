package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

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
	var state session.ReportState
	err = tx.QueryRowContext(ctx, "SELECT run_id,last_reported_turn,mode,cost_nano_usd,last_provider_total,cost_partial FROM sessions WHERE id=$1 FOR UPDATE", id).Scan(&state.RunID, &state.LastReported, &state.Mode, &state.Balance.NanoUSD, &state.Balance.LastTotal, &state.Balance.Partial)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	err = tx.QueryRowContext(ctx, `SELECT pod_uid,reported_turn,turn_id,pending<>'',finished_at<>'',status FROM runs WHERE session_id=$1 AND id=$2 FOR UPDATE`, id, state.RunID).Scan(&state.WorkerID, &state.Reported, &state.TurnID, &state.Pending, &state.Finished, &state.Status)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	pending := state.Pending
	if !state.Accept(runID, workerID, turn, cost) {
		return false, nil
	}
	repaired := pending != state.Pending
	_, err = tx.ExecContext(ctx, `UPDATE runs SET reported_turn=$1,turn_id=$2,status=$3,pending=CASE WHEN $4 THEN pending ELSE '' END WHERE id=$5`, state.Reported, state.TurnID, state.Status, state.Pending, state.RunID)
	if err != nil {
		return false, err
	}
	b := state.Balance
	_, err = tx.ExecContext(ctx, `UPDATE sessions SET cost_nano_usd=$1,last_provider_total=$2,cost_partial=$3,last_reported_turn=$4,revision=revision+($5::boolean)::int WHERE id=$6`, b.NanoUSD, b.LastTotal, b.Partial, state.LastReported, repaired, id)
	if err != nil {
		return false, err
	}
	return true, s.commitChange(ctx, tx, id, repaired)
}
