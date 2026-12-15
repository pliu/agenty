package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Keep each column list adjacent to its scan targets. API mutations require
// all three groups. Reconciliation never reads the owner, title or cost fields.
const stateColumns = `s.id,s.claim_uid,s.provider,s.model,s.state,s.desired_state,s.reason,s.mode,s.policy,s.run_id,
 COALESCE(r.status,''),COALESCE(r.started_at,''),COALESCE(r.finished_at,''),COALESCE(r.turn_id,0)`

func stateFields(s *session.ReconcileState) []any {
	return []any{&s.ID, &s.VolumeID, &s.Provider, &s.Model, &s.State, &s.DesiredState, &s.Reason, &s.Mode, &s.Policy, &s.Run.ID,
		&s.Run.Status, &s.Run.StartedAt, &s.Run.FinishedAt, &s.Run.TurnID}
}

const lifecycleColumns = `,s.restart_count,s.startup_failures,s.recovery_started,s.revision,s.resource_key,
 s.reader_id,s.reader_uid,s.reader_address,s.reader_until,
 COALESCE(r.ready_at,''),COALESCE(r.exit_recorded,false),COALESCE(r.pod_uid,''),COALESCE(r.address,''),
 COALESCE(r.pending,'')`

func reconcileFields(s *session.ReconcileState) []any {
	return append(stateFields(s), &s.RestartCount, &s.StartupFailures, &s.RecoveryStarted, &s.Revision, &s.ResourceKey,
		&s.Reader.ID, &s.Reader.WorkerID, &s.Reader.Address, &s.Reader.Until,
		&s.Run.ReadyAt, &s.Run.ExitRecorded, &s.Run.WorkerID, &s.Run.Address, &s.Run.Pending)
}

const metadataColumns = `,s.profile_id,s.profile_identity,s.owner_issuer,s.owner_subject,s.created_at,s.title,
 s.cost_nano_usd::double precision / 1000000000.0,s.cost_partial`

func metadataFields(s *session.Session) []any {
	return []any{&s.Profile, &s.Identity, &s.Issuer, &s.Subject, &s.CreatedAt, &s.Title, &s.EstimatedCostUSD, &s.CostPartial}
}

const sessionJoin = ` FROM sessions s LEFT JOIN runs r ON r.id=s.run_id`
const selectReconcile = "SELECT " + stateColumns + lifecycleColumns + sessionJoin
const selectSummaries = "SELECT " + stateColumns + metadataColumns + sessionJoin
const selectSessions = "SELECT " + stateColumns + lifecycleColumns + metadataColumns + `,s.initial_title,COALESCE(r.request_key,''),COALESCE(r.digest,'')` + sessionJoin

func readSession(row scanner) (session.Session, error) {
	var s session.Session
	fields := append(reconcileFields(&s.ReconcileState), metadataFields(&s)...)
	err := row.Scan(append(fields, &s.InitialTitle, &s.Run.Key, &s.Run.Digest)...)
	if errors.Is(err, sql.ErrNoRows) {
		return session.Session{}, session.ErrNotFound
	}
	return s, err
}

func readSummary(row scanner) (session.Summary, error) {
	var s session.Session
	err := row.Scan(append(stateFields(&s.ReconcileState), metadataFields(&s)...)...)
	if errors.Is(err, sql.ErrNoRows) {
		return session.Summary{}, session.ErrNotFound
	}
	return s.Summary(), err
}

// Route reads authorization and endpoint data together without loading a prompt.
func (s *Store) Route(ctx context.Context, id string) (_ session.Route, opErr error) {
	defer s.measure("route", time.Now(), &opErr)
	var r session.Route
	err := s.db.QueryRowContext(ctx, `SELECT s.profile_id,s.profile_identity,s.owner_issuer,s.owner_subject,s.mode,s.policy,s.state,
 s.reader_id,s.reader_uid,s.reader_address,s.reader_until,COALESCE(r.pod_uid,''),COALESCE(r.address,''),COALESCE(r.finished_at<>'',false)`+sessionJoin+" WHERE s.id=$1", id).Scan(
		&r.Profile, &r.Identity, &r.Issuer, &r.Subject, &r.Mode, &r.Policy, &r.State,
		&r.Reader.ID, &r.Reader.WorkerID, &r.Reader.Address, &r.Reader.Until, &r.Worker.WorkerID, &r.Worker.Address, &r.Finished)
	if errors.Is(err, sql.ErrNoRows) {
		return session.Route{}, session.ErrNotFound
	}
	return r, err
}
