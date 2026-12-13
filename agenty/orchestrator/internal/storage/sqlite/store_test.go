package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func testSessions(t *testing.T, path string) (*session.Service, *Store) {
	t.Helper()
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return session.New(db, nil), db
}

func TestSessionCreationIsIdempotentAcrossRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sessions.sqlite3")
	s, db := testSessions(t, path)
	const calls = 6
	type result struct {
		sess session.Session
		err  error
	}
	results := make(chan result, calls)
	var group sync.WaitGroup
	for range calls {
		group.Go(func() {
			sess, err := s.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeInteractive}, "duplicate")
			results <- result{sess, err}
		})
	}
	group.Wait()
	close(results)

	var id string
	for item := range results {
		if item.err != nil {
			t.Fatal(item.err)
		}
		if id != "" && id != item.sess.ID {
			t.Fatalf("duplicate request created a second session: %s", item.sess.ID)
		}
		id = item.sess.ID
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	s, _ = testSessions(t, path)

	sess, err := s.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeInteractive}, "duplicate")
	if err != nil || sess.ID != id {
		t.Fatalf("session was not restored: %+v, %v", sess, err)
	}
	if _, err := s.Create(ctx, session.Options{Provider: "claude", Mode: session.ModeInteractive}, "duplicate"); !errors.Is(err, session.ErrIdempotencyConflict) {
		t.Fatalf("expected an idempotency conflict, got %v", err)
	}
}

func TestStopWinsOverStalePodUpdate(t *testing.T) {
	ctx := context.Background()
	s, _ := testSessions(t, filepath.Join(t.TempDir(), "sessions.sqlite3"))

	sess, err := s.Create(ctx, session.Options{Provider: "claude", Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Stop(ctx, sess.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.Transition(ctx, sess, session.StateReady, "", "pod-uid"); err != nil {
		t.Fatal(err)
	}
	actual, err := s.Get(ctx, sess.ID)
	if err != nil || actual.State != session.StateStopping {
		t.Fatalf("stale update resurrected a stopping session: %+v, %v", actual, err)
	}
}

func TestLegacySessionCanStartAgain(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sessions.sqlite3")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
		CREATE TABLE sessions (
			id TEXT PRIMARY KEY,
			idempotency_key TEXT UNIQUE,
			provider TEXT NOT NULL,
			model TEXT NOT NULL,
			state TEXT NOT NULL,
			reason TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			pod_uid TEXT NOT NULL DEFAULT ''
		);
		INSERT INTO sessions (id, provider, model, state, created_at, pod_uid)
		VALUES ('old', 'claude', '', 'stopped', '2026-01-01T00:00:00Z', 'old-pod'),
            ('live', 'codex', '', 'ready', '2026-01-01T00:00:00Z', 'live-pod');
	`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	s, _ := testSessions(t, path)
	live, err := s.Get(ctx, "live")
	if err != nil || live.DesiredState != session.DesiredRunning || live.State != session.StateReady || live.Run.WorkerID != "live-pod" {
		t.Fatal(live, err)
	}
	old, err := s.Get(ctx, "old")
	if err != nil || old.DesiredState != session.DesiredStopped {
		t.Fatal(old, err)
	}
	sess, err := s.Start(ctx, "old")
	if err != nil || sess.Mode != session.ModeInteractive || sess.State != session.StateStarting ||
		sess.Run.WorkerID != "" || sess.Run.StartedAt == "" || sess.Run.StartedAt == sess.CreatedAt {
		t.Fatalf("legacy session did not get a fresh start: %+v, %v", sess, err)
	}
}
func TestConcurrentSubmissionsAndStop(t *testing.T) {
	ctx := context.Background()
	s, _ := testSessions(t, filepath.Join(t.TempDir(), "sessions.sqlite3"))
	sess, err := s.Create(ctx, session.Options{Provider: "claude", Mode: session.ModeOneShot, Policy: session.PolicyAsk}, "")
	if err != nil {
		t.Fatal(err)
	}
	var group sync.WaitGroup
	for range 10 {
		group.Go(func() {
			if _, err := s.Submit(ctx, sess.ID, "same", "task"); err != nil {
				t.Error(err)
			}
		})
	}
	group.Wait()
	if runs, err := s.Runs(ctx, sess.ID); err != nil || len(runs) != 1 {
		t.Fatal("duplicate run")
	}
	if _, err := s.Submit(ctx, sess.ID, "next", "task"); !errors.Is(err, session.ErrBusy) {
		t.Fatal(err)
	}
	cancelled, err := s.Stop(ctx, sess.ID)
	if err != nil || cancelled.Run.Status != "cancelled" || cancelled.Run.Pending != "" || cancelled.Policy != session.PolicyAsk {
		t.Fatalf("stop: %+v %v", cancelled, err)
	}
}

func TestRecoverySurvivesCoordinatorRestartAndHonorsUserIntent(t *testing.T) {
	for _, action := range []string{"resume", "stop", "delete"} {
		t.Run(action, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "sessions.db")
			svc, db := testSessions(t, path)
			s, err := svc.Create(ctx, session.Options{Mode: session.ModeInteractive, Provider: "claude"}, "")
			if err != nil {
				t.Fatal(err)
			}
			s.VolumeID = "workspace"
			if err := svc.Transition(ctx, s, session.StateRecovering, "Worker interrupted", "old-pod"); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			svc, _ = testSessions(t, path)
			interrupted, err := svc.Get(ctx, s.ID)
			if err != nil || interrupted.RestartCount != 1 || interrupted.Run.Status != "interrupted" || interrupted.Run.FinishedAt == "" || interrupted.DesiredState != session.DesiredRunning {
				t.Fatal(interrupted, err)
			}
			expected, desired := session.StateStarting, session.DesiredRunning
			switch action {
			case "stop":
				_, err = svc.Stop(ctx, s.ID)
				expected, desired = session.StateStopping, session.DesiredStopped
			case "delete":
				_, err = svc.MarkDeleting(ctx, s.ID)
				expected, desired = session.StateDeleting, session.DesiredDeleted
			}
			if err != nil {
				t.Fatal(err)
			}
			// Even two stale observations may create at most one replacement.
			for range 2 {
				if err := svc.Restart(ctx, interrupted); err != nil {
					t.Fatal(err)
				}
			}
			current, err := svc.Get(ctx, s.ID)
			if err != nil || current.State != expected || current.DesiredState != desired || current.VolumeID != "workspace" {
				t.Fatal(current, err)
			}
			runs, err := svc.Runs(ctx, s.ID)
			if err != nil {
				t.Fatal(err)
			}
			if action == "resume" {
				if len(runs) != 2 || runs[1].ID != s.Run.ID || runs[1].Status != "interrupted" || current.Run.ID == s.Run.ID || current.Run.WorkerID != "" {
					t.Fatal(runs)
				}
			} else if len(runs) != 1 || runs[0].Status != "interrupted" {
				t.Fatal(runs)
			}
		})
	}
}

func TestSessionCostSurvivesReplacementAndRestart(t *testing.T) {
	ctx := t.Context()
	for _, provider := range []string{"claude", "codex"} {
		t.Run(provider, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "sessions.db")
			svc, db := testSessions(t, path)
			s, err := svc.Create(ctx, session.Options{Provider: provider, Mode: session.ModeInteractive}, "")
			if err != nil {
				t.Fatal(err)
			}
			refresh := func() {
				t.Helper()
				s, err = svc.Get(ctx, s.ID)
				if err != nil {
					t.Fatal(err)
				}
			}
			change := func(state, uid string) {
				t.Helper()
				if err := svc.Transition(ctx, s, state, "", uid); err != nil {
					t.Fatal(err)
				}
				refresh()
			}
			report := func(turn int64, amount float64, inputs int64, fresh bool) {
				t.Helper()
				cost := session.EstimateCost(provider, &amount, map[string]map[string]int64{"gpt-6.2-sol": {"input": inputs}})
				ok, err := db.AdvanceReport(ctx, s.ID, s.Run.ID, s.Run.WorkerID, turn, cost)
				if err != nil || ok != fresh {
					t.Fatalf("report accepted=%t, error=%v", ok, err)
				}
			}
			check := func(usd float64, partial bool) {
				t.Helper()
				items, err := svc.List(ctx)
				if err != nil || len(items) != 1 || items[0].EstimatedCostUSD == nil || *items[0].EstimatedCostUSD != usd || items[0].CostPartial != partial {
					t.Fatalf("want %v, partial=%t, got %+v %v", usd, partial, items, err)
				}
			}
			change(session.StateReady, "pod1")
			report(1, 0.1, 50000, true)
			report(2, 0.15, 25000, true)
			report(2, 0.15, 25000, false)
			// A lifecycle update from the pre-report snapshot must preserve cost.
			change(session.StateStopping, "pod1")
			change(session.StateStopped, "")
			check(0.15, false)
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			svc, db = testSessions(t, path)
			refresh()
			check(0.15, false)
			report(2, 0.15, 25000, false)
			previous := s.Run
			if s, err = svc.Start(ctx, s.ID); err != nil {
				t.Fatal(err)
			}
			change(session.StateReady, "pod2")
			if ok, err := db.AdvanceReport(ctx, s.ID, previous.ID, "pod1", 3, session.CostUpdate{}); err != nil || ok {
				t.Fatal("stale pod", ok, err)
			}
			report(4, 0.25, 50000, true)
			check(0.25, false)
			if ok, err := db.AdvanceReport(ctx, s.ID, s.Run.ID, "pod2", 5, session.CostUpdate{Partial: true}); err != nil || !ok {
				t.Fatal(ok, err)
			}
			check(0.25, true)
			report(6, 0.3, 25000, true)
			check(0.3, provider == "codex")
		})
	}
}
