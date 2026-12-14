package postgres

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/pricing"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
)

func testSessions(t *testing.T, dsn string) (*testdb.Services, *Store) {
	t.Helper()
	db, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return testdb.Both(db, db), db
}

func TestSessionCreationIsIdempotentAcrossRestart(t *testing.T) {
	ctx := context.Background()
	dsn := testdb.URL(t)
	s, db := testSessions(t, dsn)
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
	s, _ = testSessions(t, dsn)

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
	s, _ := testSessions(t, testdb.URL(t))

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

func TestConcurrentSubmissionsAndStop(t *testing.T) {
	ctx := context.Background()
	s, _ := testSessions(t, testdb.URL(t))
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
			dsn := testdb.URL(t)
			svc, db := testSessions(t, dsn)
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
			svc, _ = testSessions(t, dsn)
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
			dsn := testdb.URL(t)
			svc, db := testSessions(t, dsn)
			s, err := svc.Create(ctx, session.Options{Provider: provider, Mode: session.ModeInteractive, Binding: session.Binding{Issuer: "test", Subject: "owner"}}, "")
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
				cost := pricing.EstimateCost(provider, &amount, map[string]map[string]int64{"gpt-6.2-sol": {"input": inputs}})
				ok, err := db.AdvanceReport(ctx, s.ID, s.Run.ID, s.Run.WorkerID, turn, cost)
				if err != nil || ok != fresh {
					t.Fatalf("report accepted=%t, error=%v", ok, err)
				}
			}
			check := func(usd float64, partial bool) {
				t.Helper()
				items, err := svc.ListOwned(ctx, s.Issuer, s.Subject)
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
			svc, db = testSessions(t, dsn)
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

func TestZeroThenMissingUsageSurvivesStop(t *testing.T) {
	ctx := t.Context()
	svc, db := testSessions(t, testdb.URL(t))
	s, err := svc.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.Transition(ctx, s, session.StateReady, "", "pod"); err != nil {
		t.Fatal(err)
	}
	for i, counts := range []map[string]map[string]int64{
		{"gpt-6.2-sol": {"input": 0, "output": 0}}, nil, {"gpt-6.2-sol": {"input": 1}},
	} {
		ok, err := db.AdvanceReport(ctx, s.ID, s.Run.ID, "pod", int64(i+1), pricing.EstimateCost("codex", nil, counts))
		if !ok || err != nil {
			t.Fatal(ok, err)
		}
		if i == 2 {
			if _, err = svc.Stop(ctx, s.ID); err != nil {
				t.Fatal(err)
			}
		}
		summary, err := svc.Summary(ctx, s.ID)
		want := []float64{0, 0, .000002}[i]
		if err != nil || summary.EstimatedCostUSD == nil || *summary.EstimatedCostUSD != want || summary.CostPartial != (i > 0) {
			t.Fatal(summary, err)
		}
	}
}

func TestClaudeCostResetKeepsBalanceAndCountsSubsequentDeltas(t *testing.T) {
	ctx := t.Context()
	svc, db := testSessions(t, testdb.URL(t))
	s, err := svc.Create(ctx, session.Options{Provider: "claude", Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.Transition(ctx, s, session.StateReady, "", "pod"); err != nil {
		t.Fatal(err)
	}
	for i, tc := range []struct {
		reading, want float64
		partial       bool
	}{
		{1, 1, false}, {0.2, 1, true}, {0.3, 1.1, true}, {1.4, 2.2, true},
	} {
		cost := pricing.EstimateCost("claude", &tc.reading, nil)
		if ok, err := db.AdvanceReport(ctx, s.ID, s.Run.ID, "pod", int64(i+1), cost); err != nil || !ok {
			t.Fatal(ok, err)
		}
		item, err := svc.Summary(ctx, s.ID)
		if err != nil || item.EstimatedCostUSD == nil || *item.EstimatedCostUSD != tc.want || item.CostPartial != tc.partial {
			t.Fatal(tc, item, err)
		}
	}
}

func TestCostMarksOnlyMissingReportsAcrossEventGaps(t *testing.T) {
	ctx := t.Context()
	svc, db := testSessions(t, testdb.URL(t))
	s, err := svc.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Transition(ctx, s, session.StateReady, "", "pod"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		turn, previous int64
		partial        bool
	}{{2, 0, false}, {500, 2, false}, {600, 550, true}, {700, 600, true}} {
		value := int64(1)
		ok, err := db.AdvanceReport(ctx, s.ID, s.Run.ID, "pod", tc.turn, session.CostUpdate{NanoUSD: &value, PreviousTurnID: &tc.previous})
		if !ok || err != nil {
			t.Fatal(ok, err)
		}
		v, err := db.Summary(ctx, s.ID)
		if err != nil || v.CostPartial != tc.partial {
			t.Fatal(tc, v, err)
		}
	}
}

func TestWorkerExitDetectsMissingFinalReport(t *testing.T) {
	ctx := t.Context()
	svc, db := testSessions(t, testdb.URL(t))
	for _, last := range []int64{15, 24} {
		s, err := svc.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeInteractive}, "")
		if err != nil {
			t.Fatal(err)
		}
		if err = svc.Transition(ctx, s, session.StateReady, "", "pod"); err != nil {
			t.Fatal(err)
		}
		s, err = svc.Get(ctx, s.ID)
		if err != nil {
			t.Fatal(err)
		}
		value := int64(1000)
		if ok, err := db.AdvanceReport(ctx, s.ID, s.Run.ID, "pod", 15, session.CostUpdate{NanoUSD: &value}); !ok || err != nil {
			t.Fatal(err)
		}
		if err = svc.WithObservation(session.Observation{FinalTurnID: last}).Interrupt(ctx, s, "pod"); err != nil {
			t.Fatal(err)
		}
		v, err := db.Summary(ctx, s.ID)
		if err != nil || v.CostPartial != (last > 15) || v.EstimatedCostUSD == nil {
			t.Fatal(v, err)
		}
	}
}

func TestRenamePreservesAdmissionAndOriginalOptions(t *testing.T) {
	ctx := t.Context()
	svc, db := testSessions(t, testdb.URL(t))
	options := session.Options{Provider: "codex", Title: "first", Mode: session.ModeOneShot}
	s, err := svc.Create(ctx, options, "key")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Submit(ctx, s.ID, "req", "job"); err != nil {
		t.Fatal(err)
	}
	s, err = svc.Get(ctx, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.Observe(ctx, s, session.StateReady, "", "uid", "addr"); err != nil {
		t.Fatal(err)
	}
	s, err = svc.Get(ctx, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	renamed, err := svc.SetTitle(ctx, s.ID, "changed", false)
	if err != nil || renamed.Revision != s.Revision {
		t.Fatal(renamed, err)
	}
	if err = svc.Dispatch(ctx, &s, func(context.Context) (int64, error) { return 43, nil }); err != nil {
		t.Fatal(err)
	}
	actual, err := svc.Get(ctx, s.ID)
	if err != nil || actual.Run.Pending != "" || actual.Run.TurnID != 43 || actual.Title != "changed" || actual.Revision != s.Revision {
		t.Fatal(actual, err)
	}
	if _, err = svc.Create(ctx, options, "key"); err != nil {
		t.Fatal(err)
	}
	options.Title = "changed"
	if _, err = svc.Create(ctx, options, "key"); !errors.Is(err, session.ErrIdempotencyConflict) {
		t.Fatal(err)
	}
	deleted, err := svc.MarkDeleting(ctx, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.Remove(ctx, deleted); err != nil {
		t.Fatal(err)
	}
	scoped, err := db.Fence(ctx, session.Shard(s.ID), func(context.Context, int) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Get(ctx, s.ID); !errors.Is(err, session.ErrNotFound) {
		t.Fatal(err)
	}
	marker, err := scoped.GetForReconcile(ctx, s.ID)
	if err != nil || marker.ResourceKey != s.ResourceKey || marker.State != session.StateCleanup || marker.Run.WorkerID != "uid" {
		t.Fatal(marker, err)
	}
}

func TestRunScopedReportRepairsMissingReceipt(t *testing.T) {
	ctx := t.Context()
	svc, db := testSessions(t, testdb.URL(t))
	s, err := svc.Create(ctx, session.Options{Provider: "codex", Mode: session.ModeOneShot}, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Submit(ctx, s.ID, "key", "task"); err != nil {
		t.Fatal(err)
	}
	s, _ = svc.Get(ctx, s.ID)
	if err = svc.Observe(ctx, s, session.StateReady, "", "uid", "addr"); err != nil {
		t.Fatal(err)
	}
	s, _ = svc.Get(ctx, s.ID)
	if ok, err := db.AdvanceReport(ctx, s.ID, s.Run.ID, "wrong", 100, session.CostUpdate{}); err != nil || ok {
		t.Fatal(ok, err)
	}
	if ok, err := db.AdvanceReport(ctx, s.ID, s.Run.ID, "uid", 42, session.CostUpdate{}); err != nil || !ok {
		t.Fatal(ok, err)
	}
	s, err = svc.Get(ctx, s.ID)
	if err != nil || s.Run.Pending != "" || s.Run.TurnID != 42 {
		t.Fatal(s, err)
	}
	if err = svc.Retire(ctx, s, session.RunCompleted, "", "uid"); err != nil {
		t.Fatal(err)
	}
	actual, err := svc.Get(ctx, s.ID)
	if err != nil || actual.Run.TurnID != 42 || actual.Run.Pending != "" {
		t.Fatal(actual, err)
	}
}

func TestDeletedSessionRetainsFinishedWorkerProofs(t *testing.T) {
	ctx := t.Context()
	svc, _ := testSessions(t, testdb.URL(t))
	first, err := svc.Create(ctx, session.Options{Provider: "codex"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.Transition(ctx, first, session.StateStopped, "", "first-uid"); err != nil {
		t.Fatal(err)
	}
	second, err := svc.Start(ctx, first.ID)
	if err != nil || first.Run.ID == second.Run.ID {
		t.Fatal(second, err)
	}
	deleting, err := svc.MarkDeleting(ctx, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.Remove(ctx, deleting); err != nil {
		t.Fatal(err)
	}
	marker, err := svc.GetForReconcile(ctx, first.ID)
	if err != nil || marker.State != session.StateCleanup {
		t.Fatal(marker, err)
	}
	for _, tt := range []struct {
		run, uid string
		want     bool
	}{
		{first.Run.ID, "first-uid", true}, {first.Run.ID, "wrong", false}, {"unknown", "first-uid", false},
	} {
		ok, err := svc.Obsolete(ctx, marker, tt.run, tt.uid, true)
		if err != nil || ok != tt.want {
			t.Fatalf("%+v: got %t, %v", tt, ok, err)
		}
	}
}
