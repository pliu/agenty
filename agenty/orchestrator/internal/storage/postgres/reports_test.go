package postgres

import (
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/pricing"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
)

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
				if err := svc.Transition(ctx, s.ReconcileState, state, "", uid, session.Observation{}); err != nil {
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
	if err = svc.Transition(ctx, s.ReconcileState, session.StateReady, "", "pod", session.Observation{}); err != nil {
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
	if err = svc.Transition(ctx, s.ReconcileState, session.StateReady, "", "pod", session.Observation{}); err != nil {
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
	if err := svc.Transition(ctx, s.ReconcileState, session.StateReady, "", "pod", session.Observation{}); err != nil {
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
		if err = svc.Transition(ctx, s.ReconcileState, session.StateReady, "", "pod", session.Observation{}); err != nil {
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
		if err = svc.Interrupt(ctx, s.ReconcileState, "pod", session.Observation{FinalTurnID: last}, time.Now()); err != nil {
			t.Fatal(err)
		}
		v, err := db.Summary(ctx, s.ID)
		if err != nil || v.CostPartial != (last > 15) || v.EstimatedCostUSD == nil {
			t.Fatal(v, err)
		}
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
	if err = svc.Observe(ctx, s.ReconcileState, session.StateReady, "", "uid", "addr", session.Observation{}); err != nil {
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
	if err = svc.Retire(ctx, s.ReconcileState, session.RunCompleted, "", "uid", session.Observation{}); err != nil {
		t.Fatal(err)
	}
	actual, err := svc.Get(ctx, s.ID)
	if err != nil || actual.Run.TurnID != 42 || actual.Run.Pending != "" {
		t.Fatal(actual, err)
	}
}
