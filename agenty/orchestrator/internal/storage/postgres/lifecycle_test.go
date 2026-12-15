package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/testdb"
)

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
	if err := s.Transition(ctx, sess.ReconcileState, session.StateReady, "", "pod-uid", session.Observation{}); err != nil {
		t.Fatal(err)
	}
	actual, err := s.Get(ctx, sess.ID)
	if err != nil || actual.State != session.StateStopping {
		t.Fatalf("stale update resurrected a stopping session: %+v, %v", actual, err)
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
			if err := svc.Interrupt(ctx, s.ReconcileState, "old-pod", session.Observation{}, time.Now()); err != nil {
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
				if err := svc.Restart(ctx, interrupted.ReconcileState); err != nil {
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

func TestDeletedSessionRetainsFinishedWorkerProofs(t *testing.T) {
	ctx := t.Context()
	svc, _ := testSessions(t, testdb.URL(t))
	first, err := svc.Create(ctx, session.Options{Provider: "codex"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.Transition(ctx, first.ReconcileState, session.StateStopped, "", "first-uid", session.Observation{}); err != nil {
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
	if err = svc.Remove(ctx, deleting.ReconcileState); err != nil {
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

func TestLifecycleProjectionPreservesIndependentWrites(t *testing.T) {
	ctx := t.Context()
	svc, db := testSessions(t, testdb.URL(t))
	item, err := svc.Create(ctx, session.Options{Provider: "codex", Model: "model", Mode: session.ModeInteractive}, "")
	if err != nil {
		t.Fatal(err)
	}
	state := item.ReconcileState
	state.VolumeID = "volume"
	state.Run.WorkerID = "worker"
	state.Run.ReadyAt = "2026-01-01T01:02:03Z"
	state.Run.Address = "worker:8080"
	state.Run.Status = session.RunRunning
	state.State = session.StateReady
	if ok, err := db.CompareAndSwap(ctx, session.Session{ReconcileState: state}); err != nil || !ok {
		t.Fatal(ok, err)
	}
	state.Revision++
	// Interleave independent writes after the controller took its snapshot.
	if _, err = db.UpdateTitle(ctx, item.ID, "edited", false); err != nil {
		t.Fatal(err)
	}
	amount := int64(125000000)
	if ok, err := db.AdvanceReport(ctx, item.ID, state.Run.ID, "worker", 7, session.CostUpdate{NanoUSD: &amount, Partial: true}); err != nil || !ok {
		t.Fatal(ok, err)
	}
	state.Run.Finish(session.RunInterrupted)
	state.Run.ExitRecorded = true
	state.State, state.DesiredState = session.StateStopped, session.DesiredStopped
	state.Reason = "stopped"
	state.RestartCount, state.StartupFailures = 3, 2
	state.RecoveryStarted = "2026-01-01T00:00:00Z"
	reader := session.Reader{ID: "reader", WorkerID: "reader-pod", Address: "reader:8080", Until: "2026-01-01T01:03:00Z"}
	if err = svc.PublishReader(ctx, state, reader); err != nil {
		t.Fatal(err)
	}
	state.Reader = reader
	state.Revision++
	actual, err := svc.GetForReconcile(ctx, item.ID)
	if err != nil || actual != state {
		t.Fatalf("got %+v, want %+v (%v)", actual, state, err)
	}
	got, err := svc.Get(ctx, item.ID)
	if err != nil || got.Title != "edited" || !got.CostPartial || got.EstimatedCostUSD == nil || *got.EstimatedCostUSD != 0.125 {
		t.Fatal(got, err)
	}
}
