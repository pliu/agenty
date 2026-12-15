package postgres

import (
	"context"
	"testing"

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
			if err := svc.Transition(ctx, s.ReconcileState, session.StateRecovering, "Worker interrupted", "old-pod", session.Observation{}); err != nil {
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
