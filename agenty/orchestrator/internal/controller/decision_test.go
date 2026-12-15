package controller

import (
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func TestEvictedOneShotIsInterrupted(t *testing.T) {
	s := session.ReconcileState{Mode: session.ModeOneShot, State: session.StateReady}
	w := runtime.Worker{State: runtime.Failed, Exited: true}
	if d := decideActive(s, w, time.Now(), 0); d.action != retireWorker || d.outcome != session.RunInterrupted {
		t.Fatal(d)
	}
	w.Outcome = session.RunCompleted
	if d := decideActive(s, w, time.Now(), 0); d.outcome != session.RunCompleted {
		t.Fatal(d)
	}
}

func TestTeardownRequiresVerifiedIdentity(t *testing.T) {
	s := session.ReconcileState{State: session.StateDeleting, ResourceKey: "key", Run: session.Run{WorkerID: "bound"}}
	for _, tc := range []struct {
		identity identity
		want     action
	}{
		{current, stopPod}, {absent, deleteVolume}, {foreign, deleteVolume}, {mismatch, transition}, {otherRun, transition},
	} {
		d := decide(s, observation{identity: tc.identity, worker: runtime.Worker{ID: "bound"}}, time.Time{}, 0)
		if d.action != tc.want || d.action == stopPod && d.uid != "bound" {
			t.Fatal(tc, d)
		}
		if d.action == transition {
			if d.state != session.StateDeleting || d.reason == "" {
				t.Fatal(d)
			}
			blocked := s
			blocked.Reason = d.reason
			if retry := decide(blocked, observation{identity: tc.identity}, time.Time{}, 0); retry.action != noChange {
				t.Fatal(retry)
			}
		}
	}
}

func TestDecisionsUseObservationTime(t *testing.T) {
	now := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	s := session.ReconcileState{State: session.StateStarting, Run: session.Run{StartedAt: now.Format(time.RFC3339Nano)}}
	if d := decide(s, observation{}, now, time.Minute); d.action != provision {
		t.Fatal(d)
	}
	if d := decide(s, observation{}, now.Add(time.Minute), time.Minute); d.action != transition || d.evidence.Failure != session.Timeout {
		t.Fatal(d)
	}
	s.State = session.StateRecovering
	s.RestartCount = 2
	s.Run.FinishedAt = s.Run.StartedAt
	if d := decide(s, observation{}, now, 0); d.action != noChange || d.recheck != 2*time.Second {
		t.Fatal(d)
	}
	if d := decide(s, observation{}, now.Add(2*time.Second), 0); d.action != restart {
		t.Fatal(d)
	}
}
