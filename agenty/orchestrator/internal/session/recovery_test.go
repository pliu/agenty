package session

import (
	"testing"
	"time"
)

func TestRecoveryUsesObservationTime(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for age, want := range map[time.Duration]time.Duration{time.Minute: 0, time.Minute - time.Nanosecond: 4 * time.Second} {
		state := ReconcileState{RestartCount: 2, Run: Run{ID: "r", ReadyAt: at.Add(-age).Format(time.RFC3339Nano)}}
		next := state.interrupted(at)
		if next.Run.FinishedAt != at.Format(time.RFC3339Nano) || next.RestartDelay(at) != want {
			t.Fatal(next)
		}
	}
}
