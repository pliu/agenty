package session

import "testing"

func TestReportAuthorizationAndRepair(t *testing.T) {
	original := ReportState{RunID: "run", WorkerID: "pod", Mode: ModeOneShot, Pending: true, Status: RunDispatching, Reported: 2, LastReported: 2}
	amount := int64(7)
	cost := CostUpdate{NanoUSD: &amount}
	for _, tc := range []struct {
		run, uid string
		turn     int64
	}{
		{"old", "pod", 3}, {"run", "old", 3}, {"run", "pod", 1}, {"run", "pod", 2},
	} {
		s := original
		if s.Accept(tc.run, tc.uid, tc.turn, cost) || s != original {
			t.Fatal(tc, s)
		}
	}
	s := original
	if !s.Accept("run", "pod", 3, cost) || s.Pending || s.TurnID != 3 || s.Status != RunRunning || s.Reported != 3 || s.LastReported != 3 || *s.Balance.NanoUSD != 7 {
		t.Fatal(s)
	}
	if s.Accept("run", "pod", 3, cost) || *s.Balance.NanoUSD != 7 {
		t.Fatal("duplicate charged twice")
	}
	s = original
	s.Finished = true
	s.Status = RunCancelled
	if !s.Accept("run", "pod", 3, cost) || s.Status != RunCancelled {
		t.Fatal("late report reopened a finished run")
	}
}
