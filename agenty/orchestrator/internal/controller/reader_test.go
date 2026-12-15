package controller

import (
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func TestReadOnlyHistoryPreemptedByNewRun(t *testing.T) {
	st := &record{current: session.ReconcileState{ID: "s", State: session.StateStopped, VolumeID: "saved", Run: session.Run{ID: "last", TurnID: 44}, Reader: session.Reader{ID: "view", Until: time.Now().Add(time.Minute).Format(time.RFC3339Nano)}}}
	rt := &memoryRuntime{}
	r := Reconciler{Sessions: session.NewLifecycle(st), Runtime: rt, Check: testOwnership}
	step := func() {
		t.Helper()
		if err := r.Reconcile(t.Context(), st.current); err != nil {
			t.Fatal(err)
		}
	}
	step()
	if st.current.Reader.WorkerID != "instance" || st.current.Run.ID != "last" || st.current.Run.TurnID != 44 {
		t.Fatal(st.current)
	}
	st.current.State = session.StateStarting
	st.current.Run = session.Run{ID: "new"}
	step()
	step()
	if rt.worker != nil || st.current.Reader.ID != "" || st.current.Run.ID != "new" {
		t.Fatal(st.current)
	}
}

func TestReaderConflictRetainsUID(t *testing.T) {
	s := session.ReconcileState{State: session.StateStopped, Reader: session.Reader{ID: "reader", WorkerID: "bound", Address: "old"}}
	obs := observation{identity: mismatch}
	d := decide(s, obs, time.Time{}, 0)
	if d.action != publishReader || d.reader.WorkerID != "bound" || d.reader.Address != "" {
		t.Fatal(d)
	}
	s.Reader = d.reader
	if d = decide(s, obs, time.Time{}, 0); d.action != blockedReader {
		t.Fatal(d)
	}
}
