package controller

import (
	"context"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

type routingConflict struct {
	memoryRuntime
	live             runtime.Worker
	sends, refreshes int
}

func (rt *routingConflict) Refresh(context.Context, runtime.WorkerRef) (*runtime.Worker, error) {
	rt.refreshes++
	return &rt.live, nil
}

func (rt *routingConflict) Send(context.Context, session.Endpoint, string, string) (int64, error) {
	rt.sends++
	return 0, session.ErrEndpointChanged
}

func TestWorkerConflictRevalidatesIdentityBeforeRetry(t *testing.T) {
	for _, tc := range []struct{ uid, address, state string }{
		{"expected", "new", session.StateReady},
		{"expected", "old", session.StateStopping},
		{"different", "new", session.StateStopping},
	} {
		s := session.ReconcileState{ID: "s", Mode: session.ModeOneShot, State: session.StateReady, DesiredState: session.DesiredRunning,
			Run: session.Run{ID: "run", WorkerID: "expected", Address: "old", Status: session.RunQueued, Pending: "task"}}
		st := &record{current: s}
		rt := &routingConflict{live: runtime.Worker{ID: tc.uid, Address: tc.address, State: session.StateReady}}
		rt.worker = &runtime.Worker{ID: "expected", Address: "old", State: session.StateReady}
		r := Reconciler{Check: testOwnership, Runtime: rt, Sessions: session.NewLifecycle(st), Sender: rt}
		if _, err := r.Step(t.Context(), s, false); err != nil {
			t.Fatal(err)
		}
		if rt.sends != 1 || rt.refreshes != 1 || st.current.State != tc.state || st.current.Run.WorkerID != "expected" {
			t.Fatal(rt, st.current)
		}
		if tc.state == session.StateReady && (st.current.Run.Address != "new" || st.current.Run.Pending != "task") {
			t.Fatal(st.current)
		}
	}
}

type acceptingSender struct{ calls int }

func (a *acceptingSender) Send(context.Context, session.Endpoint, string, string) (int64, error) {
	a.calls++
	return 42, nil
}

func TestNextStepSeesAcceptedReceipt(t *testing.T) {
	st := &record{current: session.ReconcileState{ID: "s", Mode: session.ModeOneShot, State: session.StateReady, DesiredState: session.DesiredRunning,
		Run: session.Run{ID: "run", WorkerID: "pod", Address: "address", Status: session.RunQueued, Pending: "task"}}}
	sender := &acceptingSender{}
	rt := &memoryRuntime{worker: &runtime.Worker{ID: "pod", Address: "address", State: runtime.Ready}}
	r := Reconciler{Sessions: session.NewLifecycle(st), Runtime: rt, Sender: sender, Check: testOwnership}
	for range 2 {
		if _, err := r.Step(t.Context(), st.current, false); err != nil {
			t.Fatal(err)
		}
	}
	if sender.calls != 1 || st.current.Run.TurnID != 42 || st.current.Run.Pending != "" || st.current.Run.Status != session.RunRunning {
		t.Fatal(sender.calls, st.current.Run)
	}
}
