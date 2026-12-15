package controller

import (
	"context"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func TestReadyCrashesDoNotConsumeStartupBudget(t *testing.T) {
	st := &record{current: session.ReconcileState{ID: "worker", Mode: session.ModeInteractive, State: session.StateStarting, DesiredState: session.DesiredRunning, Run: session.Run{ID: "0", Status: session.RunStarting}}}
	svc := session.NewLifecycle(st)
	for i := 0; i < 5; i++ {
		if i < 4 {
			if err := svc.Observe(t.Context(), st.current, session.StateReady, "", "worker", "ip", session.Observation{}); err != nil {
				t.Fatal(err)
			}
			st.current.Run.ReadyAt = time.Now().Add(-10 * time.Second).Format(time.RFC3339Nano)
		}
		if err := svc.Interrupt(t.Context(), st.current, "worker", session.Observation{}, time.Now()); err != nil {
			t.Fatal(err)
		}
		if st.current.State != session.StateRecovering {
			t.Fatal("premature end of recovery")
		}
		if err := svc.Restart(t.Context(), st.current); err != nil {
			t.Fatal(err)
		}
	}
}

type laggingInformer struct {
	memoryRuntime
	live *runtime.Worker
}

func (rt *laggingInformer) Refresh(context.Context, runtime.WorkerRef) (*runtime.Worker, error) {
	return rt.live, nil
}

func TestStaleInformerCannotRestoreAddress(t *testing.T) {
	s := session.ReconcileState{ID: "s", Mode: session.ModeInteractive, State: session.StateReady, DesiredState: session.DesiredRunning, Run: session.Run{ID: "r", Status: session.RunRunning, WorkerID: "uid", Address: "old:8080"}}
	st := &record{current: s}
	rt := &laggingInformer{live: &runtime.Worker{ID: "uid", State: runtime.Starting, UnreadySince: time.Now()}}
	rt.worker = &runtime.Worker{ID: "uid", State: runtime.Ready, Address: "old:8080"}
	r := Reconciler{Sessions: session.NewLifecycle(st), Runtime: rt, Check: testOwnership}
	for _, live := range []bool{true, false, false} {
		if _, err := r.Step(t.Context(), st.current, live); err != nil {
			t.Fatal(err)
		}
		if st.current.Run.Address != "" {
			t.Fatalf("stale address restored: %s", st.current.Run.Address)
		}
	}
}

func TestRecoverReceiptFromCurrentWorker(t *testing.T) {
	s := session.ReconcileState{ID: "s", Mode: session.ModeOneShot, State: session.StateReady, DesiredState: session.DesiredRunning, Run: session.Run{ID: "r", Status: session.RunDispatching, Pending: "task", WorkerID: "uid", Address: "old:8080"}}
	st := &record{current: s}
	rt := &memoryRuntime{worker: &runtime.Worker{ID: "uid", Outcome: session.RunCompleted, ExitRecorded: true, AdmittedTurnID: 73, FinalTurnID: 73, Exited: true, State: runtime.Failed}}
	r := Reconciler{Sessions: session.NewLifecycle(st), Runtime: rt, Check: testOwnership}
	for range 3 {
		if err := r.Reconcile(t.Context(), st.current); err != nil {
			t.Fatal(err)
		}
	}
	if st.current.Run.TurnID != 73 || st.current.Run.Status != session.RunCompleted {
		t.Fatal(st.current)
	}
}

func TestCrashBudgetIgnoresStartupDuration(t *testing.T) {
	for _, age := range []time.Duration{time.Second, 2 * time.Minute} {
		st := &record{current: session.ReconcileState{ID: "s", Mode: session.ModeInteractive, State: session.StateStarting, DesiredState: session.DesiredRunning, Run: session.Run{ID: "run"}}}
		rt := &memoryRuntime{}
		r := Reconciler{Sessions: session.NewLifecycle(st), Runtime: rt, Check: testOwnership}
		for i := 1; i <= 5; i++ {
			st.current.Run.StartedAt = time.Now().Add(-age).Format(time.RFC3339Nano)
			rt.worker = &runtime.Worker{ID: "uid", State: runtime.Failed, Outcome: session.RunInterrupted, Exited: true}
			if err := r.Reconcile(t.Context(), st.current); err != nil {
				t.Fatal(err)
			}
			if i < 5 && st.current.State != session.StateRecovering {
				t.Fatal(st.current)
			}
			st.current.Run.FinishedAt = time.Now().Add(-70 * time.Second).Format(time.RFC3339Nano)
			rt.worker = nil
			if err := r.Reconcile(t.Context(), st.current); err != nil {
				t.Fatal(err)
			}
		}
		if st.current.State != session.StateStopped || st.current.Reason == "" || st.current.Run.Status != session.RunStartupFailed {
			t.Fatal(st.current)
		}
	}
}

func TestWatermarkIsNotReceipt(t *testing.T) {
	s := session.ReconcileState{Mode: session.ModeOneShot, Run: session.Run{WorkerID: "w"}}
	recordExit(&s, &runtime.Worker{ID: "w", FinalTurnID: 55})
	recordExit(&s, &runtime.Worker{ID: "different", AdmittedTurnID: 78})
	if s.Run.TurnID != 0 {
		t.Fatal("used previous or unrelated turn")
	}
}

func TestDeadlinesAndStopAccounting(t *testing.T) {
	s := session.ReconcileState{ID: "s", Mode: session.ModeInteractive, State: session.StateStarting, Run: session.Run{ID: "r", WorkerID: "pod", StartedAt: time.Now().Format(time.RFC3339Nano)}}
	st := &record{current: s}
	rt := &memoryRuntime{worker: &runtime.Worker{ID: "pod", State: runtime.Starting}}
	r := Reconciler{Sessions: session.NewLifecycle(st), Runtime: rt, Check: testOwnership}
	delay, err := r.Step(t.Context(), s, false)
	if err != nil || delay < 2*time.Minute || delay > 3*time.Minute {
		t.Fatal(delay, err)
	}
	s.State = session.StateStopping
	s.Run.Status = session.RunCancelled
	s.Run.ReadyAt = s.Run.StartedAt
	st.current = s
	rt.worker = nil
	if err := r.Reconcile(t.Context(), s); err != nil || !st.observation.MissingEvidence {
		t.Fatal(st.current, err)
	}
}

func TestPermanentStartupFailureRetiresWorker(t *testing.T) {
	s := session.ReconcileState{Mode: session.ModeInteractive, State: session.StateStarting, DesiredState: session.DesiredRunning}
	w := runtime.Worker{Outcome: session.RunStartupFailed, Exited: true, State: runtime.Failed}
	d := decideActive(s, w, time.Now(), time.Minute)
	if d.action != retireWorker || d.outcome != session.RunStartupFailed {
		t.Fatal(d)
	}
}
