package controller

import (
	"context"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

type record struct {
	session.LifecycleStore
	current session.ReconcileState
}

func (m *record) SaveObservation(_ context.Context, next session.ReconcileState) (bool, error) {
	if next.Revision != m.current.Revision {
		return false, nil
	}
	next.Revision++
	m.current = next
	return true, nil
}

type memoryRuntime struct {
	worker *runtime.Worker
	volume string
	starts int
}

func (m *memoryRuntime) Observe(context.Context, runtime.WorkerRef) (*runtime.Worker, error) {
	return m.worker, nil
}

func (m *memoryRuntime) Refresh(context.Context, runtime.WorkerRef) (*runtime.Worker, error) {
	return m.worker, nil
}

func (m *memoryRuntime) EnsureVolume(context.Context, runtime.VolumeRef) (string, error) {
	m.volume = "saved"
	return m.volume, nil
}

func (m *memoryRuntime) Ensure(context.Context, runtime.WorkerSpec) (*runtime.Worker, error) {
	m.starts++
	m.worker = &runtime.Worker{ID: "instance", State: session.StateReady}
	return m.worker, nil
}

func (m *memoryRuntime) Stop(context.Context, string, string) error {
	m.worker = nil
	return nil
}

func (m *memoryRuntime) DeleteState(context.Context, runtime.VolumeRef) (bool, error) {
	m.volume = ""
	return true, nil
}

func TestCompletedOneShotRetainsVolume(t *testing.T) {
	store := &record{current: session.ReconcileState{ID: "s", Mode: session.ModeOneShot, State: session.StateStarting, Run: session.Run{ID: "run"}}}
	workers := &memoryRuntime{}
	r := Reconciler{Check: testOwnership, Sessions: session.NewLifecycle(store), Runtime: workers}
	reconcile := func() {
		t.Helper()
		if _, err := r.Step(t.Context(), store.current, false); err != nil {
			t.Fatal(err)
		}
	}
	reconcile()
	if store.current.State != session.StateReady || store.current.VolumeID != "saved" {
		t.Fatal(store.current)
	}
	workers.worker.Outcome = "completed"
	reconcile()
	reconcile()
	reconcile()
	if store.current.State != session.StateStopped || store.current.Run.Status != "completed" ||
		workers.worker != nil || workers.volume != "saved" || workers.starts != 1 {
		t.Fatal(store.current, workers)
	}
}

func TestLostWorkerNeverReplaysPrompt(t *testing.T) {
	for _, mode := range []string{session.ModeOneShot, session.ModeInteractive} {
		store := &record{current: session.ReconcileState{ID: "s", Mode: mode, State: session.StateReady,
			DesiredState: session.DesiredRunning, VolumeID: "saved",
			Run: session.Run{ID: "run", WorkerID: "lost", Pending: "task"}}}
		workers := &memoryRuntime{volume: "saved"}
		r := Reconciler{Check: testOwnership, Sessions: session.NewLifecycle(store), Runtime: workers}
		for range 4 {
			if _, err := r.Step(t.Context(), store.current, false); err != nil {
				t.Fatal(err)
			}
		}
		s := store.current
		if s.Run.Pending != "" || s.VolumeID != "saved" {
			t.Fatal(s)
		}
		if mode == session.ModeOneShot {
			if s.State != session.StateStopped || s.DesiredState != session.DesiredStopped || s.Run.Status != "interrupted" || workers.starts != 0 {
				t.Fatal(s, workers)
			}
		} else if s.State != session.StateReady || s.DesiredState != session.DesiredRunning || s.Run.ID == "run" || workers.starts != 1 {
			t.Fatal(s, workers)
		}
	}
}

func TestRecoveryWaitsForPodAndBacksOffRepeatedFailures(t *testing.T) {
	store := &record{current: session.ReconcileState{ID: "s", Mode: session.ModeInteractive, State: session.StateReady,
		DesiredState: session.DesiredRunning, VolumeID: "saved", Run: session.Run{ID: "old", WorkerID: "dying"}}}
	workers := &memoryRuntime{worker: &runtime.Worker{ID: "dying", Deleting: true}}
	r := Reconciler{Check: testOwnership, Sessions: session.NewLifecycle(store), Runtime: workers}
	reconcile := func() {
		t.Helper()
		if _, err := r.Step(t.Context(), store.current, false); err != nil {
			t.Fatal(err)
		}
	}
	reconcile()
	reconcile()
	if store.current.State != session.StateRecovering || store.current.Run.Status != "interrupted" || workers.worker == nil || workers.starts != 0 {
		t.Fatal(store.current, workers)
	}
	workers.worker = nil
	reconcile()
	reconcile()
	if store.current.State != session.StateReady || workers.starts != 1 {
		t.Fatal(store.current)
	}
	workers.worker.Exited = true
	reconcile()
	reconcile()
	reconcile()
	if store.current.State != session.StateRecovering || workers.worker != nil || workers.starts != 1 || store.current.RestartDelay(time.Now()) <= 0 {
		t.Fatal(store.current, workers)
	}
	store.current.Run.FinishedAt = time.Now().Add(-time.Minute).Format(time.RFC3339Nano)
	reconcile()
	reconcile()
	if store.current.State != session.StateReady || workers.starts != 2 {
		t.Fatal(store.current)
	}
}

func TestLateStartupCleansUpWithoutAdoptingReadyWorker(t *testing.T) {
	s := session.ReconcileState{ID: "s", Mode: session.ModeInteractive, State: session.StateStarting, DesiredState: session.DesiredRunning,
		Run: session.Run{ID: "run", WorkerID: "pod", StartedAt: time.Now().Add(-5 * time.Minute).Format(time.RFC3339Nano)}}
	st := &record{current: s}
	rt := &memoryRuntime{worker: &runtime.Worker{ID: "pod", State: session.StateStarting}, volume: "state"}
	r := Reconciler{Check: testOwnership, Runtime: rt, Sessions: session.NewLifecycle(st)}
	if _, err := r.Step(t.Context(), s, false); err != nil {
		t.Fatal(err)
	}
	rt.worker.State = session.StateReady
	for range 2 {
		if _, err := r.Step(t.Context(), st.current, false); err != nil {
			t.Fatal(err)
		}
	}
	if rt.worker != nil || rt.volume != "state" || st.current.State != session.StateStopped || st.current.Run.Status != session.RunFailed || st.current.Reason == "" {
		t.Fatal(st.current, rt)
	}
}

func TestUnreadyInteractiveWorkerRecovers(t *testing.T) {
	s := session.ReconcileState{ID: "s", Mode: session.ModeInteractive, State: session.StateReady, DesiredState: session.DesiredRunning,
		Run: session.Run{ID: "run", WorkerID: "pod", Address: "addr", Status: session.RunRunning}}
	st := &record{current: s}
	rt := &memoryRuntime{worker: &runtime.Worker{ID: "pod", State: session.StateStarting, UnreadySince: time.Now().Add(-time.Minute)}}
	r := Reconciler{Check: testOwnership, Runtime: rt, Sessions: session.NewLifecycle(st)}
	if _, err := r.Step(t.Context(), s, false); err != nil {
		t.Fatal(err)
	}
	if st.current.State != session.StateRecovering || st.current.Run.Address != "" || st.current.RecoveryStarted == "" {
		t.Fatal(st.current)
	}
}

func TestIdleBeforeDeliveryIsFailure(t *testing.T) {
	s := session.ReconcileState{ID: "s", Mode: session.ModeOneShot, State: session.StateReady, DesiredState: session.DesiredRunning,
		Run: session.Run{ID: "run", WorkerID: "pod", Status: session.RunQueued, Pending: "task", Key: "key"}}
	st := &record{current: s}
	rt := &memoryRuntime{worker: &runtime.Worker{ID: "pod", State: session.StateFailed, Outcome: session.RunIdle, Exited: true}}
	r := Reconciler{Check: testOwnership, Runtime: rt, Sessions: session.NewLifecycle(st)}
	for range 3 {
		if _, err := r.Step(t.Context(), st.current, false); err != nil {
			t.Fatal(err)
		}
	}
	if st.current.State != session.StateStopped || st.current.Run.Status != session.RunFailed || st.current.Reason == "" || st.current.Run.Key != "key" {
		t.Fatal(st.current)
	}
}

func (st *record) WithAdmission(_ context.Context, _ string, admit func(session.Admission) (session.Receipt, error)) error {
	receipt, err := admit(st.current.Admission())
	if err == nil && receipt.TurnID != 0 {
		st.current.Run.TurnID, st.current.Run.Status, st.current.Run.Pending = receipt.TurnID, receipt.Status, ""
		st.current.Revision++
	}
	return err
}

func testOwnership(ctx context.Context, _ string) error { return ctx.Err() }

type staleReady struct{ memoryRuntime }

func (*staleReady) Refresh(context.Context, runtime.WorkerRef) (*runtime.Worker, error) {
	return nil, nil
}

func TestScanOverridesStaleReady(t *testing.T) {
	s := session.ReconcileState{ID: "s", State: session.StateReady, Mode: session.ModeInteractive, DesiredState: session.DesiredRunning,
		Run: session.Run{ID: "run", WorkerID: "old", Address: "old:8080", Status: session.RunRunning}}
	st := &record{current: s}
	rt := &staleReady{}
	rt.worker = &runtime.Worker{State: runtime.Ready, ID: "old", Address: "old:8080"}
	r := Reconciler{Runtime: rt, Sessions: session.NewLifecycle(st), Check: testOwnership}
	if _, err := r.Step(t.Context(), s, false); err != nil || st.current.State != session.StateReady {
		t.Fatal(err, st.current)
	}
	if _, err := r.Step(t.Context(), s, true); err != nil || st.current.State != session.StateRecovering || st.current.Run.Address != "" {
		t.Fatal(err, st.current)
	}
}
