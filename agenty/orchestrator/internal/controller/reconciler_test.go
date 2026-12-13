package controller

import (
	"context"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

type record struct {
	session.Store
	current session.Session
}

func (m *record) CompareAndSwap(_ context.Context, next session.Session) (bool, error) {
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

func (m *memoryRuntime) Observe(context.Context, session.Session) (*runtime.Worker, error) {
	return m.worker, nil
}
func (m *memoryRuntime) EnsureVolume(context.Context, session.Session) (string, error) {
	m.volume = "saved"
	return m.volume, nil
}
func (m *memoryRuntime) Ensure(context.Context, session.Session) (*runtime.Worker, error) {
	m.starts++
	m.worker = &runtime.Worker{ID: "instance", State: session.StateReady}
	return m.worker, nil
}
func (m *memoryRuntime) Stop(context.Context, session.Session, string) error {
	m.worker = nil
	return nil
}
func (m *memoryRuntime) DeleteState(context.Context, session.Session) (bool, error) {
	m.volume = ""
	return true, nil
}

func TestCompletedOneShotRetainsVolume(t *testing.T) {
	store := &record{current: session.Session{ID: "s", Mode: session.ModeOneShot, State: session.StateStarting, Run: session.Run{ID: "run"}}}
	workers := &memoryRuntime{}
	r := Reconciler{Sessions: session.New(store, nil), Runtime: workers}
	reconcile := func() {
		t.Helper()
		if err := r.Reconcile(t.Context(), store.current); err != nil {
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
		store := &record{current: session.Session{ID: "s", Mode: mode, State: session.StateReady,
			DesiredState: session.DesiredRunning, VolumeID: "saved",
			Run: session.Run{ID: "run", WorkerID: "lost", Pending: "task"}}}
		workers := &memoryRuntime{volume: "saved"}
		r := Reconciler{Sessions: session.New(store, nil), Runtime: workers}
		for range 4 {
			if err := r.Reconcile(t.Context(), store.current); err != nil {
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
	store := &record{current: session.Session{ID: "s", Mode: session.ModeInteractive, State: session.StateReady,
		DesiredState: session.DesiredRunning, VolumeID: "saved", Run: session.Run{ID: "old", WorkerID: "dying"}}}
	workers := &memoryRuntime{worker: &runtime.Worker{ID: "dying", Deleting: true}}
	r := Reconciler{Sessions: session.New(store, nil), Runtime: workers}
	reconcile := func() {
		t.Helper()
		if err := r.Reconcile(t.Context(), store.current); err != nil {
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
	if store.current.State != session.StateRecovering || workers.worker != nil || workers.starts != 1 || restartDelay(store.current) <= 0 {
		t.Fatal(store.current, workers)
	}
	store.current.Run.FinishedAt = time.Now().Add(-time.Minute).Format(time.RFC3339Nano)
	reconcile()
	reconcile()
	if store.current.State != session.StateReady || workers.starts != 2 {
		t.Fatal(store.current)
	}
}
