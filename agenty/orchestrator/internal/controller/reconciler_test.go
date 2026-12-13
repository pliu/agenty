package controller

import (
	"context"
	"testing"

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

func TestMissingWorkerNeverReplaysRun(t *testing.T) {
	for _, mode := range []string{session.ModeOneShot, session.ModeInteractive} {
		store := &record{current: session.Session{ID: "s", Mode: mode, State: session.StateReady,
			Run: session.Run{ID: "run", WorkerID: "lost", Pending: "task"}}}
		workers := &memoryRuntime{}
		r := Reconciler{Sessions: session.New(store, nil), Runtime: workers}
		if err := r.Reconcile(t.Context(), store.current); err != nil {
			t.Fatal(err)
		}
		want := session.StateFailed
		if mode == session.ModeOneShot {
			want = session.StateStopped
		}
		if store.current.State != want || store.current.Run.Pending != "" || workers.starts != 0 {
			t.Fatal(store.current, workers)
		}
	}
}
