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
	observation session.Observation
	current     session.Session
}

func (m *record) SaveObservation(_ context.Context, next session.Session, o session.Observation) (bool, error) {
	if next.Revision != m.current.Revision {
		return false, nil
	}
	next.Revision++
	m.observation = o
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
func (m *memoryRuntime) Refresh(context.Context, session.Session) (*runtime.Worker, error) {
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
	r := Reconciler{Check: testOwnership, Sessions: session.NewLifecycle(store), Runtime: workers}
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
		r := Reconciler{Check: testOwnership, Sessions: session.NewLifecycle(store), Runtime: workers}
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
	r := Reconciler{Check: testOwnership, Sessions: session.NewLifecycle(store), Runtime: workers}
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

func TestLateStartupCleansUpWithoutAdoptingReadyWorker(t *testing.T) {
	s := session.Session{ID: "s", Mode: session.ModeInteractive, State: session.StateStarting, DesiredState: session.DesiredRunning,
		Run: session.Run{ID: "run", WorkerID: "pod", StartedAt: time.Now().Add(-5 * time.Minute).Format(time.RFC3339Nano)}}
	st := &record{current: s}
	rt := &memoryRuntime{worker: &runtime.Worker{ID: "pod", State: session.StateStarting}, volume: "state"}
	r := Reconciler{Check: testOwnership, Runtime: rt, Sessions: session.NewLifecycle(st)}
	if err := r.Reconcile(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	rt.worker.State = session.StateReady
	for range 2 {
		if err := r.Reconcile(t.Context(), st.current); err != nil {
			t.Fatal(err)
		}
	}
	if rt.worker != nil || rt.volume != "state" || st.current.State != session.StateStopped || st.current.Run.Status != session.RunFailed || st.current.Reason == "" {
		t.Fatal(st.current, rt)
	}
}

func TestUnreadyInteractiveWorkerRecovers(t *testing.T) {
	s := session.Session{ID: "s", Mode: session.ModeInteractive, State: session.StateReady, DesiredState: session.DesiredRunning,
		Run: session.Run{ID: "run", WorkerID: "pod", Address: "addr", Status: session.RunRunning}}
	st := &record{current: s}
	rt := &memoryRuntime{worker: &runtime.Worker{ID: "pod", State: session.StateStarting, UnreadySince: time.Now().Add(-time.Minute)}}
	r := Reconciler{Check: testOwnership, Runtime: rt, Sessions: session.NewLifecycle(st)}
	if err := r.Reconcile(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if st.current.State != session.StateRecovering || st.current.Run.Address != "" || st.current.RecoveryStarted == "" {
		t.Fatal(st.current)
	}
}

func TestIdleBeforeDeliveryIsFailure(t *testing.T) {
	s := session.Session{ID: "s", Mode: session.ModeOneShot, State: session.StateReady, DesiredState: session.DesiredRunning,
		Run: session.Run{ID: "run", WorkerID: "pod", Status: session.RunQueued, Pending: "task", Key: "key"}}
	st := &record{current: s}
	rt := &memoryRuntime{worker: &runtime.Worker{ID: "pod", State: session.StateFailed, Outcome: session.RunIdle, Exited: true}}
	r := Reconciler{Check: testOwnership, Runtime: rt, Sessions: session.NewLifecycle(st)}
	for range 3 {
		if err := r.Reconcile(t.Context(), st.current); err != nil {
			t.Fatal(err)
		}
	}
	if st.current.State != session.StateStopped || st.current.Run.Status != session.RunFailed || st.current.Reason == "" || st.current.Run.Key != "key" {
		t.Fatal(st.current)
	}
}

type routingConflict struct {
	memoryRuntime
	live             runtime.Worker
	sends, refreshes int
}

func (rt *routingConflict) Refresh(context.Context, session.Session) (*runtime.Worker, error) {
	rt.refreshes++
	return &rt.live, nil
}

func (rt *routingConflict) Send(context.Context, string, string, string, string) (int64, error) {
	rt.sends++
	return 0, session.ErrEndpointChanged
}
func (st *record) WithDispatch(ctx context.Context, s session.Session, send func(context.Context) (int64, error)) (int64, error) {
	if s.Revision != st.current.Revision {
		return 0, nil
	}
	return send(ctx)
}
func TestWorkerConflictRevalidatesIdentityBeforeRetry(t *testing.T) {
	for _, tc := range []struct{ uid, address, state string }{
		{"expected", "new", session.StateReady},
		{"expected", "old", session.StateStopping},
		{"different", "new", session.StateStopping},
	} {
		s := session.Session{ID: "s", Mode: session.ModeOneShot, State: session.StateReady, DesiredState: session.DesiredRunning,
			Run: session.Run{ID: "run", WorkerID: "expected", Address: "old", Status: session.RunQueued, Pending: "task"}}
		st := &record{current: s}
		rt := &routingConflict{live: runtime.Worker{ID: tc.uid, Address: tc.address, State: session.StateReady}}
		rt.worker = &runtime.Worker{ID: "expected", Address: "old", State: session.StateReady}
		r := Reconciler{Check: testOwnership, Runtime: rt, Sessions: session.NewLifecycle(st), Sender: rt}
		if err := r.Reconcile(t.Context(), s); err != nil {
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

func testOwnership(ctx context.Context, _ string) error { return ctx.Err() }

type staleReady struct{ memoryRuntime }

func (*staleReady) Refresh(context.Context, session.Session) (*runtime.Worker, error) {
	return nil, nil
}
func TestScanOverridesStaleReady(t *testing.T) {
	s := session.Session{ID: "s", State: session.StateReady, Mode: session.ModeInteractive, DesiredState: session.DesiredRunning,
		Run: session.Run{ID: "run", WorkerID: "old", Address: "old:8080", Status: session.RunRunning}}
	st := &record{current: s}
	rt := &staleReady{}
	rt.worker = &runtime.Worker{State: runtime.Ready, ID: "old", Address: "old:8080"}
	r := Reconciler{Runtime: rt, Sessions: session.NewLifecycle(st), Check: testOwnership}
	if err := r.Reconcile(t.Context(), s); err != nil || st.current.State != session.StateReady {
		t.Fatal(err, st.current)
	}
	if err := r.reconcile(t.Context(), s, true); err != nil || st.current.State != session.StateRecovering || st.current.Run.Address != "" {
		t.Fatal(err, st.current)
	}
}

func TestEvictedOneShotIsInterrupted(t *testing.T) {
	s := session.Session{Mode: session.ModeOneShot, State: session.StateReady}
	w := runtime.Worker{State: runtime.Failed, Exited: true}
	if d := decide(s, w, time.Now(), 0); d.action != retireWorker || d.outcome != session.RunInterrupted {
		t.Fatal(d)
	}
	w.Outcome = session.RunCompleted
	if d := decide(s, w, time.Now(), 0); d.outcome != session.RunCompleted {
		t.Fatal(d)
	}
}

func TestQueueDepthIncludesSlotWaiters(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	q := NewQueue(session.Shard("s"))
	q.Slots = make(chan struct{})
	done := make(chan struct{})
	go func() { defer close(done); q.Run(ctx, Reconciler{}, nil) }()
	q.Enqueue("s")
	deadline := time.Now().Add(time.Second)
	for q.waiting.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if q.waiting.Load() != 1 || q.Depth() != 1 {
		t.Fatal("missing waiter", q.Depth())
	}
	cancel()
	<-done
	if q.Depth() != 0 {
		t.Fatal("leaked waiter")
	}
}
