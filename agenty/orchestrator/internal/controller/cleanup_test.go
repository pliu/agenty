package controller

import (
	"context"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

type oldRun struct {
	memoryRuntime
	stopped string
}

func (o *oldRun) Refresh(context.Context, runtime.WorkerRef) (*runtime.Worker, error) {
	return nil, &runtime.OtherRun{RunID: "A", UID: "A-pod", Verified: true}
}

func (o *oldRun) Stop(ctx context.Context, s string, uid string) error {
	o.stopped = uid
	return nil
}

type oldStore struct{ record }

func (o *oldStore) FinishedWorker(context.Context, string, string) (string, bool, error) {
	return "A-pod", true, nil
}

func TestCleanupRetiresEarlierFinishedWorker(t *testing.T) {
	for _, state := range []string{session.StateStopped, session.StateFailed, session.StateCleanup} {
		rt := &oldRun{}
		r := Reconciler{Sessions: session.NewLifecycle(&oldStore{}), Runtime: rt, Check: testOwnership}
		s := session.ReconcileState{ID: "s", ResourceKey: "test", Mode: session.ModeInteractive, Run: session.Run{ID: "B"}, State: state, DesiredState: session.DesiredStopped}
		_, err := r.Step(t.Context(), s, false)
		if err != nil || rt.stopped != "A-pod" {
			t.Errorf("%s: stopped=%q err=%v", state, rt.stopped, err)
		}
	}
}
