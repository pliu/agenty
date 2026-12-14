package controller

import (
	"context"
	"testing"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func TestReadyCrashesDoNotConsumeStartupBudget(t *testing.T) {
	st := &record{current: session.Session{ID: "worker", Mode: session.ModeInteractive, State: session.StateStarting, DesiredState: session.DesiredRunning, Run: session.Run{ID: "0", Status: session.RunStarting}}}
	svc := session.NewLifecycle(st)
	for i := 0; i < 5; i++ {
		if i < 4 {
			if err := svc.Observe(t.Context(), st.current, session.StateReady, "", "worker", "ip"); err != nil {
				t.Fatal(err)
			}
			st.current.Run.ReadyAt = time.Now().Add(-10 * time.Second).Format(time.RFC3339Nano)
		}
		if err := svc.Interrupt(t.Context(), st.current, "worker"); err != nil {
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

type oldRun struct {
	memoryRuntime
	stopped string
}

func (o *oldRun) Refresh(context.Context, session.Session) (*runtime.Worker, error) {
	return nil, &runtime.OtherRun{RunID: "A", UID: "A-pod", Verified: true}
}

func (o *oldRun) Stop(ctx context.Context, s session.Session, uid string) error {
	o.stopped = uid
	return nil
}

type oldStore struct{ record }

func (o *oldStore) FinishedWorker(context.Context, string, string, string, bool) (bool, error) {
	return true, nil
}

func TestCleanupRetiresEarlierFinishedWorker(t *testing.T) {
	for _, state := range []string{session.StateStopped, session.StateFailed, session.StateCleanup} {
		rt := &oldRun{}
		r := Reconciler{Sessions: session.NewLifecycle(&oldStore{}), Runtime: rt, Check: testOwnership}
		s := session.Session{ID: "s", ResourceKey: "test", Mode: session.ModeInteractive, Run: session.Run{ID: "B"}, State: state, DesiredState: session.DesiredStopped}
		err := r.Reconcile(t.Context(), s)
		if err != nil || rt.stopped != "A-pod" {
			t.Errorf("%s: stopped=%q err=%v", state, rt.stopped, err)
		}
	}
}
