package metrics

import (
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func (m *Controller) Reconciled(elapsed time.Duration, retry, failed bool) {
	m.reconcile.Observe(elapsed.Seconds())
	if retry {
		m.retries.Inc()
	}
	if failed {
		m.reconcileErrors.Inc()
	}
}

// Transition is called only after a successful conditional write.
func (m *Controller) Transition(before, after session.ReconcileState, code session.FailureCode) {
	if before.State == session.StateRecovering && after.State == session.StateStarting {
		m.restarts.WithLabelValues(after.Provider, "interrupted").Inc()
	}
	if before.State == session.StateStarting {
		switch after.State {
		case session.StateReady:
			if t, err := time.Parse(time.RFC3339Nano, after.Run.StartedAt); err == nil {
				m.startup.WithLabelValues(after.Provider, after.Mode).Observe(max(0, time.Since(t).Seconds()))
			}
			if t, err := time.Parse(time.RFC3339Nano, before.RecoveryStarted); err == nil {
				m.recovery.WithLabelValues(after.Provider).Observe(max(0, time.Since(t).Seconds()))
			}
		case session.StateFailed, session.StateRecovering, session.StateStopping, session.StateStopped:
			if after.Run.Status != session.RunCancelled {
				if code == "" {
					code = "other"
				}
				m.startupFailures.WithLabelValues(after.Provider, string(code)).Inc()
			}
		}
	}
}
