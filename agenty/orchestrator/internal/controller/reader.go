package controller

import (
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// The reader uses the agent's pod name to prevent concurrent mounts.
// Start, Submit and Delete preempt it without changing the last run.
func decideReader(s session.ReconcileState, obs observation, now time.Time) decision {
	clear := decision{action: publishReader}
	reader := s.Reader
	if obs.identity == mismatch && reader.WorkerID != "" {
		// Retain a known UID so a replacement can never be adopted.
		if reader.Address == "" {
			return decision{action: blockedReader}
		}
		reader.Address = ""
		return decision{action: publishReader, reader: reader}
	}
	if obs.identity != current && obs.identity != absent {
		return clear
	}
	until, _ := time.Parse(time.RFC3339Nano, reader.Until)
	w := obs.worker
	if s.State != session.StateStopped || !now.Before(until) || w.Deleting || w.Exited || w.State == runtime.Failed {
		if obs.identity == absent {
			return clear
		}
		return stop(w)
	}
	if obs.identity == absent {
		if reader.WorkerID != "" || s.VolumeID == "" {
			return clear
		}
		return decision{action: provision}
	}
	reader.WorkerID, reader.Address = w.ID, ""
	if w.State == runtime.Ready {
		reader.Address = w.Address
	}
	return decision{action: publishReader, reader: reader, recheck: until.Sub(now)}
}
