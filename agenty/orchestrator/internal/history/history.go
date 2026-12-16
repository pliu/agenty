// Package history owns the durable conversation protocol, independent of metrics.
package history

import (
	"context"
	"errors"
	"time"
)

var ErrConflict = errors.New("turn conflict")

type Write struct {
	RunID    string `json:"run_id"`
	WorkerID string `json:"worker_id"`
	// Each admission attempt keeps its own ID across transport retries. A
	// second submission with the same key recovers the receipt without dispatch.
	Attempt    string `json:"attempt,omitempty"`
	Key        string `json:"key,omitempty"`
	Prompt     string `json:"prompt,omitempty"`
	LookupOnly bool   `json:"lookup_only,omitempty"`
	TurnID     int64  `json:"turn_id,omitempty"`
	Status     string `json:"status,omitempty"`
	Reply      string `json:"reply,omitempty"`
	Failure    string `json:"failure,omitempty"`
}

type Receipt struct {
	First       bool   `json:"-"`
	TurnID      int64  `json:"turn_id"`
	Status      string `json:"status"`
	Dispatch    bool   `json:"dispatch"`
	Interrupted bool   `json:"interrupted"`
}

type Turn struct {
	ID                                    int64
	RunID, Prompt, Reply, Status, Failure string
	Started                               time.Time
}

type Store interface {
	// Check the current worker after serializing with concurrent writes and deletion.
	Apply(ctx context.Context, id string, w Write, check func() error) (Receipt, error)
	List(ctx context.Context, id string) ([]Turn, error)
}
