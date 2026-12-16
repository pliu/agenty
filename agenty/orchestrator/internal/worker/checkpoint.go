package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Checkpoint describes the live conversation at a single SSE cursor.
type Checkpoint struct {
	Cursor   string            `json:"through_event_id"`
	Last     int64             `json:"last_admitted"`
	Active   int64             `json:"turn_id"`
	Requests []json.RawMessage `json:"requests"`
}

func (c *Client) Checkpoint(ctx context.Context, endpoint session.Endpoint) (Checkpoint, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var cp Checkpoint
	req, err := http.NewRequestWithContext(ctx, "GET", "http://"+endpoint.Address+"/messages", nil)
	if err != nil {
		return cp, err
	}
	req.Header.Set("Agenty-Worker-UID", endpoint.WorkerID)
	resp, err := c.Transport.RoundTrip(req)
	if err != nil {
		return cp, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&cp) != nil || cp.Cursor == "" {
		return cp, errors.New("worker checkpoint unavailable")
	}
	return cp, nil
}
