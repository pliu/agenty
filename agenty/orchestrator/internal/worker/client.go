package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Client speaks the worker HTTP protocol. Address resolution and run state
// transitions belong to the caller.
type Client struct{ Transport *http.Transport }

func New() *Client {
	return &Client{Transport: &http.Transport{
		DialContext: (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
		// Allow the worker to report its 30-second provider RPC timeout.
		ResponseHeaderTimeout: 35 * time.Second,
		IdleConnTimeout:       60 * time.Second,
	}}
}

func (c *Client) Send(ctx context.Context, address, workerID, runID, text string) (int64, error) {
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(map[string]string{"text": text}); err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+"/messages", bytes.NewReader(bytes.TrimSpace(body.Bytes())))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Agenty-Worker-UID", workerID)
	req.Header.Set("Idempotency-Key", runID)
	response, err := c.Transport.RoundTrip(req)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusConflict && response.Header.Get("Agenty-Identity-Mismatch") == "true" {
		return 0, session.ErrEndpointChanged
	}
	if response.StatusCode >= 400 && response.StatusCode < 500 {
		return 0, session.ErrRejected
	}
	if response.StatusCode != http.StatusAccepted {
		return 0, fmt.Errorf("worker dispatch returned %s", response.Status)
	}
	var receipt struct {
		TurnID int64 `json:"turn_id"`
	}
	if err := json.NewDecoder(response.Body).Decode(&receipt); err != nil {
		return 0, err
	}
	if receipt.TurnID <= 0 {
		return 0, fmt.Errorf("missing worker turn ID")
	}
	return receipt.TurnID, nil
}
