package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

const MaxPromptBytes = 1 << 20

var ErrPromptTooLarge = errors.New("prompt JSON body exceeds 1 MiB")

// EncodePrompt is also used at admission. JSON escaping can expand the body
// between the public runs endpoint and the worker's messages endpoint.
func EncodePrompt(text string) ([]byte, error) {
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(map[string]string{"text": text}); err != nil {
		return nil, err
	}
	data := bytes.TrimSpace(body.Bytes())
	if len(data) > MaxPromptBytes {
		return nil, ErrPromptTooLarge
	}
	return data, nil
}

func (c *Client) Send(ctx context.Context, address, workerID, runID, text string) (int64, error) {
	data, err := EncodePrompt(text)
	if errors.Is(err, ErrPromptTooLarge) {
		return 0, session.ErrRejected
	}
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+"/messages", bytes.NewReader(data))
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
	if response.StatusCode == http.StatusConflict && response.Header.Get("Retry-After") != "" {
		return 0, fmt.Errorf("worker not ready for admission")
	}
	switch response.StatusCode {
	case http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusTooEarly:
		return 0, fmt.Errorf("temporary worker admission failure: %s", response.Status)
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
