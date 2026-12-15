package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

type disposition uint8

const (
	reject disposition = iota
	revalidate
	retry
)

var admissionCodes = map[string]disposition{
	"worker_unavailable": retry,
	"identity_mismatch":  revalidate,
	"run_changed":        revalidate,
	"turn_conflict":      reject,
	"turn_ended":         reject,
}

func AdmissionCodes() []string { return slices.Sorted(maps.Keys(admissionCodes)) }

func admissionConflict(resp *http.Response) error {
	var problem struct {
		Code string `json:"code"`
	}
	// Older workers supply just the HTTP retry or identity headers.
	_ = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&problem)
	action, known := admissionCodes[problem.Code]
	if !known {
		if resp.Header.Get("Agenty-Identity-Mismatch") == "true" {
			action = revalidate
		} else if resp.Header.Get("Retry-After") != "" {
			action = retry
		}
	}
	switch action {
	case revalidate:
		return session.ErrEndpointChanged
	case retry:
		return errors.New("worker not ready for admission")
	default:
		return session.ErrRejected
	}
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

func (c *Client) Send(ctx context.Context, endpoint session.Endpoint, runID, text string) (int64, error) {
	data, err := EncodePrompt(text)
	if errors.Is(err, ErrPromptTooLarge) {
		return 0, session.ErrRejected
	}
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+endpoint.Address+"/messages", bytes.NewReader(data))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Agenty-Worker-UID", endpoint.WorkerID)
	req.Header.Set("Idempotency-Key", runID)
	response, err := c.Transport.RoundTrip(req)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusConflict {
		return 0, admissionConflict(response)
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
	if err := json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&receipt); err != nil {
		return 0, err
	}
	if receipt.TurnID <= 0 {
		return 0, fmt.Errorf("missing worker turn ID")
	}
	return receipt.TurnID, nil
}
