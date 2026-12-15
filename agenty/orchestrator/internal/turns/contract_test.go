package turns

import (
	"bytes"
	"encoding/json"
	"os"
	"slices"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/provider"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
	"github.com/pliu/agenty/agenty/orchestrator/internal/worker"
)

func TestWorkerContract(t *testing.T) {
	data, err := os.ReadFile("../../../contracts/worker.json")
	if err != nil {
		t.Fatal(err)
	}
	var wire struct {
		Protocol       json.RawMessage
		MaxPromptBytes int `json:"max_prompt_bytes"`
		MaxKeyBytes    int `json:"max_key_bytes"`
		MaxTitleRunes  int `json:"max_title_runes"`
		Policies       []struct{ Mode, Policy, Expected string }
		Providers      []string
		Tools, Errors  []string
		AdmissionCodes []string `json:"admission_codes"`
		Outcomes       []session.RunStatus
		Report         Report
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		t.Fatal(err)
	}
	if wire.MaxPromptBytes != worker.MaxPromptBytes {
		t.Fatalf("prompt size limit differs from worker contract: %d", worker.MaxPromptBytes)
	}
	if wire.MaxKeyBytes != session.MaxKeyBytes || wire.MaxTitleRunes != session.MaxTitleRunes {
		t.Fatal("coordinator request limits differ from contract")
	}
	for _, tc := range wire.Policies {
		opt := session.Options{Mode: tc.Mode, Policy: tc.Policy}
		err := opt.Normalize()
		if (err != nil) != (tc.Expected == "") || err == nil && opt.Policy != tc.Expected {
			t.Fatal(tc, opt, err)
		}
	}
	if !slices.Equal(wire.Tools, Tools) || !slices.Equal(wire.Errors, Errors) || !slices.Equal(wire.AdmissionCodes, worker.AdmissionCodes()) {
		t.Fatal("worker vocabulary drift")
	}
	var providers []string
	for _, p := range (provider.Disabled{}).Catalog() {
		providers = append(providers, p.ID)
	}
	slices.Sort(providers)
	if !slices.Equal(providers, wire.Providers) {
		t.Fatal(providers)
	}
	for _, status := range wire.Outcomes {
		wire.Report.Outcome = status
		if !wire.Report.valid() {
			t.Fatalf("worker report rejected for %s", status)
		}
	}
}
