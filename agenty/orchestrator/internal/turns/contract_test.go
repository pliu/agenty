package turns

import (
	"bytes"
	"encoding/json"
	"os"
	"slices"
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/runtime/kubernetes"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func TestWorkerContract(t *testing.T) {
	data, err := os.ReadFile("../../../contracts/worker.json")
	if err != nil {
		t.Fatal(err)
	}
	var wire struct {
		Providers []string
		Outcomes  []session.RunStatus
		Report    Report
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		t.Fatal(err)
	}
	var providers []string
	for _, p := range kubernetes.Providers() {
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
