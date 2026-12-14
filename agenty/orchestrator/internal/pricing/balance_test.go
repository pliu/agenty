package pricing

import (
	"testing"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

func TestCumulativeGapsAndResets(t *testing.T) {
	b := Balance{}
	for _, tc := range []struct {
		reading, want int64
		partial       bool
	}{{100, 100, false}, {-1, 100, true}, {130, 130, false}, {130, 130, false}, {10, 130, true}, {15, 135, true}} {
		cost := session.CostUpdate{Cumulative: true}
		if tc.reading >= 0 {
			cost.NanoUSD = &tc.reading
		}
		b = b.Advance(0, cost)
		if b.NanoUSD == nil || *b.NanoUSD != tc.want || b.Partial != tc.partial {
			t.Fatal(tc, b)
		}
	}
}
