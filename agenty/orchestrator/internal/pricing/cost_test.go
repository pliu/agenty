package pricing

import (
	"math"
	"testing"
)

func TestEstimateCost(t *testing.T) {
	// Reasoning and cached input were already split out by the worker.
	counts := map[string]map[string]int64{
		"gpt-6.2-sol":             {"input": 1000, "cache_read": 1000, "cache_write": 1000, "output": 100, "reasoning": 100},
		"gpt-5.4-mini-2026-03-17": {"cache_read": 1},
	}
	bogus := 999.0
	cost := EstimateCost("codex", &bogus, counts)
	if cost.NanoUSD == nil || *cost.NanoUSD != 6600075 || cost.Cumulative || cost.Partial {
		t.Fatalf("wrong rates: %+v", cost)
	}
	counts["unrecognized"] = map[string]int64{"input": 1}
	mixed := EstimateCost("codex", nil, counts)
	if !mixed.Partial || mixed.NanoUSD == nil || *mixed.NanoUSD != *cost.NanoUSD {
		t.Fatal(mixed)
	}
	for _, model := range []string{"unknown", "gpt-6.2-sol-pro", "gpt-6.2-sol-other"} {
		missing := EstimateCost("codex", nil, map[string]map[string]int64{model: {"input": 20}})
		if !missing.Partial || missing.NanoUSD != nil {
			t.Fatal(missing)
		}
	}
	zero := 0.0
	known := EstimateCost("claude", &zero, counts)
	if !known.Cumulative || known.NanoUSD == nil || *known.NanoUSD != 0 {
		t.Fatal(known)
	}
	for _, bad := range []float64{-1, math.Inf(1), math.NaN()} {
		if c := EstimateCost("claude", &bad, nil); !c.Partial || c.NanoUSD != nil {
			t.Fatal(c)
		}
	}
	if c := EstimateCost("claude", nil, nil); !c.Partial || c.NanoUSD != nil {
		t.Fatal(c)
	}
}

func TestExplicitZeroAndMissing(t *testing.T) {
	for _, tc := range []struct {
		name           string
		counts         map[string]map[string]int64
		known, partial bool
	}{
		{"no report", nil, false, true},
		{"no models", map[string]map[string]int64{}, false, true},
		{"empty model", map[string]map[string]int64{"gpt-6.2-sol": {}}, false, true},
		{"explicit zero", map[string]map[string]int64{"gpt-6.2-sol": {"input": 0, "output": 0}}, true, false},
		{"unpriced", map[string]map[string]int64{"unknown": {"input": 10, "output": 0}}, false, true},
		{"mixed", map[string]map[string]int64{"unknown": {"input": 10}, "gpt-6.2-sol": {"input": 1}}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := EstimateCost("codex", nil, tc.counts)
			if (got.NanoUSD != nil) != tc.known || got.Partial != tc.partial || tc.known && !tc.partial && *got.NanoUSD != 0 {
				t.Fatal(got)
			}
		})
	}
}
