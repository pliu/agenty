package session

import "math"

// CostUpdate carries either a provider session total or an incremental turn
// estimate. A missing price is different from a known zero-cost turn.
type CostUpdate struct {
	PreviousTurnID *int64 // previous generated report, independent of event ID gaps
	NanoUSD        *int64
	Cumulative     bool
	Partial        bool
}

// Balance retains an independent baseline for providers reporting cumulative
// totals. A reset can establish a new baseline but must never erase spend.
type Balance struct {
	NanoUSD, LastTotal *int64
	Partial            bool
}

func (b Balance) Advance(previous int64, cost CostUpdate) Balance {
	if cost.NanoUSD == nil || *cost.NanoUSD < 0 {
		b.Partial = true
		return b
	}
	var amount int64
	if b.NanoUSD != nil {
		amount = *b.NanoUSD
	}
	delta := *cost.NanoUSD
	if cost.Cumulative {
		baseline := amount
		if b.LastTotal != nil {
			baseline = *b.LastTotal
		}
		b.LastTotal = cost.NanoUSD
		// A complete cumulative reading can cover a previous reporting gap.
		b.Partial = cost.Partial || amount > baseline || delta < baseline
		delta = max(0, delta-baseline)
	} else {
		b.Partial = b.Partial || cost.Partial || cost.PreviousTurnID != nil && *cost.PreviousTurnID != previous
	}
	if delta > math.MaxInt64-amount {
		b.Partial = true
		return b
	}
	amount += delta
	b.NanoUSD = &amount
	return b
}
