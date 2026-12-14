package pricing

import (
	"math"

	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Balance retains an independent baseline for providers reporting cumulative
// totals. A reset can establish a new baseline but must never erase spend.
type Balance struct {
	NanoUSD, LastTotal *int64
	Partial            bool
}

func (b Balance) Advance(previous int64, cost session.CostUpdate) Balance {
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
