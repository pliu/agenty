package pricing

import (
	"math"
	"regexp"

	"github.com/pliu/agenty/agenty/orchestrator/internal/provider"
	"github.com/pliu/agenty/agenty/orchestrator/internal/session"
)

// Standard short-context text pricing in nanodollars per token (USD per
// million × 1000). Use 30-minute cache writes where retention isn't reported.
// https://developers.openai.com/api/docs/pricing and the individual model pages.
// Snapshot 2026-12-13. Already persisted estimates retain their original rates.
type rates struct{ input, cached, write, output int64 }

var codexRates = map[string]rates{
	"gpt-6.3-astra": {8000, 400, 10000, 40000},
	"gpt-6.2-astra": {8000, 400, 10000, 40000},
	"gpt-6.2-sol":   {2000, 100, 2500, 10000},
	"gpt-6.1-sol":   {2000, 100, 2500, 10000},
	"gpt-6.1-terra": {1000, 50, 1250, 5000},
	"gpt-6-astra":   {10000, 1000, 12500, 50000},
	"gpt-6-sol":     {2000, 200, 2500, 10000},
	"gpt-6-luna":    {100, 10, 125, 500},
	"gpt-5.5":       {5000, 500, 0, 30000},
	"gpt-5.4":       {2500, 250, 0, 15000},
	"gpt-5.4-mini":  {750, 75, 0, 4500},
	"gpt-5.4-nano":  {200, 20, 0, 1250},
	"gpt-5.3-codex": {1750, 175, 0, 14000},
	"gpt-5.2-codex": {1750, 175, 0, 14000},
}

var datedModel = regexp.MustCompile(`-\d{4}-\d{2}-\d{2}$`)

// EstimateCost consumes the same disjoint token counts that feed Prometheus.
func EstimateCost(id string, totalUSD *float64, tokens map[string]map[string]int64) session.CostUpdate {
	switch id {
	case provider.Claude:
		// Claude restores the prior spend when resuming a session.
		if totalUSD != nil && *totalUSD >= 0 && *totalUSD < float64(math.MaxInt64)/1e9 {
			n := int64(math.Round(*totalUSD * 1e9))
			return session.CostUpdate{NanoUSD: &n, Cumulative: true}
		}
	case provider.Codex:
		var total int64
		var estimate session.CostUpdate
		var explicitZero bool
		for model, counts := range tokens {
			price := codexRates[datedModel.ReplaceAllString(model, "")]
			if len(counts) == 0 {
				estimate.Partial = true
			}
			for kind, count := range counts {
				if count == 0 {
					explicitZero = true
					continue
				}
				var rate int64
				switch kind {
				case "input":
					rate = price.input
				case "cache_read":
					rate = price.cached
				case "cache_write":
					rate = price.write
				case "output", "reasoning":
					rate = price.output
				}
				if rate == 0 || count < 0 || count > (math.MaxInt64-total)/rate {
					estimate.Partial = true
					continue
				}
				total += count * rate
				estimate.NanoUSD = &total
			}
		}
		if explicitZero && !estimate.Partial {
			estimate.NanoUSD = &total
		}
		if estimate.NanoUSD != nil {
			return estimate
		}
	}
	return session.CostUpdate{Partial: true}
}
