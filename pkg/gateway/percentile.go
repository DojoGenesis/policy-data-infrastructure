package gateway

import "github.com/DojoGenesis/policy-data-infrastructure/pkg/stats"

// Percentiles100 returns each score's percentile rank within scores on a 0 to
// 100 scale (stats.PercentileRank x 100, the formula AssignTiers uses). A nil
// score gets a nil rank. The analysis writers store this in the percentile
// column; they used to store the raw score there, which is not a rank.
func Percentiles100(scores []*float64) []*float64 {
	ranks := stats.PercentileRank(scores)
	out := make([]*float64, len(ranks))
	for i, r := range ranks {
		if r != nil {
			v := *r * 100
			out[i] = &v
		}
	}
	return out
}
