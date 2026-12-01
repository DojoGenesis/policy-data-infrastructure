package narrative

import (
	"context"
	"fmt"
	"math"
	"sort"

	"github.com/DojoGenesis/policy-data-infrastructure/pkg/geo"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/stats"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/store"
)

// analysisInfo describes what an analysis's scores mean, so a brief can say
// what its numbers are instead of assuming.
type analysisInfo struct {
	Type       string
	MetricName string // e.g. "composite index"; "" when unknown
	// Ranked is true when Score is the quantity geographies are ranked on
	// (composite_index), so a percentile rank of Score is meaningful. For
	// other types (LISA's Moran's I, rollups) no percentile is shown.
	Ranked bool
	// SetLabel names what a percentile is ranked against, e.g.
	// "1,542 tracts in Wisconsin" (filled once scores are known).
	SetLabel string
}

// describeAnalysis looks up the analysis row. A missing or unreadable row
// yields an unranked description: without the type nothing is called a
// percentile.
func describeAnalysis(ctx context.Context, s store.Store, analysisID string) analysisInfo {
	a, err := s.GetAnalysis(ctx, analysisID)
	if err != nil || a == nil {
		return analysisInfo{}
	}
	info := analysisInfo{Type: a.Type}
	switch a.Type {
	case "composite_index":
		info.MetricName = "composite index"
		info.Ranked = true
	}
	if a.ScopeGEOID != "" {
		if g, err := s.GetGeography(ctx, a.ScopeGEOID); err == nil && g != nil && g.Name != "" {
			info.SetLabel = g.Name // completed with the count in rankScores
		}
	}
	return info
}

// rankScores returns each geography's percentile rank (0-100) of Score
// within the analysis, ties sharing their mean rank: the same formula
// stats.AssignTiers uses to assign tiers, so a printed percentile always sits
// in the band of its tier. The stored AnalysisScore.Percentile is ignored on
// purpose: composite writers have stored the raw score there (a 0-1 mean rank
// or a signed z-sum), which is how briefs came to print "-1th" and "0th".
// Returns nil when fewer than two geographies have a score (a rank of one
// is meaningless). It also completes info.SetLabel with the count.
func rankScores(scores []store.AnalysisScore, info *analysisInfo) map[string]float64 {
	if !info.Ranked {
		return nil
	}
	vals := make([]*float64, len(scores))
	n := 0
	for i := range scores {
		v := scores[i].Score
		if math.IsNaN(v) || math.IsInf(v, 0) {
			continue
		}
		vals[i] = &v
		n++
	}
	if n < 2 {
		info.Ranked = false
		return nil
	}
	noun := "geographies"
	if len(scores) > 0 {
		switch len(scores[0].GEOID) {
		case 11:
			noun = "tracts"
		case 5:
			noun = "counties"
		case 12:
			noun = "block groups"
		}
	}
	if info.SetLabel != "" {
		info.SetLabel = fmt.Sprintf("%s %s in %s", commaSep(n), noun, info.SetLabel)
	} else {
		info.SetLabel = fmt.Sprintf("%s %s in this analysis", commaSep(n), noun)
	}
	ranks := stats.PercentileRank(vals)
	out := make(map[string]float64, n)
	for i, r := range ranks {
		if r != nil {
			out[scores[i].GEOID] = clampPct(*r * 100)
		}
	}
	return out
}

// dropRetired removes scores whose geography is retired (no longer exists in
// the current census vintage). An analysis computed on older boundaries keeps
// scores for tracts that are gone; ranking against them would print a count
// the site contradicts everywhere else, and a chapter about a place that no
// longer exists. The ranked set, its count and the chapters therefore use
// current geographies only. If the retired list cannot be read, the scores
// are returned unchanged.
func dropRetired(ctx context.Context, s store.Store, scores []store.AnalysisScore) []store.AnalysisScore {
	if len(scores) == 0 {
		return scores
	}
	var level geo.Level
	switch len(scores[0].GEOID) {
	case 11:
		level = geo.Tract
	case 5:
		level = geo.County
	case 12:
		level = geo.BlockGroup
	default:
		return scores
	}
	retired := map[string]bool{}
	const page = 1000
	for off := 0; ; off += page {
		gs, err := s.QueryGeographies(ctx, store.GeoQuery{
			Level:       level,
			StateFIPS:   scores[0].GEOID[:2],
			RetiredOnly: true,
			Limit:       page,
			Offset:      off,
		})
		if err != nil {
			return scores
		}
		for _, g := range gs {
			retired[g.GEOID] = true
		}
		if len(gs) < page {
			break
		}
	}
	if len(retired) == 0 {
		return scores
	}
	out := make([]store.AnalysisScore, 0, len(scores))
	for _, sc := range scores {
		if !retired[sc.GEOID] {
			out = append(out, sc)
		}
	}
	return out
}

// clampPct keeps a percentile inside [0, 100].
func clampPct(v float64) float64 {
	return math.Max(0, math.Min(100, v))
}

// tierOrder maps tier name → severity rank (lower = more severe / higher priority).
var tierOrder = map[string]int{
	"very_high": 0,
	"critical":  0,
	"high":      1,
	"moderate":  2,
	"low":       3,
	"on_track":  4,
	"minimal":   4,
	"unknown":   5,
}

// tierRank returns the sort key for a tier name, defaulting to 5.
func tierRank(tier string) int {
	if r, ok := tierOrder[tier]; ok {
		return r
	}
	return 5
}

// buildProfile constructs a GeographyProfile from a store.AnalysisScore and its
// Geography, enriching it with indicator values fetched from the store.
func buildProfile(
	ctx context.Context,
	s store.Store,
	score store.AnalysisScore,
	scopeName string,
	scopeLevel string,
	info analysisInfo,
	ranks map[string]float64,
) (GeographyProfile, error) {
	g, err := s.GetGeography(ctx, score.GEOID)
	if err != nil {
		return GeographyProfile{}, fmt.Errorf("selector: GetGeography %s: %w", score.GEOID, err)
	}
	if g == nil {
		g = &geo.Geography{GEOID: score.GEOID, Name: score.GEOID}
	}

	p := GeographyProfile{
		GEOID:      score.GEOID,
		Name:       g.Name,
		Level:      string(g.Level),
		Population: g.Population,
		NARITier:   score.Tier,
		ScopeLevel: scopeLevel,
		ScopeName:  scopeName,
	}

	scoreVal := score.Score
	p.NARIScore = &scoreVal
	p.NARITier = score.Tier
	p.MetricName = info.MetricName

	// The percentile is the geography's real rank on Score within the
	// analysis (see rankScores), never the stored Percentile column. When
	// the analysis type is not a ranked score, no percentile is printed.
	if pct, ok := ranks[score.GEOID]; ok {
		p.NARIPercentile = &pct
		p.PercentileOf = info.SetLabel
		// The band shown comes from the same (rounded) percentile the page
		// prints, so "80th" never sits beside a 60th-80th band.
		p.NARITier = bandTier(math.Round(pct))
	}

	// Pull indicator values for known variable IDs.
	indicators, err := s.QueryIndicators(ctx, store.IndicatorQuery{
		GEOIDs:     []string{score.GEOID},
		LatestOnly: true,
	})
	if err != nil {
		// Non-fatal: return the partial profile.
		return p, nil
	}

	for _, ind := range indicators {
		switch ind.VariableID {
		case "median_household_income", "B19013_001E":
			p.MedianIncome = ind.Value
		case "poverty_rate", "poverty_pct":
			p.PovertyRate = ind.Value
		case "pct_poc", "pct_nonwhite":
			p.PctPOC = ind.Value
		case "uninsured_rate", "uninsured_pct":
			p.UninsuredRate = ind.Value
		case "cost_burden_rate", "cost_burden_pct":
			p.CostBurdenRate = ind.Value
		case "eviction_rate", "eviction_filing_rate":
			p.EvictionRate = ind.Value
		case "transit_score":
			p.TransitScore = ind.Value
		case "chronic_absence_rate", "chronic_absence_pct":
			p.ChronicAbsence = ind.Value
		}
	}

	return p, nil
}

// SelectByTier selects one geography per tier from analysis scores, ordered by
// tier severity (very_high/critical first). Returns up to count profiles.
func SelectByTier(ctx context.Context, s store.Store, analysisID string, count int) ([]GeographyProfile, error) {
	// Fetch all scores with no tier filter.
	scores, err := s.QueryAnalysisScores(ctx, analysisID, "")
	if err != nil {
		return nil, fmt.Errorf("SelectByTier: QueryAnalysisScores: %w", err)
	}
	scores = dropRetired(ctx, s, scores)

	// Sort by tier severity then by score descending within tier.
	sort.Slice(scores, func(i, j int) bool {
		ri, rj := tierRank(scores[i].Tier), tierRank(scores[j].Tier)
		if ri != rj {
			return ri < rj
		}
		return scores[i].Score > scores[j].Score
	})

	// Pick one per tier, up to count.
	seen := map[string]bool{}
	var selected []store.AnalysisScore
	for _, sc := range scores {
		if len(selected) >= count {
			break
		}
		if !seen[sc.Tier] {
			seen[sc.Tier] = true
			selected = append(selected, sc)
		}
	}
	// If we don't have enough tiers, fill with remaining scores.
	for _, sc := range scores {
		if len(selected) >= count {
			break
		}
		alreadyIncluded := false
		for _, s2 := range selected {
			if s2.GEOID == sc.GEOID {
				alreadyIncluded = true
				break
			}
		}
		if !alreadyIncluded {
			selected = append(selected, sc)
		}
	}

	info := describeAnalysis(ctx, s, analysisID)
	ranks := rankScores(scores, &info)
	return scoresToProfiles(ctx, s, selected, "", "county", info, ranks)
}

// SelectOutliers selects geographies that outperform ("positive") or
// underperform ("negative") their structural predictions. direction must be
// "positive" or "negative".
func SelectOutliers(ctx context.Context, s store.Store, analysisID string, direction string, count int) ([]GeographyProfile, error) {
	scores, err := s.QueryAnalysisScores(ctx, analysisID, "")
	if err != nil {
		return nil, fmt.Errorf("SelectOutliers: QueryAnalysisScores: %w", err)
	}
	scores = dropRetired(ctx, s, scores)

	// Outliers are identified via the "residual" field in Details, if present.
	// Positive outliers: residual < 0 (performing better than predicted).
	// Negative outliers: residual > 0 (performing worse than predicted).
	type scoredOutlier struct {
		sc       store.AnalysisScore
		residual float64
	}
	var outliers []scoredOutlier
	for _, sc := range scores {
		if sc.Details == nil {
			continue
		}
		v, ok := sc.Details["residual"]
		if !ok {
			continue
		}
		r, ok := toFloat64(v)
		if !ok {
			continue
		}
		if direction == "positive" && r < 0 {
			outliers = append(outliers, scoredOutlier{sc, r})
		} else if direction == "negative" && r > 0 {
			outliers = append(outliers, scoredOutlier{sc, r})
		}
	}

	// Sort by absolute residual descending.
	sort.Slice(outliers, func(i, j int) bool {
		ai := outliers[i].residual
		if ai < 0 {
			ai = -ai
		}
		aj := outliers[j].residual
		if aj < 0 {
			aj = -aj
		}
		return ai > aj
	})

	selected := make([]store.AnalysisScore, 0, count)
	for i := 0; i < len(outliers) && len(selected) < count; i++ {
		selected = append(selected, outliers[i].sc)
	}

	info := describeAnalysis(ctx, s, analysisID)
	ranks := rankScores(scores, &info)
	return scoresToProfiles(ctx, s, selected, "", "county", info, ranks)
}

// SelectByIndicator selects geographies with extreme values for a given
// indicator. direction must be "highest" or "lowest".
func SelectByIndicator(ctx context.Context, s store.Store, variableID string, direction string, count int) ([]GeographyProfile, error) {
	indicators, err := s.QueryIndicators(ctx, store.IndicatorQuery{
		VariableIDs: []string{variableID},
		LatestOnly:  true,
	})
	if err != nil {
		return nil, fmt.Errorf("SelectByIndicator: QueryIndicators: %w", err)
	}

	// Filter nulls.
	type valued struct {
		geoid string
		val   float64
	}
	var vals []valued
	for _, ind := range indicators {
		if ind.Value != nil {
			vals = append(vals, valued{ind.GEOID, *ind.Value})
		}
	}

	if direction == "highest" {
		sort.Slice(vals, func(i, j int) bool { return vals[i].val > vals[j].val })
	} else {
		sort.Slice(vals, func(i, j int) bool { return vals[i].val < vals[j].val })
	}

	profiles := make([]GeographyProfile, 0, count)
	for i := 0; i < len(vals) && len(profiles) < count; i++ {
		g, err := s.GetGeography(ctx, vals[i].geoid)
		if err != nil || g == nil {
			g = &geo.Geography{GEOID: vals[i].geoid, Name: vals[i].geoid}
		}
		p := GeographyProfile{
			GEOID: vals[i].geoid,
			Name:  g.Name,
			Level: string(g.Level),
		}
		profiles = append(profiles, p)
	}
	return profiles, nil
}

// scoresToProfiles converts a slice of AnalysisScores into GeographyProfiles.
func scoresToProfiles(ctx context.Context, s store.Store, scores []store.AnalysisScore, scopeName, scopeLevel string, info analysisInfo, ranks map[string]float64) ([]GeographyProfile, error) {
	profiles := make([]GeographyProfile, 0, len(scores))
	for _, sc := range scores {
		p, err := buildProfile(ctx, s, sc, scopeName, scopeLevel, info, ranks)
		if err != nil {
			return nil, err
		}
		profiles = append(profiles, p)
	}
	return profiles, nil
}

// toFloat64 converts an interface{} to float64. Returns false if conversion fails.
func toFloat64(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	default:
		return 0, false
	}
}
