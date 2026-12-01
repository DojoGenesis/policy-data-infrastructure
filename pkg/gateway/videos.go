package gateway

import (
	"fmt"
	"math"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/DojoGenesis/policy-data-infrastructure/pkg/geo"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/stats"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/store"
)

// ── GET /videos/:name ────────────────────────────────────────────────────────
//
// Overlay captions for the pre-rendered explainer videos. With ?geoid= the
// captions carry that county's own values. Wording follows the page rules
// (contract 8): no "privileged", "deprived", "advantage" or "disadvantage";
// a measure, its value and, where it helps, the state's value. Every number
// is computed from the database on this request: the comparisons that used
// to be hard-coded ("WI avg: 11.2%", "WI median: $72,458", a z-score from a
// guessed mean and spread) now come from the state row and from the state's
// counties, and are dropped when those values are missing.

// formatMoney renders whole dollars with thousands separators: $89,975.
func formatMoney(v float64) string {
	n := int(math.Round(v))
	if n < 0 {
		return "-$" + formatInt(-n)
	}
	return "$" + formatInt(n)
}

// stateNameFor names the state for a county GEOID; only Wisconsin is loaded
// on the public instance, others fall back to a generic phrase.
func stateNameFor(geoid string) string {
	if strings.HasPrefix(geoid, "55") {
		return "Wisconsin"
	}
	return "the state"
}

// iceFromShares is the ICE-style value the overlay has always shown, built
// from two shares: people of color and the poverty rate, on a scale from -1
// to +1. ok=false when it cannot be computed.
func iceFromShares(popTotal, popWhite, poverty *float64) (ice, pocPct, povPct float64, ok bool) {
	if popTotal == nil || popWhite == nil || poverty == nil || *popTotal <= 0 {
		return 0, 0, 0, false
	}
	pocPct = ((*popTotal - *popWhite) / *popTotal) * 100
	povPct = *poverty
	a := (1 - pocPct/100) * (1 - povPct/100) * *popTotal
	b := (pocPct / 100) * (povPct / 100) * *popTotal
	if a+b > 0 {
		ice = (a - b) / (a + b)
	}
	return ice, pocPct, povPct, true
}

// videoContext is everything a caption builder may print.
type videoContext struct {
	countyName string
	stateName  string
	county     func(string) *float64
	state      func(string) *float64
	// countyZ returns the county's z-score for a variable among the state's
	// counties, or nil when it cannot be computed.
	countyZ func(string) *float64
	nCounty int
}

func lookup(inds []store.Indicator, geoid string) func(string) *float64 {
	m := map[string]*float64{}
	for _, ind := range inds {
		if ind.GEOID == geoid {
			m[ind.VariableID] = ind.Value
		}
	}
	return func(id string) *float64 { return m[id] }
}

func whiteShare(get func(string) *float64) *float64 {
	if v := get("pop_white_non_hispanic"); v != nil {
		return v
	}
	return get("pop_non_hispanic_white")
}

// videoNames are the pre-rendered videos under cmd/pdi/frontend/videos/
// (TestVideoNamesMatchFiles keeps the two equal). Only zscore, ice and
// lisa_cluster_map have caption builders; the others get an empty list.
var videoNames = map[string]bool{
	"bootstrap_ci":            true,
	"ice":                     true,
	"lisa_cluster_map":        true,
	"pipeline_dag":            true,
	"quantile_classification": true,
	"zscore":                  true,
}

// handleGetVideoCaptions returns overlay captions for a video.
func (p *PolicyPlugin) handleGetVideoCaptions(c *gin.Context) {
	videoName := c.Param("name")
	if videoName == "" || len(videoName) > 64 {
		badRequest(c, "A video name is required.")
		return
	}
	if !videoNames[videoName] {
		abortError(c, http.StatusNotFound, CodeNotFound, "No video has that name.", nil)
		return
	}

	geoid := c.Query("geoid")
	if geoid == "" {
		c.JSON(http.StatusOK, buildGenericCaptions(videoName))
		return
	}
	if !reGEOID.MatchString(geoid) {
		badRequest(c, "geoid must be a GEOID of 2, 5, 11 or 12 digits.")
		return
	}

	ctx := c.Request.Context()
	g, err := p.store.GetGeography(ctx, geoid)
	if err != nil {
		// Unknown place: generic captions, as before.
		c.JSON(http.StatusOK, buildGenericCaptions(videoName))
		return
	}

	stateGEOID := geoid[:2]
	inds, err := p.store.QueryIndicators(ctx, store.IndicatorQuery{
		GEOIDs:     []string{geoid, stateGEOID},
		LatestOnly: true,
	})
	if err != nil {
		inds = nil
	}

	vc := videoContext{
		countyName: g.Name,
		stateName:  stateNameFor(geoid),
		county:     lookup(inds, geoid),
		state:      lookup(inds, stateGEOID),
		countyZ:    func(string) *float64 { return nil },
	}

	// Real z-scores among the state's counties, for the z-score video only.
	if videoName == "zscore" && len(geoid) == 5 {
		zVars := []string{"poverty_rate", "median_household_income"}
		counties, cerr := p.store.QueryGeographies(ctx, store.GeoQuery{
			Level: geo.County, StateFIPS: stateGEOID, Limit: 1000,
		})
		if cerr == nil && len(counties) > 1 {
			ids := make([]string, len(counties))
			for i, cg := range counties {
				ids[i] = cg.GEOID
			}
			cinds, ierr := p.store.QueryIndicators(ctx, store.IndicatorQuery{
				GEOIDs: ids, VariableIDs: zVars, LatestOnly: true,
			})
			if ierr == nil {
				zs := map[string]*float64{}
				for _, v := range zVars {
					vals := make([]*float64, len(ids))
					idx := -1
					for i, id := range ids {
						if id == geoid {
							idx = i
						}
						for _, ind := range cinds {
							if ind.GEOID == id && ind.VariableID == v {
								vals[i] = ind.Value
							}
						}
					}
					if idx >= 0 {
						if z := stats.ZScore(vals); idx < len(z) {
							zs[v] = z[idx]
						}
					}
				}
				vc.countyZ = func(v string) *float64 { return zs[v] }
				vc.nCounty = len(ids)
			}
		}
	}

	var lisaProfile *store.LISACountyProfile
	if videoName == "lisa_cluster_map" {
		lisaProfile, _ = p.store.QueryLISACountyProfile(ctx, geoid)
	}

	c.JSON(http.StatusOK, buildPersonalizedCaptions(videoName, geoid, vc, lisaProfile))
}

// buildGenericCaptions returns captions with no county data.
func buildGenericCaptions(videoName string) VideoCaptionResponse {
	return VideoCaptionResponse{
		VideoName:    videoName,
		Fallback:     true,
		OverlayStats: []VideoOverlayStat{},
		Captions:     genericCaptionsForVideo(videoName),
	}
}

func buildPersonalizedCaptions(videoName, geoid string, vc videoContext, lisaProfile *store.LISACountyProfile) VideoCaptionResponse {
	resp := VideoCaptionResponse{
		VideoName:  videoName,
		GEOID:      geoid,
		CountyName: vc.countyName,
	}
	switch videoName {
	case "zscore":
		resp.OverlayStats = buildZScoreOverlay(vc)
		resp.Captions = buildZScoreCaptions(vc)
	case "ice":
		resp.OverlayStats = buildICEOverlay(vc)
		resp.Captions = buildICECaptions(vc)
	case "lisa_cluster_map":
		resp.OverlayStats = buildLISAOverlay(lisaProfile)
		resp.Captions = buildLISACaptions(vc.countyName, lisaProfile)
	default:
		resp.OverlayStats = []VideoOverlayStat{}
		resp.Captions = genericCaptionsForVideo(videoName)
	}
	if resp.OverlayStats == nil {
		resp.OverlayStats = []VideoOverlayStat{}
	}
	return resp
}

// ── Overlays ────────────────────────────────────────────────────────────────

func pct(v float64) string { return fmt.Sprintf("%.1f%%", v) }

func buildZScoreOverlay(vc videoContext) []VideoOverlayStat {
	var out []VideoOverlayStat
	add := func(label, id string, format func(float64) string) {
		v := vc.county(id)
		if v == nil {
			return
		}
		st := VideoOverlayStat{Label: label, Value: format(*v)}
		if sv := vc.state(id); sv != nil {
			st.Comparison = vc.stateName + ": " + format(*sv)
		}
		out = append(out, st)
	}
	add("Poverty rate", "poverty_rate", pct)
	add("Median household income", "median_household_income", formatMoney)
	add("Uninsured", "uninsured_rate", pct)
	return out
}

func buildICEOverlay(vc videoContext) []VideoOverlayStat {
	ice, pocPct, povPct, ok := iceFromShares(vc.county("total_population"), whiteShare(vc.county), vc.county("poverty_rate"))
	if !ok {
		return nil
	}
	_, statePOC, statePov, stateOK := iceFromShares(vc.state("total_population"), whiteShare(vc.state), vc.state("poverty_rate"))
	poc := VideoOverlayStat{Label: "People of color", Value: pct(pocPct)}
	pov := VideoOverlayStat{Label: "Poverty rate", Value: pct(povPct)}
	if stateOK {
		poc.Comparison = vc.stateName + ": " + pct(statePOC)
		pov.Comparison = vc.stateName + ": " + pct(statePov)
	}
	return []VideoOverlayStat{
		{Label: "ICE (-1 to +1)", Value: fmt.Sprintf("%.3f", ice), Accent: true},
		poc,
		pov,
	}
}

func buildLISAOverlay(lisaProfile *store.LISACountyProfile) []VideoOverlayStat {
	var out []VideoOverlayStat
	if lisaProfile == nil {
		return out
	}
	out = append(out, VideoOverlayStat{Label: "Tracts analysed", Value: formatInt(lisaProfile.TotalTracts)})
	for _, e := range lisaProfile.Clusters {
		out = append(out, VideoOverlayStat{
			Label:  "Cluster " + e.Cluster,
			Value:  formatInt(e.Count) + " tracts",
			Accent: e.Cluster == "HH" || e.Cluster == "LL",
		})
	}
	return out
}

// ── Captions ────────────────────────────────────────────────────────────────

func aboveBelow(v, ref float64) string {
	switch {
	case v > ref:
		return "above"
	case v < ref:
		return "below"
	}
	return "equal to"
}

func buildZScoreCaptions(vc videoContext) []VideoCaption {
	caps := []VideoCaption{
		{Text: "The z-score tells us how far a county is from the average of the state's counties.", StartSec: 0, EndSec: 4},
		{Text: "It is measured in standard deviations: a score of 0 means exactly average.", StartSec: 4, EndSec: 8},
	}
	if z := vc.countyZ("poverty_rate"); vc.countyName != "" && z != nil {
		caps = append(caps, VideoCaption{
			Text: fmt.Sprintf("%s's poverty rate has a z-score of %.1f among %s's %d counties.",
				vc.countyName, *z, vc.stateName, vc.nCounty),
			StartSec: 8, EndSec: 13, AccentText: vc.countyName,
		})
	} else {
		caps = append(caps, VideoCaption{Text: "Each county's position on the distribution shows where it stands.", StartSec: 8, EndSec: 13})
	}
	if inc := vc.county("median_household_income"); vc.countyName != "" && inc != nil {
		text := fmt.Sprintf("%s's median household income is %s.", vc.countyName, formatMoney(*inc))
		if sv := vc.state("median_household_income"); sv != nil {
			text = fmt.Sprintf("%s's median household income is %s, %s %s's %s.",
				vc.countyName, formatMoney(*inc), aboveBelow(*inc, *sv), vc.stateName, formatMoney(*sv))
		}
		caps = append(caps, VideoCaption{Text: text, StartSec: 13, EndSec: 19, AccentText: vc.countyName})
	}
	return caps
}

func buildICECaptions(vc videoContext) []VideoCaption {
	caps := []VideoCaption{
		{Text: "ICE, the Index of Concentration at the Extremes, runs from -1 to +1.", StartSec: 0, EndSec: 5},
	}
	ice, pocPct, povPct, ok := iceFromShares(vc.county("total_population"), whiteShare(vc.county), vc.county("poverty_rate"))
	if vc.countyName != "" && ok {
		caps = append(caps,
			VideoCaption{
				Text:       fmt.Sprintf("%s's ICE value is %.3f, on the scale from -1 to +1.", vc.countyName, ice),
				StartSec:   5,
				EndSec:     11,
				AccentText: vc.countyName,
			},
			VideoCaption{
				Text:       fmt.Sprintf("It combines two measures: %s people of color and a %s poverty rate.", pct(pocPct), pct(povPct)),
				StartSec:   11,
				EndSec:     17,
				AccentText: pct(pocPct) + " people of color",
			},
		)
	} else {
		caps = append(caps, VideoCaption{Text: "It combines two measures: the share of people of color and the poverty rate.", StartSec: 5, EndSec: 11})
	}
	return caps
}

// lisaMeaning describes each cluster type by its values, not by judging them.
var lisaMeaning = map[string]string{
	"HH": "High-High: high values next to high values",
	"LL": "Low-Low: low values next to low values",
	"HL": "High-Low: a high value among low values",
	"LH": "Low-High: a low value among high values",
}

func buildLISACaptions(countyName string, lisaProfile *store.LISACountyProfile) []VideoCaption {
	caps := []VideoCaption{
		{Text: "LISA, Local Indicators of Spatial Association, finds geographic clusters.", StartSec: 0, EndSec: 5},
	}
	if countyName != "" && lisaProfile != nil {
		parts := make([]string, 0, len(lisaProfile.Clusters))
		for _, e := range lisaProfile.Clusters {
			parts = append(parts, fmt.Sprintf("%s (%s)", e.Cluster, formatInt(e.Count)))
		}
		summary := strings.Join(parts, ", ")
		if summary == "" {
			summary = "no significant clusters"
		}
		caps = append(caps, VideoCaption{
			Text:       fmt.Sprintf("%s: %s tracts analysed. Clusters: %s.", countyName, formatInt(lisaProfile.TotalTracts), summary),
			StartSec:   5,
			EndSec:     12,
			AccentText: countyName,
		})
		dominant, maxCount := "", 0
		for _, e := range lisaProfile.Clusters {
			if e.Count > maxCount {
				maxCount, dominant = e.Count, e.Cluster
			}
		}
		if m, ok := lisaMeaning[dominant]; ok {
			caps = append(caps, VideoCaption{
				Text:       fmt.Sprintf("Most common pattern: %s.", m),
				StartSec:   12,
				EndSec:     18,
				AccentText: dominant,
			})
		}
	} else {
		caps = append(caps,
			VideoCaption{Text: "Each tract is classified by how it relates to its neighbors.", StartSec: 5, EndSec: 11},
			VideoCaption{Text: "High-High and Low-Low are clusters. High-Low and Low-High are outliers.", StartSec: 11, EndSec: 17},
		)
	}
	return caps
}

func genericCaptionsForVideo(videoName string) []VideoCaption {
	switch videoName {
	case "zscore":
		return []VideoCaption{
			{Text: "The z-score tells us how far a county is from the average of the state's counties.", StartSec: 0, EndSec: 4},
			{Text: "It is measured in standard deviations: a score of 0 means exactly average.", StartSec: 4, EndSec: 8},
			{Text: "Select a county to see where it falls on this distribution.", StartSec: 8, EndSec: 13},
			{Text: "A z-score of +1.5 means one and a half standard deviations above the average.", StartSec: 13, EndSec: 18},
		}
	case "ice":
		return []VideoCaption{
			{Text: "ICE, the Index of Concentration at the Extremes, runs from -1 to +1.", StartSec: 0, EndSec: 5},
			{Text: "It combines two measures: the share of people of color and the poverty rate.", StartSec: 5, EndSec: 11},
			{Text: "Select a county to see its value and the two measures behind it.", StartSec: 11, EndSec: 17},
		}
	case "lisa_cluster_map":
		return []VideoCaption{
			{Text: "LISA, Local Indicators of Spatial Association, finds geographic clusters.", StartSec: 0, EndSec: 5},
			{Text: "Each tract is classified by how it relates to its neighbors.", StartSec: 5, EndSec: 11},
			{Text: "High-High and Low-Low are clusters. High-Low and Low-High are outliers.", StartSec: 11, EndSec: 17},
		}
	default:
		// No captions are written for this video. An empty list, rather than
		// "Select a county to see its own data", which was shown even with a
		// county selected and promised data that never came.
		return []VideoCaption{}
	}
}
