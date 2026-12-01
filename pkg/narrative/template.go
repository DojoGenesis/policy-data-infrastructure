package narrative

import (
	"fmt"
	"html/template"
	"math"
	"strings"
)

// FuncMap is the set of custom template functions available in all narrative templates.
var FuncMap = template.FuncMap{
	"formatCurrency": formatCurrency,
	"formatPct":      formatPct,
	"formatOrdinal":  formatOrdinal,
	"formatRate":     formatRate,
	"formatInt":      formatInt,
	"severity":       severityClass,
	"tierColor":      tierColor,     // Deprecated: use factorColor
	"tierLabel":      tierLabel,     // Deprecated: use factorLabel
	"hasData":        hasData,
	"upper":          strings.ToUpper,
	"lower":          strings.ToLower,
	"join":           strings.Join,
	"add":            func(a, b int) int { return a + b },
	"sub":            func(a, b int) int { return a - b },
	"safeHTML":       func(s string) template.HTML { return template.HTML(s) }, //nolint:gosec
	// Factor-based helpers (replace tier-based)
	"factorLabel":         factorLabel,
	"factorColor":         factorColor,
	"factorSeverityClass": factorSeverityClass,
	"derefFloat":          derefFloat,
	"formatOrdinalFloat":  formatOrdinalFloat,
}

// formatCurrency renders a *float64 as a US dollar amount, e.g. "$52,000".
// Returns "—" if the pointer is nil.
func formatCurrency(v *float64) string {
	if v == nil {
		return "—"
	}
	n := int(math.Round(*v))
	return "$" + commaSep(n)
}

// formatPct renders a *float64 as a percentage with one decimal, e.g. "23.4%".
// Returns "—" if the pointer is nil.
func formatPct(v *float64) string {
	if v == nil {
		return "—"
	}
	return fmt.Sprintf("%.1f%%", *v)
}

// formatOrdinal renders a *float64 percentile as an ordinal string, e.g. "87th".
// A percentile cannot leave [0, 100], so values outside are clamped; nil,
// NaN and ±Inf render as "—".
func formatOrdinal(v *float64) string {
	if v == nil {
		return "—"
	}
	return formatOrdinalFloat(*v)
}

// formatRate renders a *float64 as a rate "per 100", e.g. "1.2 per 100".
// Returns "—" if the pointer is nil.
func formatRate(v *float64) string {
	if v == nil {
		return "—"
	}
	return fmt.Sprintf("%.1f per 100", *v)
}

// formatInt renders a *float64 as a comma-separated integer, e.g. "52,000".
// Returns "—" if nil.
func formatInt(v *float64) string {
	if v == nil {
		return "—"
	}
	return commaSep(int(math.Round(*v)))
}

// severityClass maps a tier name to a CSS severity class: "critical", "warning",
// "neutral", or "positive".
func severityClass(tier string) string {
	switch strings.ToLower(tier) {
	case "very_high", "critical":
		return "critical"
	case "high":
		return "warning"
	case "moderate":
		return "neutral"
	case "low", "on_track", "minimal":
		return "positive"
	default:
		return "neutral"
	}
}

// tierColor maps a tier to its CSS variable name (for inline style use).
// Returns template.CSS so html/template does not escape it as ZgotmplZ.
func tierColor(tier string) template.CSS {
	switch strings.ToLower(tier) {
	case "very_high", "critical":
		return "var(--red)"
	case "high":
		return "var(--amber)"
	case "moderate":
		return "var(--teal)"
	case "low", "on_track", "minimal":
		return "var(--green)"
	default:
		return "var(--slate)"
	}
}

// PercentileBand is one band of the five-band percentile scale a ranked
// analysis (composite_index) is shown on. compositeBands is the single
// table behind both the band names on each chapter (tierLabel) and the
// scale the brief's introduction states (Document.Bands), so the two cannot
// disagree. The cutoffs match stats.AssignTiers' composite tiers
// (very_high >= 0.80, high >= 0.60, moderate >= 0.40, low >= 0.20).
//
// The names are neutral on purpose: nothing stored says whether a higher
// composite score means more need or less, so a band says where a place
// ranks, not whether that is good or bad.
type PercentileBand struct {
	Tier  string  // stored tier name, e.g. "very_high"
	Min   float64 // lower bound, inclusive, 0-100
	Label string  // e.g. "Top 20%"
	Range string  // e.g. "80th to 100th percentile"
}

var compositeBands = []PercentileBand{
	{Tier: "very_high", Min: 80, Label: "Top 20%", Range: "80th to 100th percentile"},
	{Tier: "high", Min: 60, Label: "60th to 80th percentile", Range: "60th up to the 80th percentile"},
	{Tier: "moderate", Min: 40, Label: "40th to 60th percentile", Range: "40th up to the 60th percentile"},
	{Tier: "low", Min: 20, Label: "20th to 40th percentile", Range: "20th up to the 40th percentile"},
	{Tier: "minimal", Min: 0, Label: "Bottom 20%", Range: "below the 20th percentile"},
}

// bandTier returns the composite tier name for a 0-100 percentile.
func bandTier(pct float64) string {
	for _, b := range compositeBands {
		if pct >= b.Min {
			return b.Tier
		}
	}
	return compositeBands[len(compositeBands)-1].Tier
}

// tierLabel maps a tier to a human-readable label. Composite tiers use the
// neutral percentile bands above. "critical" and "on_track" belong to a
// different (non-composite) tiering and keep their own names.
func tierLabel(tier string) string {
	t := strings.ToLower(tier)
	for _, b := range compositeBands {
		if b.Tier == t {
			return b.Label
		}
	}
	switch t {
	case "critical":
		return "Critical"
	case "on_track":
		return "On Track"
	default:
		return tier
	}
}

// hasData returns true if the *float64 pointer is non-nil.
func hasData(v *float64) bool {
	return v != nil
}

// ─── Helpers ───────────────────────────────────────────────────────────────────

// commaSep formats an integer with comma separators for thousands.
func commaSep(n int) string {
	negative := n < 0
	if negative {
		n = -n
	}
	s := fmt.Sprintf("%d", n)
	// Insert commas every 3 digits from the right.
	result := make([]byte, 0, len(s)+len(s)/3)
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			result = append(result, ',')
		}
		result = append(result, byte(c))
	}
	if negative {
		return "-" + string(result)
	}
	return string(result)
}

// ordinal converts an integer to its English ordinal representation:
// 1st 2nd 3rd 4th ... 11th 12th 13th ... 21st 22nd 23rd ... 101st 111th.
func ordinal(n int) string {
	m := n
	if m < 0 {
		m = -m
	}
	suffix := "th"
	switch m % 100 {
	case 11, 12, 13:
		// 11th, 12th, 13th
	default:
		switch m % 10 {
		case 1:
			suffix = "st"
		case 2:
			suffix = "nd"
		case 3:
			suffix = "rd"
		}
	}
	return fmt.Sprintf("%d%s", n, suffix)
}

// ─── Factor-based helpers ─────────────────────────────────────────────────────

// factorLabel converts a snake_case factor name to a display label.
// e.g. "economic_distress" → "Economic Distress"
func factorLabel(name string) string {
	parts := strings.Split(name, "_")
	for i, p := range parts {
		if len(p) > 0 {
			parts[i] = strings.ToUpper(p[:1]) + p[1:]
		}
	}
	return strings.Join(parts, " ")
}

// factorColor maps a factor percentile to a CSS color variable.
func factorColor(_ string, percentile float64) template.CSS {
	switch {
	case percentile >= 80:
		return "var(--red)"
	case percentile >= 60:
		return "var(--amber)"
	case percentile >= 40:
		return "var(--teal)"
	default:
		return "var(--green)"
	}
}

// factorSeverityClass maps a factor percentile to a CSS severity class.
func factorSeverityClass(percentile float64) string {
	switch {
	case percentile >= 80:
		return "critical"
	case percentile >= 60:
		return "warning"
	case percentile >= 40:
		return "neutral"
	default:
		return "positive"
	}
}

// derefFloat safely dereferences a *float64 for template use. Returns 0 if nil.
func derefFloat(v *float64) float64 {
	if v == nil {
		return 0
	}
	return *v
}

// formatOrdinalFloat formats a float64 percentile as an ordinal string,
// clamped to [0, 100]; NaN and ±Inf render as "—".
func formatOrdinalFloat(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "—"
	}
	return ordinal(int(math.Round(clampPct(v))))
}
