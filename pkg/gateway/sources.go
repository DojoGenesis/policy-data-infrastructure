package gateway

import (
	"context"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/DojoGenesis/policy-data-infrastructure/pkg/store"
)

// ── Data coverage, computed from the database ──────────────────────────────
//
// GET /sources and GET /variables report what the database actually holds
// (contract 5): each source's status and variable count, and for each
// variable the geography levels that have at least one non-null latest value.
// Nothing here is a hard-coded count. The one scan that answers "which
// levels hold data" (QueryIndicators over the latest view, ~60k rows) is
// cached for coverageTTL so a busy page does not repeat it per request.

const coverageTTL = 5 * time.Minute

// sourceInfo is descriptive text about a source the platform knows how to
// ingest, keyed by its database id (indicator_sources.source_id). It holds
// no counts or status: those always come from the database.
type sourceInfo struct {
	Name        string
	Type        string // "api" or "file"
	Description string
}

var knownSources = map[string]sourceInfo{
	"acs-5yr":       {"US Census Bureau ACS", "api", "American Community Survey 5-year estimates via the Census API"},
	"cdc-places":    {"CDC PLACES", "api", "CDC PLACES local health measures"},
	"cdc-svi":       {"CDC/ATSDR Social Vulnerability Index", "file", "CDC/ATSDR Social Vulnerability Index (SVI)"},
	"usda-food":     {"USDA Food Access", "api", "USDA Food Access Research Atlas"},
	"fbi-nibrs":     {"FBI NIBRS", "api", "FBI National Incident-Based Reporting System crime data"},
	"fcc-broadband": {"FCC Broadband", "file", "FCC broadband access data"},
	"bls-laus":      {"Bureau of Labor Statistics", "api", "BLS Local Area Unemployment Statistics"},
	"hud-chas":      {"HUD CHAS", "api", "HUD Comprehensive Housing Affordability Strategy data"},
	"epa-ejscreen":  {"EPA EJScreen", "api", "EPA Environmental Justice screening tool"},
}

// retiredSources are sources whose publisher took them down. They are listed
// with status "retired" even when no variable from them is catalogued, so the
// site can say plainly that they are not live.
var retiredSources = map[string]string{
	"epa-ejscreen": "The EPA took EJScreen offline on February 5, 2025. It is not a live source here.",
}

// coverage is one computed snapshot.
type coverage struct {
	at             time.Time
	levelsByVar    map[string][]string // variable_id -> levels with data, sorted county, tract
	sourceHasData  map[string]bool
	levelsBySource map[string][]string
}

type coverageCache struct {
	mu   sync.Mutex
	snap *coverage
}

// levelOfGEOID maps a GEOID length to a level name; only counties and tracts
// are reported (contract 5).
func levelOfGEOID(g string) string {
	switch len(g) {
	case 5:
		return "county"
	case 11:
		return "tract"
	}
	return ""
}

// get returns a snapshot no older than coverageTTL, computing one if needed.
func (cc *coverageCache) get(ctx context.Context, s store.Store, vars []store.VariableMeta) (*coverage, error) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if cc.snap != nil && time.Since(cc.snap.at) < coverageTTL {
		return cc.snap, nil
	}
	// An empty filter returns every latest row (QueryIndicators adds no WHERE
	// clause when GEOIDs and VariableIDs are empty).
	inds, err := s.QueryIndicators(ctx, store.IndicatorQuery{LatestOnly: true})
	if err != nil {
		return nil, err
	}
	have := map[string]map[string]bool{}
	for _, ind := range inds {
		if ind.Value == nil {
			continue
		}
		lvl := levelOfGEOID(ind.GEOID)
		if lvl == "" {
			continue
		}
		m := have[ind.VariableID]
		if m == nil {
			m = map[string]bool{}
			have[ind.VariableID] = m
		}
		m[lvl] = true
	}
	snap := &coverage{
		at:             time.Now(),
		levelsByVar:    map[string][]string{},
		sourceHasData:  map[string]bool{},
		levelsBySource: map[string][]string{},
	}
	srcLevels := map[string]map[string]bool{}
	for _, v := range vars {
		lv := orderedLevels(have[v.VariableID])
		snap.levelsByVar[v.VariableID] = lv
		if len(lv) > 0 && v.SourceID != "" {
			snap.sourceHasData[v.SourceID] = true
			if srcLevels[v.SourceID] == nil {
				srcLevels[v.SourceID] = map[string]bool{}
			}
			for _, l := range lv {
				srcLevels[v.SourceID][l] = true
			}
		}
	}
	for id, m := range srcLevels {
		snap.levelsBySource[id] = orderedLevels(m)
	}
	cc.snap = snap
	return snap, nil
}

func orderedLevels(m map[string]bool) []string {
	out := []string{}
	for _, l := range []string{"county", "tract"} {
		if m[l] {
			out = append(out, l)
		}
	}
	return out
}

// ── GET /variables ───────────────────────────────────────────────────────────

// unitValueRange maps a unit to the value_range GET /variables reports for
// it (seam S6). Any unit not listed (per_1000_households, ratio, index, an
// empty unit) has no claimed range and the field is omitted: a rate per
// 1,000 households can exceed 1,000.
var unitValueRange = map[string]string{
	"percent":       "0-100",
	"%":             "0-100",
	"percent_share": "0-1",
	"percentile":    "0-1",
	"flag":          "0/1",
	"count":         "unbounded",
	"dollars":       "unbounded",
	"$":             "unbounded",
	"rate_per_100k": "unbounded",
}

// handleListVariables returns the indicator_meta catalog with source info and,
// for each variable, levels_with_data (contract 5).
func (p *PolicyPlugin) handleListVariables(c *gin.Context) {
	// limit/offset are validated like every other list (400 invalid_paging),
	// but the catalog is small and not paged: a valid request gets every row
	// (pages send ?limit=1000).
	if _, _, ok := queryPaging(c, 50); !ok {
		return
	}
	ctx := c.Request.Context()
	vars, err := p.store.QueryVariables(ctx)
	if err != nil {
		internalError(c, err)
		return
	}
	cov, err := p.coverage.get(ctx, p.store, vars)
	if err != nil {
		internalError(c, err)
		return
	}

	items := make([]VariableResponse, 0, len(vars))
	for _, v := range vars {
		lv := cov.levelsByVar[v.VariableID]
		if lv == nil {
			lv = []string{}
		}
		items = append(items, VariableResponse{
			ID:             v.VariableID,
			VariableID:     v.VariableID,
			ValueRange:     unitValueRange[v.Unit],
			Name:           v.Name,
			Description:    v.Description,
			Unit:           v.Unit,
			Direction:      normalizeDirection(v.Direction),
			SourceID:       v.SourceID,
			SourceName:     v.SourceName,
			LevelsWithData: lv,
		})
	}

	c.JSON(http.StatusOK, VariableListResponse{
		Variables: items,
		Total:     len(items),
		Count:     len(items),
	})
}

// ── GET /sources ─────────────────────────────────────────────────────────────

// handleListSources lists the data sources registered in the database (those
// with at least one catalogued variable), plus any retired source, each with
// status, variables (count), levels with data and a note (contract 5).
//
// The list used to be a hard-coded catalog of nine ingest adapters
// (census, tiger, hud, epa, ...) regardless of what the database held, which
// is how the site came to claim nine sources with four holding data and
// EJScreen listed as live. Field names are unchanged; ids are now the
// database's source ids (only about.html reads this list, by name and
// description, and uses id only as a render key).
//
// Top-level fields: sources_with_data comes from the store's own count
// (unchanged meaning); sources_loaded counts distinct sources with a
// catalogued variable. When a lookup fails, the *_ok flag says the matching
// figure is a fallback, as before, and the endpoint still answers.
func (p *PolicyPlugin) handleListSources(c *gin.Context) {
	// Paging is validated, not applied: the list is short and not paged.
	if _, _, ok := queryPaging(c, 50); !ok {
		return
	}
	ctx := c.Request.Context()

	sources := []SourceResponse{}
	sourcesLoaded := 0
	sourcesLoadedOK := true

	vars, err := p.store.QueryVariables(ctx)
	if err != nil {
		log.Printf("gateway: GET /sources: QueryVariables: %v", err)
		sourcesLoadedOK = false
	} else {
		var cov *coverage
		if cv, cerr := p.coverage.get(ctx, p.store, vars); cerr != nil {
			log.Printf("gateway: GET /sources: coverage scan: %v", cerr)
		} else {
			cov = cv
		}

		type agg struct {
			name  string
			count int
		}
		bySource := map[string]*agg{}
		order := []string{}
		for _, v := range vars {
			if v.SourceID == "" {
				continue
			}
			a := bySource[v.SourceID]
			if a == nil {
				a = &agg{name: v.SourceName}
				bySource[v.SourceID] = a
				order = append(order, v.SourceID)
			}
			a.count++
		}
		sourcesLoaded = len(bySource)

		// Retired sources are listed on purpose even with no catalogued
		// variable: QueryVariables is an inner join, so EJScreen (no meta
		// rows) would otherwise vanish instead of being marked retired.
		for id := range retiredSources {
			if bySource[id] == nil {
				bySource[id] = &agg{}
				order = append(order, id)
			}
		}
		sort.Strings(order)

		for _, id := range order {
			a := bySource[id]
			info := knownSources[id]
			name := a.name
			if name == "" {
				name = info.Name
			}
			if name == "" {
				name = id
			}
			levels := []string{}
			status := "not_loaded"
			note := "Catalogued, but no data is loaded for it yet."
			if cov != nil && cov.sourceHasData[id] {
				status = "loaded"
				levels = cov.levelsBySource[id]
				note = "Data is loaded for " + joinLevels(levels) + "."
			} else if cov == nil {
				status = "not_loaded"
				note = "Coverage could not be checked just now."
			}
			if retiredNote, ok := retiredSources[id]; ok {
				status = "retired"
				note = retiredNote
			}
			sources = append(sources, SourceResponse{
				ID:          id,
				Name:        name,
				Type:        info.Type,
				Levels:      levels,
				Description: info.Description,
				Status:      status,
				Variables:   a.count,
				Note:        note,
			})
		}
	}

	// sources_with_data: the store's own count of sources with at least one
	// stored row. Returned unchanged; a disagreement with the coverage scan
	// is logged, not fatal.
	sourcesWithData := 0
	sourcesWithDataOK := true
	if n, err := p.store.CountSourcesWithData(ctx); err != nil {
		log.Printf("gateway: GET /sources: CountSourcesWithData: %v", err)
		sourcesWithDataOK = false
	} else {
		sourcesWithData = n
		loaded := 0
		for _, s := range sources {
			if s.Status == "loaded" {
				loaded++
			}
		}
		if sourcesLoadedOK && loaded != n {
			log.Printf("gateway: GET /sources: sources_with_data=%d but %d sources have non-null latest values", n, loaded)
		}
	}

	c.JSON(http.StatusOK, gin.H{
		"sources":              sources,
		"total":                len(sources),
		"count":                len(sources),
		"sources_loaded":       sourcesLoaded,
		"sources_loaded_ok":    sourcesLoadedOK,
		"sources_with_data":    sourcesWithData,
		"sources_with_data_ok": sourcesWithDataOK,
	})
}

func joinLevels(l []string) string {
	plural := map[string]string{"county": "counties", "tract": "tracts"}
	names := make([]string, len(l))
	for i, v := range l {
		names[i] = plural[v]
		if names[i] == "" {
			names[i] = v
		}
	}
	switch len(names) {
	case 0:
		return "no level"
	case 1:
		return names[0]
	default:
		return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
	}
}
