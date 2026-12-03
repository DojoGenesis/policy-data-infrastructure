package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"log"
	"math"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/DojoGenesis/policy-data-infrastructure/pkg/geo"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/htmlcraft"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/narrative"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/stats"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/store"
)

// ── GET /geographies ────────────────────────────────────────────────────────

// handleListGeographies lists geographies with optional query-parameter filters.
//
// Query params: level, parent_geoid, state_fips, name, limit (default 50),
// offset, include_retired, retired_only.
//
// Retired geographies — rows superseded by a later census vintage but retained
// for their historical indicator data — are excluded by default, so the counts
// this endpoint reports describe the current world (e.g. level=tract yields the
// 1,542 tracts the map draws, not the 1,669 rows the table holds). Temporal
// callers opt in with include_retired=true, or isolate the historical set with
// retired_only=true. See ADR-012 §Integration 5.
func (p *PolicyPlugin) handleListGeographies(c *gin.Context) {
	q := store.GeoQuery{
		Limit:  50,
		Offset: 0,
	}

	if lvl := c.Query("level"); lvl != "" {
		l, err := geo.LevelFromString(lvl)
		if err != nil {
			badRequest(c, "level must be one of state, county, tract, block_group.")
			return
		}
		q.Level = l
	}
	q.ParentGEOID = c.Query("parent_geoid")
	q.StateFIPS = c.Query("state_fips")
	q.NameSearch = c.Query("name")
	if cf, present := c.GetQuery("county_fips"); present {
		if !reCountyFIPS.MatchString(cf) {
			badRequest(c, msgCountyFIPS)
			return
		}
		q.CountyFIPS = cf
	}
	var ok bool
	if q.IncludeRetired, ok = queryBool(c, "include_retired"); !ok {
		return
	}
	if q.RetiredOnly, ok = queryBool(c, "retired_only"); !ok {
		return
	}

	limit, offset, ok := queryPaging(c, 50)
	if !ok {
		return
	}
	q.Limit, q.Offset = limit, offset

	geos, err := p.store.QueryGeographies(c.Request.Context(), q)
	if err != nil {
		internalError(c, err)
		return
	}

	// Total is the count of ALL rows matching the filters, not the size of this
	// page. Reporting len(items) capped pagination at the page size and made
	// clients that loop while offset < total stop early.
	total, err := p.store.CountGeographies(c.Request.Context(), q)
	if err != nil {
		internalError(c, err)
		return
	}

	items := make([]GeographyResponse, 0, len(geos))
	for _, g := range geos {
		items = append(items, p.geoFromStore(g, nil, nil))
	}

	c.JSON(http.StatusOK, GeographyListResponse{
		Items:  items,
		Total:  total,
		Count:  len(items),
		Limit:  q.Limit,
		Offset: q.Offset,
	})
}

// ── GET /geographies/:geoid ─────────────────────────────────────────────────

// handleGetGeography returns the full geography profile for a single GEOID,
// optionally embedding indicators and analysis scores.
//
// Query params: vintage, analysis_id (for scores).
func (p *PolicyPlugin) handleGetGeography(c *gin.Context) {
	geoid := c.Param("geoid")
	// A malformed analysis_id is a 400 before any query, not a 500 from the
	// database's uuid cast.
	if analysisID := c.Query("analysis_id"); analysisID != "" && !isUUID(analysisID) {
		abortError(c, http.StatusBadRequest, CodeInvalidID, msgInvalidUUID, nil)
		return
	}

	g, err := p.store.GetGeography(c.Request.Context(), geoid)
	if err != nil {
		storeError(c, err, "No geography has that GEOID.")
		return
	}

	// Optionally embed indicator data.
	var inds []store.Indicator
	vintage := c.Query("vintage")
	indQ := store.IndicatorQuery{
		GEOIDs:     []string{geoid},
		LatestOnly: vintage == "",
	}
	if vintage != "" {
		indQ.Vintage = vintage
		indQ.Vintages = parseCSV(vintage)
	}
	inds, err = p.store.QueryIndicators(c.Request.Context(), indQ)
	if err != nil {
		internalError(c, err)
		return
	}

	// Optionally embed analysis scores.
	var scores []store.AnalysisScore
	if analysisID := c.Query("analysis_id"); analysisID != "" {
		scores, err = p.store.QueryAnalysisScores(c.Request.Context(), analysisID, "")
		if err != nil {
			internalError(c, err)
			return
		}
		// Filter to this GEOID only.
		filtered := scores[:0]
		for _, s := range scores {
			if s.GEOID == geoid {
				filtered = append(filtered, s)
			}
		}
		scores = filtered
	}

	c.JSON(http.StatusOK, p.geoFromStore(*g, inds, scores))
}

// ── GET /geographies/:geoid/children ───────────────────────────────────────

// handleGetChildren returns the immediate children of a geography in the
// hierarchy (e.g. tracts within a county).
//
// Query params: limit (default 200), offset.
func (p *PolicyPlugin) handleGetChildren(c *gin.Context) {
	geoid := c.Param("geoid")

	parent, err := p.store.GetGeography(c.Request.Context(), geoid)
	if err != nil {
		storeError(c, err, "No geography has that GEOID.")
		return
	}

	// Paging is validated like every other list (contract 9f); it used to
	// accept any value silently here.
	limit, offset, ok := queryPaging(c, 200)
	if !ok {
		return
	}

	includeRetired, ok := queryBool(c, "include_retired")
	if !ok {
		return
	}
	retiredOnly, ok := queryBool(c, "retired_only")
	if !ok {
		return
	}

	childLevel, ok := geo.ChildLevel(parent.Level)
	if !ok {
		c.JSON(http.StatusOK, GeographyListResponse{Items: []GeographyResponse{}, Total: 0, Count: 0, Limit: limit, Offset: offset})
		return
	}

	childQ := store.GeoQuery{
		Level:          childLevel,
		ParentGEOID:    geoid,
		IncludeRetired: includeRetired,
		RetiredOnly:    retiredOnly,
		Limit:          limit,
		Offset:         offset,
	}

	geos, err := p.store.QueryGeographies(c.Request.Context(), childQ)
	if err != nil {
		internalError(c, err)
		return
	}

	// Same pagination contract as GET /geographies: Total counts every matching
	// child, not just this page.
	total, err := p.store.CountGeographies(c.Request.Context(), childQ)
	if err != nil {
		internalError(c, err)
		return
	}

	items := make([]GeographyResponse, 0, len(geos))
	for _, g := range geos {
		items = append(items, p.geoFromStore(g, nil, nil))
	}

	c.JSON(http.StatusOK, GeographyListResponse{
		Items:  items,
		Total:  total,
		Count:  len(items),
		Limit:  limit,
		Offset: offset,
	})
}

// ── GET /geographies/:geoid/indicators ─────────────────────────────────────

// handleGetIndicators returns all indicators for a geography.
//
// Query params: variable_id (repeatable), vintage (comma-separated for multi-vintage), latest (bool, default true).
func (p *PolicyPlugin) handleGetIndicators(c *gin.Context) {
	geoid := c.Param("geoid")

	q := store.IndicatorQuery{
		GEOIDs:     []string{geoid},
		LatestOnly: true,
	}
	q.VariableIDs = c.QueryArray("variable_id")
	if v := c.Query("vintage"); v != "" {
		q.Vintage = v
		q.Vintages = parseCSV(v)
		q.LatestOnly = false
	}
	if raw := c.Query("latest"); raw != "" {
		latest, err := strconv.ParseBool(raw)
		if err != nil {
			badRequest(c, "latest must be true or false.")
			return
		}
		if !latest {
			q.LatestOnly = false
		}
	}

	inds, err := p.store.QueryIndicators(c.Request.Context(), q)
	if err != nil {
		internalError(c, err)
		return
	}
	if len(inds) == 0 && !p.geographyExists(c, geoid) {
		return
	}

	items := make([]IndicatorResponse, 0, len(inds))
	for _, ind := range inds {
		items = append(items, p.indicatorToResponse(ind))
	}

	c.JSON(http.StatusOK, gin.H{"geoid": geoid, "indicators": items, "total": len(items)})
}

// ── GET /geographies/:geoid/ranks ────────────────────────────────────────

// handleGetRanks returns the geography's percentile rank per variable among
// same-level peers — the dashboard's State Rank column, computed for real.
func (p *PolicyPlugin) handleGetRanks(c *gin.Context) {
	geoid := c.Param("geoid")
	ranks, err := p.store.QueryStateRanks(c.Request.Context(), geoid)
	if err != nil {
		internalError(c, err)
		return
	}
	if len(ranks) == 0 && !p.geographyExists(c, geoid) {
		return
	}
	c.JSON(http.StatusOK, gin.H{"geoid": geoid, "ranks": ranks, "total": len(ranks)})
}

// ── GET /geographies/:geoid/factors ──────────────────────────────────────

// handleGetFactors returns factor scores for a single geography.
func (p *PolicyPlugin) handleGetFactors(c *gin.Context) {
	geoid := c.Param("geoid")

	scores, err := p.store.QueryFactorScores(c.Request.Context(), geoid)
	if err != nil {
		internalError(c, err)
		return
	}
	if len(scores) == 0 && !p.geographyExists(c, geoid) {
		return
	}

	items := make([]FactorScoreResponse, 0, len(scores))
	for _, fs := range scores {
		items = append(items, FactorScoreResponse{
			GEOID:            fs.GEOID,
			FactorName:       fs.FactorName,
			FactorScore:      fs.FactorScore,
			FactorPercentile: fs.FactorPercentile,
			LoadingsJSON:     fs.LoadingsJSON,
			AnalysisVintage:  fs.AnalysisVintage,
		})
	}

	c.JSON(http.StatusOK, gin.H{"geoid": geoid, "factors": items, "total": len(items)})
}

// geographyExists is the check behind an empty answer on a geography
// sub-endpoint (seam S13): a known GEOID with no data stays 200 with an
// empty list, an unknown one is 404. It answers the request and returns
// false when the geography is missing or cannot be read.
func (p *PolicyPlugin) geographyExists(c *gin.Context, geoid string) bool {
	if _, err := p.store.GetGeography(c.Request.Context(), geoid); err != nil {
		storeError(c, err, msgNoGeography)
		return false
	}
	return true
}

const (
	msgNoGeography = "No geography has that GEOID."
	msgNoAnalysis  = "No analysis has that id."
)

// ── POST /query ─────────────────────────────────────────────────────────────

// handleQuery runs a flexible geography query with optional inline indicator
// embedding.
func (p *PolicyPlugin) handleQuery(c *gin.Context) {
	var req QueryRequest
	if !bindJSON(c, &req) {
		return
	}

	// Same paging rule as the GET lists (contract 9f). A negative offset
	// used to reach Postgres and come back as a 500 with its error text.
	limit, offset, ok := checkPaging(req.Limit, req.Offset, 50)
	if !ok {
		abortError(c, http.StatusBadRequest, CodeInvalidPaging, pagingMessage, nil)
		return
	}
	if req.CountyFIPS != "" && !reCountyFIPS.MatchString(req.CountyFIPS) {
		badRequest(c, msgCountyFIPS)
		return
	}
	varIDs, vintages, ok := queryVariablesAndVintages(c, req.VariableIDs, req.Vintage)
	if !ok {
		return
	}
	q := store.GeoQuery{
		ParentGEOID:    req.ParentGEOID,
		StateFIPS:      req.StateFIPS,
		CountyFIPS:     req.CountyFIPS,
		NameSearch:     req.NameSearch,
		IncludeRetired: req.IncludeRetired,
		RetiredOnly:    req.RetiredOnly,
		Limit:          limit,
		Offset:         offset,
	}
	if req.Level != "" {
		l, err := geo.LevelFromString(req.Level)
		if err != nil {
			badRequest(c, "level must be one of state, county, tract, block_group.")
			return
		}
		q.Level = l
	}

	geos, err := p.store.QueryGeographies(c.Request.Context(), q)
	if err != nil {
		internalError(c, err)
		return
	}

	total, err := p.store.CountGeographies(c.Request.Context(), q)
	if err != nil {
		internalError(c, err)
		return
	}

	items := make([]GeographyResponse, 0, len(geos))

	if len(req.VariableIDs) > 0 {
		// Fetch indicators for all matched GEOIDs in one query.
		geoids := make([]string, len(geos))
		for i, g := range geos {
			geoids[i] = g.GEOID
		}
		indQ := store.IndicatorQuery{
			GEOIDs:      geoids,
			VariableIDs: varIDs,
			Vintage:     req.Vintage,
			Vintages:    vintages,
			LatestOnly:  req.Vintage == "",
		}
		allInds, err := p.store.QueryIndicators(c.Request.Context(), indQ)
		if err != nil {
			internalError(c, err)
			return
		}
		// Index by GEOID.
		indsByGEO := make(map[string][]store.Indicator, len(geoids))
		for _, ind := range allInds {
			indsByGEO[ind.GEOID] = append(indsByGEO[ind.GEOID], ind)
		}
		for _, g := range geos {
			items = append(items, p.geoFromStore(g, indsByGEO[g.GEOID], nil))
		}
	} else {
		for _, g := range geos {
			items = append(items, p.geoFromStore(g, nil, nil))
		}
	}

	c.JSON(http.StatusOK, GeographyListResponse{
		Items:  items,
		Total:  total,
		Count:  len(items),
		Limit:  q.Limit,
		Offset: q.Offset,
	})
}

// ── POST /compare ───────────────────────────────────────────────────────────

// handleCompare returns a side-by-side comparison of two geographies with
// per-indicator difference calculations.
func (p *PolicyPlugin) handleCompare(c *gin.Context) {
	var req CompareRequest
	if !bindJSON(c, &req) {
		return
	}

	ctx := c.Request.Context()

	if !reGEOID.MatchString(req.GEOID1) || !reGEOID.MatchString(req.GEOID2) {
		badRequest(c, "geoid1 and geoid2 must be GEOIDs of 2, 5, 11 or 12 digits.")
		return
	}
	varIDs, vintages, ok := queryVariablesAndVintages(c, req.VariableIDs, req.Vintage)
	if !ok {
		return
	}
	g1, err := p.store.GetGeography(ctx, req.GEOID1)
	if err != nil {
		if isNotFound(err) {
			badRequest(c, "geoid1 does not name a known geography.")
			return
		}
		internalError(c, err)
		return
	}
	g2, err := p.store.GetGeography(ctx, req.GEOID2)
	if err != nil {
		if isNotFound(err) {
			badRequest(c, "geoid2 does not name a known geography.")
			return
		}
		internalError(c, err)
		return
	}

	indQ := store.IndicatorQuery{
		GEOIDs:      []string{req.GEOID1, req.GEOID2},
		VariableIDs: varIDs,
		Vintage:     req.Vintage,
		Vintages:    vintages,
		LatestOnly:  req.Vintage == "",
	}
	allInds, err := p.store.QueryIndicators(ctx, indQ)
	if err != nil {
		internalError(c, err)
		return
	}

	inds1 := make([]store.Indicator, 0)
	inds2 := make([]store.Indicator, 0)
	idx1 := make(map[string]store.Indicator)
	idx2 := make(map[string]store.Indicator)

	for _, ind := range allInds {
		key := ind.VariableID + "|" + ind.Vintage
		switch ind.GEOID {
		case req.GEOID1:
			inds1 = append(inds1, ind)
			idx1[key] = ind
		case req.GEOID2:
			inds2 = append(inds2, ind)
			idx2[key] = ind
		}
	}

	// Build difference list.
	seen := make(map[string]bool)
	var diffs []IndicatorDiffResponse
	for key, i1 := range idx1 {
		seen[key] = true
		i2, ok := idx2[key]
		d := IndicatorDiffResponse{
			VariableID: i1.VariableID,
			Vintage:    i1.Vintage,
			Value1:     i1.Value,
		}
		if ok {
			d.Value2 = i2.Value
		}
		if i1.Value != nil && ok && i2.Value != nil {
			diff := *i2.Value - *i1.Value
			d.Diff = &diff
			if *i1.Value != 0 {
				pct := diff / *i1.Value * 100
				d.PctDiff = &pct
			}
		}
		diffs = append(diffs, d)
	}
	for key, i2 := range idx2 {
		if seen[key] {
			continue
		}
		diffs = append(diffs, IndicatorDiffResponse{
			VariableID: i2.VariableID,
			Vintage:    i2.Vintage,
			Value2:     i2.Value,
		})
	}
	// The maps above iterate in random order; answer in a stable one.
	sort.Slice(diffs, func(i, j int) bool {
		if diffs[i].VariableID != diffs[j].VariableID {
			return diffs[i].VariableID < diffs[j].VariableID
		}
		return diffs[i].Vintage < diffs[j].Vintage
	})

	c.JSON(http.StatusOK, CompareResponse{
		Geography1:  p.geoFromStore(*g1, inds1, nil),
		Geography2:  p.geoFromStore(*g2, inds2, nil),
		Differences: diffs,
	})
}

// resolveScopeName returns a human-readable name for geoid, mirroring the
// lookup cmd/pdi/generate.go performs via store.GetGeography so that a
// narrative generated through the HTTP API gets the same title as one
// generated through the CLI for the same scope. This is the fix for the P0
// where every API-generated narrative rendered "Five Mornings in " with the
// county name missing — the handlers below built narrative.GenerateRequest
// without ever populating ScopeName.
//
// When geoid is empty (a caller supplied only an analysis_id), it first
// tries to recover a GEOID from the analysis record's ScopeGEOID.
//
// This never returns an error and never panics: a lookup failure (not
// found, a DB error, or an analysis/geoid that resolves to nothing at all)
// degrades to a fallback rather than blocking narrative generation — a
// narrative should still generate even when the scope name can't be
// resolved. When a GEOID is known but its name isn't, the GEOID itself is
// returned (e.g. "55025") since it's still more useful to a reader than a
// blank title and mirrors the CLI's own fallback-to-GEOID behavior. When
// nothing is known at all, "" is returned and pkg/narrative's
// Engine.Generate / defaultTitle substitute their own generic fallback so
// the title can never again render with a dangling "... in ".
func resolveScopeName(ctx context.Context, s store.Store, geoid, analysisID string) string {
	if geoid == "" && analysisID != "" {
		a, err := s.GetAnalysis(ctx, analysisID)
		if err != nil {
			log.Printf("gateway: resolveScopeName: GetAnalysis(%s): %v", analysisID, err)
		} else if a != nil {
			geoid = a.ScopeGEOID
		}
	}
	if geoid == "" {
		return ""
	}
	g, err := s.GetGeography(ctx, geoid)
	if err != nil {
		log.Printf("gateway: resolveScopeName: GetGeography(%s): %v", geoid, err)
		return geoid
	}
	if g == nil || g.Name == "" {
		return geoid
	}
	return g.Name
}

// ── POST /generate/narrative ────────────────────────────────────────────────

// handleGenerateNarrative generates a full HTML narrative using pkg/narrative
// engine with analysis scores for tier-based profile selection.
func (p *PolicyPlugin) handleGenerateNarrative(c *gin.Context) {
	var req NarrativeRequest
	if !bindJSON(c, &req) {
		return
	}

	if req.AnalysisID == "" {
		badRequest(c, "analysis_id is required.")
		return
	}
	if !isUUID(req.AnalysisID) {
		abortError(c, http.StatusBadRequest, CodeInvalidID, msgInvalidUUID, nil)
		return
	}
	if req.GEOID != "" && !reGEOID.MatchString(req.GEOID) {
		badRequest(c, "geoid must be a GEOID of 2, 5, 11 or 12 digits.")
		return
	}

	ctx := c.Request.Context()
	tmplName := req.Template
	if tmplName == "" {
		tmplName = "five_mornings"
	}
	if !narrativeTemplates[tmplName] {
		abortError(c, http.StatusNotFound, CodeNotFound, msgUnknownTemplate, nil)
		return
	}
	count := req.Count
	if count <= 0 {
		count = 5
	}
	// Bounded: a 100-byte request with count 1,000,000 returned 5 MB.
	if count > maxNarrativeProfiles {
		count = maxNarrativeProfiles
	}

	eng := narrative.NewEngine(p.store)
	if err := eng.LoadEmbeddedTemplates(); err != nil {
		log.Printf("gateway: LoadEmbeddedTemplates: %v", err)
	}

	doc, err := eng.Generate(ctx, narrative.GenerateRequest{
		Template:     tmplName,
		ScopeGEOID:   req.GEOID,
		ScopeName:    resolveScopeName(ctx, p.store, req.GEOID, req.AnalysisID),
		AnalysisID:   req.AnalysisID,
		ChapterCount: count,
	})
	if err != nil {
		storeError(c, err, "No brief can be written for that analysis.")
		return
	}

	html, err := eng.RenderHTML(doc)
	if err != nil {
		internalError(c, err)
		return
	}

	// If Accept header wants HTML, return it directly.
	if c.GetHeader("Accept") == "text/html" {
		c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(html))
		return
	}

	c.JSON(http.StatusOK, NarrativeResponse{
		GEOID:   req.GEOID,
		HTML:    html,
		Vintage: req.Vintage,
	})
}

// ── GET /generate/narrative/:analysis_id ────────────────────────────────────

// handleServeNarrative serves a Five Mornings narrative as a standalone HTML
// page. Any browser can view it at /v1/policy/generate/narrative/:analysis_id.
func (p *PolicyPlugin) handleServeNarrative(c *gin.Context) {
	analysisID, ok := requireUUIDParam(c, "analysis_id")
	if !ok {
		return
	}
	scope := c.DefaultQuery("scope", "")
	if scope != "" && !reGEOID.MatchString(scope) {
		badRequest(c, "scope must be a GEOID of 2, 5, 11 or 12 digits.")
		return
	}
	tmpl := c.DefaultQuery("template", "five_mornings")
	if !narrativeTemplates[tmpl] {
		abortError(c, http.StatusNotFound, CodeNotFound, msgUnknownTemplate, nil)
		return
	}
	// An unknown analysis is a 404 in the shared error shape (seam S13),
	// not a 200 brief about nothing. Checked after the cheap input checks.
	analysis, err := p.store.GetAnalysis(c.Request.Context(), analysisID)
	if err != nil {
		storeError(c, err, msgNoAnalysis)
		return
	}
	count := 5
	// The scope named in the heading: ?scope= when given, else the
	// analysis's own scope (already read above, so not fetched again).
	nameGEOID := scope
	if nameGEOID == "" && analysis != nil {
		nameGEOID = analysis.ScopeGEOID
	}

	ctx := c.Request.Context()
	eng := narrative.NewEngine(p.store)
	if err := eng.LoadEmbeddedTemplates(); err != nil {
		log.Printf("gateway: LoadEmbeddedTemplates: %v", err)
	}

	doc, err := eng.Generate(ctx, narrative.GenerateRequest{
		Template:     tmpl,
		ScopeGEOID:   scope,
		ScopeName:    resolveScopeName(ctx, p.store, nameGEOID, ""),
		AnalysisID:   analysisID,
		ChapterCount: count,
	})
	if err != nil {
		storeError(c, err, "No brief can be written for that analysis.")
		return
	}

	html, err := eng.RenderHTML(doc)
	if err != nil {
		internalError(c, err)
		return
	}

	c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(html))
}

// ── POST /generate/deliverable ──────────────────────────────────────────────

// handleGenerateDeliverable generates a complete single-file HTML deliverable
// and returns it as text/html so callers can save directly to disk.
func (p *PolicyPlugin) handleGenerateDeliverable(c *gin.Context) {
	var req DeliverableRequest
	if !bindJSON(c, &req) {
		return
	}

	ctx := c.Request.Context()

	if !reGEOID.MatchString(req.GEOID) {
		badRequest(c, "geoid must be a GEOID of 2, 5, 11 or 12 digits.")
		return
	}
	g, err := p.store.GetGeography(ctx, req.GEOID)
	if err != nil {
		storeError(c, err, "No geography has that GEOID.")
		return
	}

	indQ := store.IndicatorQuery{
		GEOIDs:     []string{req.GEOID},
		Vintage:    req.Vintage,
		LatestOnly: req.Vintage == "",
	}
	inds, err := p.store.QueryIndicators(ctx, indQ)
	if err != nil {
		internalError(c, err)
		return
	}

	narrativeHTML := generateNarrativeHTML(g, inds, req.Vintage)

	title := req.Title
	if title == "" {
		title = fmt.Sprintf("Policy Brief — %s", g.Name)
	}

	components := req.Components
	if len(components) == 0 {
		components = []string{"data-table", "metric-card", "stat-callout"}
		if req.IncludeCharts {
			components = append(components, "chart-bar")
		}
	}

	bridge := htmlcraft.NewBridge(p.store)
	fullHTML, err := bridge.BuildDeliverable(ctx, narrativeHTML, req.GEOID, htmlcraft.DeliverableOpts{
		Title:         title,
		IncludeMap:    req.IncludeMap,
		IncludeCharts: req.IncludeCharts,
		MapCenter:     req.MapCenter,
		MapZoom:       req.MapZoom,
		TileLayer:     req.TileLayer,
		Components:    components,
	})
	if err != nil {
		internalError(c, err)
		return
	}

	c.Header("Content-Disposition", fmt.Sprintf(`attachment; filename="%s.html"`, sanitiseFilename(g.Name)))
	c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(fullHTML))
}

// ── POST /pipeline/run ──────────────────────────────────────────────────────

// handlePipelineRun accepts a pipeline run request and returns a run ID.
// Actual pipeline execution is out of scope for the HTTP layer; this handler
// returns 501 so the gap is visible, not silent.
func (p *PolicyPlugin) handlePipelineRun(c *gin.Context) {
	var req PipelineRunRequest
	if !bindJSON(c, &req) {
		return
	}
	// 501 makes the gap visible — replace with real pipeline dispatch when ready.
	abortError(c, http.StatusNotImplemented, CodeNotImplemented, "Running the pipeline over the API is not implemented.", nil)
}

// ── GET /pipeline/events ────────────────────────────────────────────────────

// handlePipelineEvents streams pipeline progress as Server-Sent Events.
// Clients should pass run_id as a query parameter and read until the stream
// closes. Returns 501 until pipeline dispatch is wired.
func (p *PolicyPlugin) handlePipelineEvents(c *gin.Context) {
	runID := c.Query("run_id")
	if runID == "" {
		badRequest(c, "run_id is required.")
		return
	}

	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	c.Header("X-Accel-Buffering", "no")

	// Emit a single "not implemented" event so the client knows the stream
	// opened and closed cleanly. Replace with real pipeline events later.
	ev := PipelineEvent{
		RunID:   runID,
		Stage:   "init",
		Status:  "error",
		Message: "pipeline SSE not yet implemented",
	}
	b, _ := json.Marshal(ev)
	c.SSEvent("pipeline", string(b))

	// Flush and close.
	c.Writer.Flush()
}

// ── GET /analyses ─────────────────────────────────────────────────────────────

// handleListAnalyses returns a summary of all analysis runs stored in the
// database, ordered most-recent first. Frontends use this to discover
// analysis_ids for use in score queries and narrative generation.
func (p *PolicyPlugin) handleListAnalyses(c *gin.Context) {
	// Paging is validated (400 invalid_paging) but not applied: the list is
	// not paged, and a valid request gets every run.
	if _, _, ok := queryPaging(c, 50); !ok {
		return
	}
	summaries, err := p.store.ListAnalyses(c.Request.Context())
	if err != nil {
		internalError(c, err)
		return
	}

	items := make([]AnalysisSummaryResponse, 0, len(summaries))
	for _, as := range summaries {
		items = append(items, AnalysisSummaryResponse{
			ID:         as.ID,
			Type:       as.Type,
			ScopeGEOID: as.ScopeGEOID,
			ScopeLevel: as.ScopeLevel,
			Vintage:    as.Vintage,
			ComputedAt: as.ComputedAt,
			ScoreCount: as.ScoreCount,
			Parameters: parametersObject(as.Parameters),
		})
	}

	c.JSON(http.StatusOK, AnalysisListResponse{
		Analyses: items,
		Total:    len(items), // the list is not paged
		Count:    len(items),
	})
}

// parametersObject returns raw when it is a JSON object, else {}, so the
// parameters field of an analyses row is always an object (seam S6).
func parametersObject(raw json.RawMessage) json.RawMessage {
	t := bytes.TrimSpace(raw)
	if len(t) > 0 && t[0] == '{' && json.Valid(t) {
		return json.RawMessage(t)
	}
	return json.RawMessage("{}")
}

// ── Narrative stub ──────────────────────────────────────────────────────────

// generateNarrativeHTML produces a minimal HTML narrative fragment from raw
// geography + indicator data. Replace this stub with pkg/narrative once the
// full template engine is wired.
func generateNarrativeHTML(g *geo.Geography, inds []store.Indicator, vintage string) string {
	var sb strings.Builder

	sb.WriteString(fmt.Sprintf(`<h2>%s</h2>`, html.EscapeString(g.Name)))
	sb.WriteString(fmt.Sprintf(`<p><strong>Level:</strong> %s &nbsp;|&nbsp; <strong>GEOID:</strong> %s</p>`, html.EscapeString(string(g.Level)), html.EscapeString(g.GEOID)))
	if g.Population > 0 {
		sb.WriteString(fmt.Sprintf(`<p><strong>Population:</strong> %s</p>`, formatInt(g.Population)))
	}

	if len(inds) == 0 {
		sb.WriteString(`<p class="pdi-empty">No indicator data available for this geography.</p>`)
		return sb.String()
	}

	v := vintage
	if v == "" {
		v = "latest"
	}
	sb.WriteString(fmt.Sprintf(`<h3>Indicators (%s)</h3>`, v))
	sb.WriteString(`<data-table data-src="indicators"></data-table>`)

	return sb.String()
}

// ── GET /analyses/:id ─────────────────────────────────────────────────────

// handleGetAnalysis returns the full analysis result including computed Results map.
func (p *PolicyPlugin) handleGetAnalysis(c *gin.Context) {
	id, ok := requireUUIDParam(c, "id")
	if !ok {
		return
	}
	result, err := p.store.GetAnalysis(c.Request.Context(), id)
	if err != nil {
		storeError(c, err, "No analysis has that id.")
		return
	}
	// parameters is always an object, as in the list (seam S6).
	params := json.RawMessage("{}")
	if len(result.Parameters) > 0 {
		if raw, err := json.Marshal(result.Parameters); err == nil {
			params = parametersObject(raw)
		}
	}
	c.JSON(http.StatusOK, gin.H{
		"id":          result.ID,
		"type":        result.Type,
		"scope_geoid": result.ScopeGEOID,
		"scope_level": result.ScopeLevel,
		"parameters":  params,
		"results":     result.Results,
		"vintage":     result.Vintage,
	})
}

// ── GET /analyses/:id/scores ──────────────────────────────────────────────

// handleGetAnalysisScores returns per-geography scores for an analysis.
func (p *PolicyPlugin) handleGetAnalysisScores(c *gin.Context) {
	id, ok := requireUUIDParam(c, "id")
	if !ok {
		return
	}
	if _, err := p.store.GetAnalysis(c.Request.Context(), id); err != nil {
		storeError(c, err, msgNoAnalysis)
		return
	}
	tier := c.Query("tier")
	scores, err := p.store.QueryAnalysisScores(c.Request.Context(), id, tier)
	if err != nil {
		internalError(c, err)
		return
	}
	items := make([]ScoreResponse, 0, len(scores))
	for _, s := range scores {
		items = append(items, ScoreResponse{
			AnalysisID: s.AnalysisID,
			GEOID:      s.GEOID,
			Score:      s.Score,
			Rank:       s.Rank,
			Percentile: s.Percentile,
			Tier:       s.Tier,
			Details:    s.Details,
		})
	}
	c.JSON(http.StatusOK, gin.H{"scores": items, "total": len(items), "count": len(items)})
}

// ── POST /aggregate ───────────────────────────────────────────────────────

// handleAggregate runs a statistical aggregation over a variable.
func (p *PolicyPlugin) handleAggregate(c *gin.Context) {
	var req struct {
		VariableID string `json:"variable_id" binding:"required"`
		Level      string `json:"level" binding:"required"`
		StateFIPS  string `json:"state_fips"`
		Function   string `json:"function" binding:"required"`
	}
	if !bindJSON(c, &req) {
		return
	}
	level, err := geo.LevelFromString(req.Level)
	if err != nil {
		badRequest(c, "level must be one of state, county, tract, block_group.")
		return
	}
	switch strings.ToLower(req.Function) {
	case "avg", "sum", "min", "max", "stddev", "count":
	default:
		badRequest(c, "function must be one of avg, sum, min, max, stddev, count.")
		return
	}
	if !p.knownVariableID(req.VariableID) {
		abortError(c, http.StatusNotFound, CodeNotFound, "No variable has that id (see GET /v1/policy/variables).", nil)
		return
	}
	result, err := p.store.Aggregate(c.Request.Context(), store.AggregateQuery{
		VariableID: req.VariableID,
		Level:      level,
		StateFIPS:  req.StateFIPS,
		Function:   req.Function,
	})
	if err != nil {
		internalError(c, err)
		return
	}
	// An average (or sum, min, max, stddev) of no rows is not zero: value is
	// null when count is 0. A count of no rows is a real 0.
	var value any = result.Value
	if result.Count == 0 && strings.ToLower(req.Function) != "count" {
		value = nil
	}
	c.JSON(http.StatusOK, gin.H{
		"variable_id": req.VariableID,
		"function":    req.Function,
		"value":       value,
		"count":       result.Count,
	})
}

// ── POST /composite ───────────────────────────────────────────────────────

// Composite refusal codes (contract 9f).
const (
	CodeTooFewGeographies     = "too_few_geographies"
	CodeTooManyGeographies    = "too_many_geographies"
	CodeTooFewVariables       = "too_few_variables"
	CodeTooManyVariables      = "too_many_variables"
	CodeUnknownWeightVariable = "unknown_weight_variable"
)

// maxQueryVariables and maxQueryVintages cap POST /query and /compare
// (seam S7). The site sends at most the catalogue (56 ids) and one vintage.
const (
	maxQueryVariables = 100
	maxQueryVintages  = 20
)

// queryVariablesAndVintages deduplicates the variable_ids and the vintages
// of a POST /query or /compare request and refuses more than
// maxQueryVariables ids or maxQueryVintages vintages (it has then written
// the 400 and returns ok false). A list of only empty ids keeps one empty id,
// which matches nothing, as before: it must not turn into "every variable".
func queryVariablesAndVintages(c *gin.Context, ids []string, vintage string) (varIDs, vintages []string, ok bool) {
	varIDs = dedupeStrings(ids)
	if len(ids) > 0 && len(varIDs) == 0 {
		varIDs = []string{""}
	}
	if len(varIDs) > maxQueryVariables {
		abortError(c, http.StatusBadRequest, CodeTooManyVariables,
			fmt.Sprintf("A request can ask for at most %d variables.", maxQueryVariables), nil)
		return nil, nil, false
	}
	vintages = dedupeStrings(parseCSV(vintage))
	if len(vintages) > maxQueryVintages {
		badRequest(c, fmt.Sprintf("vintage can list at most %d vintages.", maxQueryVintages))
		return nil, nil, false
	}
	return varIDs, vintages, true
}

// dedupeStrings drops empty and repeated entries, keeping first-seen order.
func dedupeStrings(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, v := range in {
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out
}

// narrativeTemplates names the brief templates embedded in pkg/narrative
// (templates/*.tmpl). An unknown name is a 404 before any query; it used to
// run the selection queries and fail at render time as a 500.
// TestNarrativeTemplatesMatchEmbedded keeps this list equal to the files.
var narrativeTemplates = map[string]bool{
	"comparison_brief": true,
	"equity_profile":   true,
	"five_mornings":    true,
}

const msgUnknownTemplate = "No brief template has that name."

// maxNarrativeProfiles caps POST /generate/narrative's count (the briefs
// page reads 5).
const maxNarrativeProfiles = 20

// maxVariableIDBytes bounds a variable_id a caller may send. The longest id
// in the catalogue is 27 bytes (indicator_meta, 2026-11-30).
const maxVariableIDBytes = 64

// reVariableID is the shape of every catalogued variable id.
var reVariableID = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// knownVariableID reports whether id is a short, well-formed id that the
// variable catalogue loaded at startup (varMeta) holds. If that catalogue
// could not be loaded (empty map), only the shape and length are checked,
// so a database hiccup at boot does not refuse every composite; the length
// cap alone still bounds what an id can add to a reply.
func (p *PolicyPlugin) knownVariableID(id string) bool {
	if len(id) > maxVariableIDBytes || !reVariableID.MatchString(id) {
		return false
	}
	if len(p.varMeta) == 0 {
		return true
	}
	_, ok := p.varMeta[id]
	return ok
}

// handleComposite computes a query-time composite score across geographies
// with sensitivity analysis. Composites are never stored — they are computed
// fresh on every request from raw indicator values.
//
// Bounds (contract 9f): 2 to 100 distinct geographies (duplicates dropped
// before counting) and 2 to 25 distinct variables; every weights key must be
// one of variable_ids. Each refusal is a 400 with its own code. The body is
// capped at MaxJSONBodyBytes by the BodyLimit middleware. Without these, a
// 4.7 KB request could make the server build a 110 MB answer.
func (p *PolicyPlugin) handleComposite(c *gin.Context) {
	var req CompositeRequest
	if !bindJSON(c, &req) {
		return
	}

	geoids := dedupeStrings(req.GEOIDs)
	for _, g := range geoids {
		if !reGEOID.MatchString(g) {
			badRequest(c, "Every geoid must be a GEOID of 2, 5, 11 or 12 digits.")
			return
		}
	}
	if len(geoids) < 2 {
		abortError(c, http.StatusBadRequest, CodeTooFewGeographies,
			"A composite compares places: send two or more different geoids.", nil)
		return
	}
	if len(geoids) > stats.MaxCompositeGeographies {
		abortError(c, http.StatusBadRequest, CodeTooManyGeographies,
			fmt.Sprintf("A composite can compare at most %d geographies.", stats.MaxCompositeGeographies), nil)
		return
	}

	varIDs := dedupeStrings(req.VariableIDs)
	if len(varIDs) < 2 {
		abortError(c, http.StatusBadRequest, CodeTooFewVariables,
			"A composite needs two or more different variable_ids.", nil)
		return
	}
	if len(varIDs) > stats.MaxCompositeVariables {
		abortError(c, http.StatusBadRequest, CodeTooManyVariables,
			fmt.Sprintf("A composite can combine at most %d variables.", stats.MaxCompositeVariables), nil)
		return
	}
	// Every variable_id must be a short id the server knows, checked before
	// any query. Unknown ids used to come back in missing_variables for every
	// geography in every score set, so 25 made-up 2,000-character ids in a
	// 51 KB request built a 256 MB reply. The reply never echoes the id.
	for _, v := range varIDs {
		if !p.knownVariableID(v) {
			badRequest(c, "Every variable_id must be a known variable id (see GET /v1/policy/variables).")
			return
		}
	}
	requested := make(map[string]bool, len(varIDs))
	for _, v := range varIDs {
		requested[v] = true
	}
	weightSum := 0.0
	for k, w := range req.Weights {
		weightSum += w
		if !requested[k] {
			abortError(c, http.StatusBadRequest, CodeUnknownWeightVariable,
				"Every key in weights must be one of the variable_ids.", nil)
			return
		}
		if math.IsNaN(w) || math.IsInf(w, 0) || w < 0 {
			badRequest(c, "Weights must be zero or positive numbers.")
			return
		}
	}

	if len(req.Weights) > 0 && weightSum <= 0 {
		badRequest(c, "At least one weight must be greater than zero.")
		return
	}

	method := req.Method
	if method == "" {
		method = "geometric_mean"
	}
	if method != "geometric_mean" && method != "weighted_zscore" {
		badRequest(c, "method must be geometric_mean or weighted_zscore.")
		return
	}

	perturbation := req.Perturbation
	if perturbation == 0 {
		perturbation = 0.20
	}
	if math.IsNaN(perturbation) || perturbation <= 0 || perturbation >= 1 {
		badRequest(c, "perturbation must be greater than 0 and less than 1.")
		return
	}

	ctx := c.Request.Context()

	// 1. Fetch indicators for all requested geoids × variables.
	allInds, err := p.store.QueryIndicators(ctx, store.IndicatorQuery{
		GEOIDs:      geoids,
		VariableIDs: varIDs,
		LatestOnly:  true,
	})
	if err != nil {
		internalError(c, err)
		return
	}

	// 2. Index indicators by geoid → variable_id → value.
	geoValues := make(map[string]map[string]*float64, len(geoids))
	for _, g := range geoids {
		geoValues[g] = make(map[string]*float64)
	}
	for _, ind := range allInds {
		if m, ok := geoValues[ind.GEOID]; ok {
			m[ind.VariableID] = ind.Value
		}
	}

	// 3. Z-score each variable across all geographies.
	zScores := make(map[string]map[string]*float64, len(varIDs)) // variable_id → geoid → z
	for _, varID := range varIDs {
		values := make([]*float64, len(geoids))
		for i, geoid := range geoids {
			values[i] = geoValues[geoid][varID]
		}
		zs := stats.ZScore(values)
		zMap := make(map[string]*float64, len(geoids))
		for i, geoid := range geoids {
			zMap[geoid] = zs[i]
		}
		zScores[varID] = zMap
	}

	// 4. Shift z-scores to be positive for the geometric mean.
	minZ := 0.0
	for _, zMap := range zScores {
		for _, z := range zMap {
			if z != nil && *z < minZ {
				minZ = *z
			}
		}
	}
	shift := -minZ + 1.0 // ensures all values are ≥ 1

	// 5. Weights. Default to equal weights if none are provided.
	weights := make(map[string]float64, len(varIDs))
	if len(req.Weights) > 0 {
		for k, v := range req.Weights {
			weights[k] = v
		}
	} else {
		for _, varID := range varIDs {
			weights[varID] = 1.0 / float64(len(varIDs))
		}
	}

	// 6. Per-geography inputs (shifted z-scores).
	geoidInputs := make([]stats.CompositeInput, len(geoids))
	for i, geoid := range geoids {
		shiftedVals := make(map[string]*float64, len(varIDs))
		for _, varID := range varIDs {
			if z, ok := zScores[varID][geoid]; ok && z != nil {
				s := *z + shift
				shiftedVals[varID] = &s
			}
		}
		geoidInputs[i] = stats.CompositeInput{GEOID: geoid, Values: shiftedVals}
	}

	// 7. Sensitivity analysis, through the bounded, context-aware entry point.
	sensResult, err := stats.CompositeSensitivityOpts(ctx, geoidInputs, weights, perturbation,
		stats.CompositeOptions{Variables: varIDs})
	if err != nil {
		switch {
		case errors.Is(err, stats.ErrTooFewGeographies):
			abortError(c, http.StatusBadRequest, CodeTooFewGeographies,
				"A composite compares places: send two or more different geoids.", nil)
		case errors.Is(err, stats.ErrTooManyGeographies):
			abortError(c, http.StatusBadRequest, CodeTooManyGeographies,
				fmt.Sprintf("A composite can compare at most %d geographies.", stats.MaxCompositeGeographies), nil)
		case errors.Is(err, stats.ErrTooManyVariables):
			abortError(c, http.StatusBadRequest, CodeTooManyVariables,
				fmt.Sprintf("A composite can combine at most %d variables.", stats.MaxCompositeVariables), nil)
		case errors.Is(err, stats.ErrUnknownWeightVariable):
			abortError(c, http.StatusBadRequest, CodeUnknownWeightVariable,
				"Every key in weights must be one of the variable_ids.", nil)
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			// The caller went away; nobody reads this reply.
			abortError(c, http.StatusServiceUnavailable, CodeUnavailable, "The request was cancelled.", nil)
		default:
			internalError(c, err)
		}
		return
	}

	// 8. Build response (field names unchanged, contract 9f).
	// withMissing is false for the sensitivity scenarios: which variables a
	// geography lacks does not change with the weights, and the base scores
	// already say it once, so repeating it 2×variables more times only grew
	// the reply. Pages read geoid and score from scenario entries.
	toEntries := func(in []stats.CompositeScore, withMissing bool) []CompositeScoreEntry {
		out := make([]CompositeScoreEntry, len(in))
		for i, cs := range in {
			out[i] = CompositeScoreEntry{
				GEOID:       cs.GEOID,
				Score:       cs.Score,
				ContribVars: cs.ContribVars,
			}
			if withMissing {
				out[i].MissingVars = cs.MissingVars
			}
		}
		return out
	}

	var sensInfo *SensitivityInfo
	if len(sensResult.Scenarios) > 0 {
		scenarioEntries := make([]PerturbedScenarioEntry, len(sensResult.Scenarios))
		for i, sc := range sensResult.Scenarios {
			scenarioEntries[i] = PerturbedScenarioEntry{
				PerturbedVar: sc.PerturbedVar,
				Direction:    sc.Direction,
				Perturbation: sc.Perturbation,
				Scores:       toEntries(sc.Scores, false),
			}
		}
		// A geography with no base score has no rank to keep: it sits last
		// in every scenario, so the raw stability is 1 ("fully stable").
		// Leave it out rather than report stability for a missing score.
		stability := make(map[string]float64, len(sensResult.Stability))
		scored := make(map[string]bool, len(sensResult.BaseScores))
		for _, bs := range sensResult.BaseScores {
			if bs.Score != nil {
				scored[bs.GEOID] = true
			}
		}
		for g, v := range sensResult.Stability {
			if scored[g] {
				stability[g] = v
			}
		}
		sensInfo = &SensitivityInfo{
			Perturbation: sensResult.Perturbation,
			Stability:    stability,
			Scenarios:    scenarioEntries,
		}
	}

	c.JSON(http.StatusOK, CompositeResponse{
		Scores:      toEntries(sensResult.BaseScores, true),
		Sensitivity: sensInfo,
		Method:      method,
		VariableIDs: varIDs,
	})
}

// ── Internal helpers ────────────────────────────────────────────────────────

// normalizeDirection standardizes direction values from the database
// (which may use higher_better/lower_better/neutral) to the canonical
// higher_is_better/lower_is_better form expected by the frontend.
func normalizeDirection(d string) string {
	switch d {
	case "higher_better":
		return "higher_is_better"
	case "lower_better":
		return "lower_is_better"
	default:
		return d
	}
}

// indicatorToResponse converts a store.Indicator to an IndicatorResponse,
// enriching it with human-readable metadata from the plugin's varMeta cache.
func (p *PolicyPlugin) indicatorToResponse(ind store.Indicator) IndicatorResponse {
	resp := IndicatorResponse{
		VariableID:    ind.VariableID,
		Vintage:       ind.Vintage,
		Value:         ind.Value,
		MarginOfError: ind.MarginOfError,
		CV:            ind.CV,
		Reliability:   ind.Reliability,
		RawValue:      ind.RawValue,
	}
	// Derive reliability at read time when ingest didn't precompute it. The
	// Go ACS path stores cv/reliability; the Python loaders store only the
	// MOE — deriving here means every row with an MOE carries a badge, and
	// the CV formula lives in exactly one tested place (pkg/stats).
	if resp.CV == nil && resp.Reliability == "" && ind.MarginOfError != nil && ind.Value != nil && *ind.Value != 0 {
		if cv := stats.CoefficientOfVariation(ind.Value, ind.MarginOfError); cv != nil {
			resp.CV = cv
			resp.Reliability = stats.ReliabilityLevel(cv)
		}
	}
	if meta, ok := p.varMeta[ind.VariableID]; ok {
		resp.Name = meta.Name
		resp.Unit = meta.Unit
		resp.Direction = normalizeDirection(meta.Direction)
	}
	return resp
}

// geoFromStore converts a geo.Geography and optional store slices to the HTTP
// response shape, enriching each indicator with metadata from the plugin's
// varMeta cache.
func (p *PolicyPlugin) geoFromStore(g geo.Geography, inds []store.Indicator, scores []store.AnalysisScore) GeographyResponse {
	resp := GeographyResponse{
		GEOID:       g.GEOID,
		Level:       string(g.Level),
		ParentGEOID: g.ParentGEOID,
		Name:        g.Name,
		StateFIPS:   g.StateFIPS,
		CountyFIPS:  g.CountyFIPS,
		Population:  g.Population,
		LandAreaM2:  g.LandAreaM2,
		Lat:         g.Lat,
		Lon:         g.Lon,
	}
	if g.RetiredAt != nil {
		resp.Retired = true
		resp.RetiredAt = g.RetiredAt.UTC().Format("2006-01-02")
	}
	for _, ind := range inds {
		resp.Indicators = append(resp.Indicators, p.indicatorToResponse(ind))
	}
	for _, s := range scores {
		resp.Scores = append(resp.Scores, ScoreResponse{
			AnalysisID: s.AnalysisID,
			GEOID:      s.GEOID,
			Score:      s.Score,
			Rank:       s.Rank,
			Percentile: s.Percentile,
			Tier:       s.Tier,
			Details:    s.Details,
		})
	}
	return resp
}

// sanitiseFilename replaces characters that are unsafe in filenames with
// underscores so that the Content-Disposition header is valid.
func sanitiseFilename(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteRune('_')
		}
	}
	return b.String()
}

// ── GET /policies ────────────────────────────────────────────────────────────

// handleListPolicies returns policy records filtered by optional query
// parameters: candidate, category, state, limit (default 100), offset.
func (p *PolicyPlugin) handleListPolicies(c *gin.Context) {
	q := store.PolicyQuery{
		Candidate: c.Query("candidate"),
		Category:  c.Query("category"),
		State:     c.Query("state"),
	}
	limit, offset, ok := queryPaging(c, 100)
	if !ok {
		return
	}
	q.Limit, q.Offset = limit, offset

	policies, err := p.store.QueryPolicies(c.Request.Context(), q)
	if err != nil {
		storeError(c, err, "")
		return
	}

	items := make([]PolicyResponse, 0, len(policies))
	for _, pol := range policies {
		items = append(items, policyToResponse(pol))
	}

	// total is every matching row, not the page size (contract 5). A store
	// without the counter (test doubles) falls back to an exact count only
	// when this page is provably the whole result.
	total := len(items)
	if lc, ok := p.store.(store.ListCounter); ok {
		n, err := lc.CountPolicies(c.Request.Context(), q)
		if err != nil {
			storeError(c, err, "")
			return
		}
		total = n
	}

	c.JSON(http.StatusOK, PolicyListResponse{
		Policies: items,
		Total:    total,
		Count:    len(items),
	})
}

// ── GET /policies/:id ────────────────────────────────────────────────────────

// handleGetPolicy returns a single policy record by its id.
func (p *PolicyPlugin) handleGetPolicy(c *gin.Context) {
	id := c.Param("id")
	if id == "" || len(id) > 128 {
		abortError(c, http.StatusBadRequest, CodeInvalidID, "That policy id is not valid.", nil)
		return
	}

	pol, err := p.store.GetPolicy(c.Request.Context(), id)
	if err != nil {
		storeError(c, err, "No policy has that id.")
		return
	}
	if pol == nil {
		abortError(c, http.StatusNotFound, CodeNotFound, "No policy has that id.", nil)
		return
	}

	c.JSON(http.StatusOK, policyToResponse(*pol))
}

// policyToResponse converts a store.PolicyRecord to the HTTP response shape.
func policyToResponse(p store.PolicyRecord) PolicyResponse {
	return PolicyResponse{
		ID:              p.ID,
		Candidate:       p.Candidate,
		Office:          p.Office,
		State:           p.State,
		Category:        p.Category,
		Title:           p.Title,
		Description:     p.Description,
		EquityDimension: p.EquityDimension,
		GeographicScope: p.GeographicScope,
	}
}

// ── GET /evidence-cards ──────────────────────────────────────────────────────

// handleListEvidenceCards returns evidence cards filtered by optional query
// parameters: category, equity_dimension, policy_id, limit (default 50), offset.
func (p *PolicyPlugin) handleListEvidenceCards(c *gin.Context) {
	f := store.EvidenceCardFilter{
		Category:        c.Query("category"),
		EquityDimension: c.Query("equity_dimension"),
		PolicyID:        c.Query("policy_id"),
	}
	limit, offset, ok := queryPaging(c, 50)
	if !ok {
		return
	}
	f.Limit, f.Offset = limit, offset

	cards, err := p.store.QueryEvidenceCards(c.Request.Context(), f)
	if err != nil {
		storeError(c, err, "")
		return
	}

	items := make([]EvidenceCardResponse, 0, len(cards))
	for _, card := range cards {
		items = append(items, evidenceCardToResponse(card))
	}

	total := len(items)
	if lc, ok := p.store.(store.ListCounter); ok {
		n, err := lc.CountEvidenceCards(c.Request.Context(), f)
		if err != nil {
			storeError(c, err, "")
			return
		}
		total = n
	}

	c.JSON(http.StatusOK, EvidenceCardListResponse{
		Cards:  items,
		Total:  total,
		Count:  len(items),
		Limit:  f.Limit,
		Offset: f.Offset,
	})
}

// evidenceCardToResponse converts a store.EvidenceCard to the API response shape,
// decoding JSONB fields into raw JSON objects for the frontend.
func evidenceCardToResponse(card store.EvidenceCard) EvidenceCardResponse {
	resp := EvidenceCardResponse{
		PolicyID:        card.PolicyID,
		PolicyTitle:     card.PolicyTitle,
		Category:        card.Category,
		EquityDimension: card.EquityDimension,
		Title:           card.Title,
		KeyFinding:      card.KeyFinding,
		DataQuality:     card.DataQuality,
	}
	// Decode JSONB fields — on failure, leave as nil so caller gets an empty result.
	if len(card.Findings) > 0 {
		var v interface{}
		if err := json.Unmarshal(card.Findings, &v); err == nil {
			resp.Findings = v
		}
	}
	if len(card.Indicators) > 0 {
		var v interface{}
		if err := json.Unmarshal(card.Indicators, &v); err == nil {
			resp.Indicators = v
		}
	}
	if len(card.StatewideContext) > 0 {
		var v interface{}
		if err := json.Unmarshal(card.StatewideContext, &v); err == nil {
			resp.StatewideContext = v
		}
	}
	if len(card.CountyVariation) > 0 {
		var v interface{}
		if err := json.Unmarshal(card.CountyVariation, &v); err == nil {
			resp.CountyVariation = v
		}
	}
	if len(card.TopNeedCounties) > 0 {
		var v interface{}
		if err := json.Unmarshal(card.TopNeedCounties, &v); err == nil {
			resp.TopNeedCounties = v
		}
	}
	if len(card.BottomNeedCounties) > 0 {
		var v interface{}
		if err := json.Unmarshal(card.BottomNeedCounties, &v); err == nil {
			resp.BottomNeedCounties = v
		}
	}
	return resp
}

// formatInt formats an integer with thousands separators.
func formatInt(n int) string {
	s := strconv.Itoa(n)
	if len(s) <= 3 {
		return s
	}
	var parts []string
	for len(s) > 3 {
		parts = append([]string{s[len(s)-3:]}, parts...)
		s = s[:len(s)-3]
	}
	parts = append([]string{s}, parts...)
	return strings.Join(parts, ",")
}

// parseCSV splits a comma-separated query param into a slice, trimming whitespace.
// Used for multi-vintage queries: ?vintage=2019,2021,2023
// queryBool reads an optional boolean query parameter. An absent, empty, or
// unparseable value yields false, so a malformed flag degrades to the safe
// default rather than rejecting the request.
// queryBool reads a boolean query parameter. Absent or empty is false;
// anything strconv.ParseBool accepts (1, t, true, TRUE, 0, f, false, ...)
// is its value. Any other value is answered with 400 invalid_request naming
// the parameter, and ok is false: the caller returns.
func queryBool(c *gin.Context, key string) (v bool, ok bool) {
	raw := c.Query(key)
	if raw == "" {
		return false, true
	}
	b, err := strconv.ParseBool(raw)
	if err != nil {
		badRequest(c, key+" must be true or false.")
		return false, false
	}
	return b, true
}

// reCountyFIPS is a county FIPS code within a state: exactly three digits.
var reCountyFIPS = regexp.MustCompile(`^[0-9]{3}$`)

const msgCountyFIPS = "county_fips must be a 3-digit county FIPS code."

func parseCSV(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// ── GET /geographies/:geoid/lisa-profile ────────────────────────────────────

// handleGetLISACountyProfile describes ONE LISA analysis for a county
// (contract 5): {geoid, analysis_id, analysis_name, variable_id,
// variable_name, total_tracts, clusters, analyses_available}. ?analysis_id=
// picks the analysis; the default is the most recent. total_tracts counts
// distinct tracts, never tract-by-analysis rows.
func (p *PolicyPlugin) handleGetLISACountyProfile(c *gin.Context) {
	geoid := c.Param("geoid")

	// LISA profile only makes sense for county-level GEOIDs (tracts within county).
	if len(geoid) != 5 {
		badRequest(c, "The cluster profile needs a 5-digit county GEOID.")
		return
	}
	analysisID := c.Query("analysis_id")
	if analysisID != "" && !isUUID(analysisID) {
		abortError(c, http.StatusBadRequest, CodeInvalidID, msgInvalidUUID, nil)
		return
	}

	var (
		profile *store.LISACountyProfile
		err     error
	)
	if lp, ok := p.store.(store.LISAProfiler); ok {
		profile, err = lp.QueryLISACountyProfileForAnalysis(c.Request.Context(), geoid, analysisID)
	} else if analysisID != "" {
		// A store without the per-analysis method cannot honour the choice;
		// say so rather than silently describing a different analysis.
		abortError(c, http.StatusNotFound, CodeNotFound, "No cluster analysis has that id for this county.", nil)
		return
	} else {
		profile, err = p.store.QueryLISACountyProfile(c.Request.Context(), geoid)
	}
	if err != nil {
		storeError(c, err, "No cluster analysis has that id for this county.")
		return
	}
	if profile == nil {
		profile = &store.LISACountyProfile{GEOID: geoid}
	}

	// An analysis stored without a variable ("unknown variable") cannot be
	// named or read on a page: it is never the default, and it is left out
	// of analyses_available. Asked for by id, it is still described.
	if analysisID == "" && profile.AnalysisID != "" && profile.VariableID == "" {
		if lp, ok := p.store.(store.LISAProfiler); ok {
			for _, a := range profile.AnalysesAvailable {
				if a.VariableID == "" {
					continue
				}
				better, berr := lp.QueryLISACountyProfileForAnalysis(c.Request.Context(), geoid, a.ID)
				if berr != nil {
					storeError(c, berr, "No cluster analysis has that id for this county.")
					return
				}
				if better != nil {
					profile = better
				}
				break
			}
		}
		if profile.VariableID == "" {
			// No analysis with a variable: describe none rather than one
			// nobody can name.
			profile = &store.LISACountyProfile{GEOID: geoid}
		}
	}

	if profile.AnalysisID == "" && profile.TotalTracts == 0 && len(profile.Clusters) == 0 &&
		len(profile.AnalysesAvailable) == 0 && !p.geographyExists(c, geoid) {
		return
	}

	clusters := make([]LISAClusterEntryResponse, 0, len(profile.Clusters))
	for _, entry := range profile.Clusters {
		clusters = append(clusters, LISAClusterEntryResponse{Cluster: entry.Cluster, Count: entry.Count})
	}
	available := make([]LISAAnalysisRefResponse, 0, len(profile.AnalysesAvailable))
	for _, a := range profile.AnalysesAvailable {
		if a.VariableID == "" {
			continue
		}
		available = append(available, LISAAnalysisRefResponse{ID: a.ID, Name: a.Name, VariableID: a.VariableID})
	}
	respGEOID := profile.GEOID
	if respGEOID == "" {
		respGEOID = geoid
	}

	c.JSON(http.StatusOK, LISACountyProfileResponse{
		GEOID:             respGEOID,
		AnalysisID:        profile.AnalysisID,
		AnalysisName:      profile.AnalysisName,
		VariableID:        profile.VariableID,
		VariableName:      profile.VariableName,
		TotalTracts:       profile.TotalTracts,
		Clusters:          clusters,
		AnalysesAvailable: available,
	})
}
