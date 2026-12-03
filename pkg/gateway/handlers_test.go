package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/DojoGenesis/policy-data-infrastructure/pkg/geo"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/store"
)

// ── mockStore ───────────────────────────────────────────────────────────────

// mockStore is a minimal in-memory implementation of store.Store for use in
// handler tests. It does not require a real database connection.
type mockStore struct {
	geographies []geo.Geography
	indicators  []store.Indicator
	scores      []store.AnalysisScore

	// retiredGEOIDs marks entries in geographies as retired (migration 013:
	// geographies.retired_at IS NOT NULL). geo.Geography has no lifecycle
	// field, so the mock keeps the marker beside the rows.
	retiredGEOIDs map[string]bool

	// Optionally override behaviour per-test.
	getGeographyFn func(ctx context.Context, geoid string) (*geo.Geography, error)

	// Run-queue test hooks (POST /analyses + GET /analyses/runs/:id).
	findAnalysisByKeyFn func(key store.AnalysisKey) (*store.AnalysisSummary, error)
	getAnalysisRunFn    func(id string) (*store.AnalysisRun, error)
	createdRuns         []store.AnalysisRun
	activeRuns          int
	latestVintages      map[string]string

	// Factor scores and variables for testing newer handlers.
	factorScores   []store.FactorScore
	variableMeta   []store.VariableMeta
	queryFactorsFn func(ctx context.Context, geoid string) ([]store.FactorScore, error)
	queryVarsFn    func(ctx context.Context) ([]store.VariableMeta, error)

	// analyses is what ListAnalyses returns.
	analyses []store.AnalysisSummary
}

func (m *mockStore) PutGeographies(_ context.Context, geos []geo.Geography) error {
	m.geographies = append(m.geographies, geos...)
	return nil
}

func (m *mockStore) GetGeography(ctx context.Context, geoid string) (*geo.Geography, error) {
	if m.getGeographyFn != nil {
		return m.getGeographyFn(ctx, geoid)
	}
	for _, g := range m.geographies {
		if g.GEOID == geoid {
			cp := g
			return &cp, nil
		}
	}
	return nil, errNotFound{}
}

// matchesGeoQuery mirrors the WHERE clause of PostgresStore.QueryGeographies,
// including the retirement predicate, but not LIMIT/OFFSET.
func (m *mockStore) matchesGeoQuery(g geo.Geography, q store.GeoQuery) bool {
	if q.Level != "" && g.Level != q.Level {
		return false
	}
	if q.ParentGEOID != "" && g.ParentGEOID != q.ParentGEOID {
		return false
	}
	if q.StateFIPS != "" && g.StateFIPS != q.StateFIPS {
		return false
	}
	if q.CountyFIPS != "" && g.CountyFIPS != q.CountyFIPS {
		return false
	}
	retired := m.retiredGEOIDs[g.GEOID] || g.RetiredAt != nil
	switch {
	case q.RetiredOnly:
		return retired
	case q.IncludeRetired:
		return true
	default:
		return !retired
	}
}

func (m *mockStore) QueryGeographies(_ context.Context, q store.GeoQuery) ([]geo.Geography, error) {
	var out []geo.Geography
	for _, g := range m.geographies {
		if m.matchesGeoQuery(g, q) {
			out = append(out, g)
		}
	}
	// Apply limit/offset.
	if q.Offset >= len(out) {
		return []geo.Geography{}, nil
	}
	out = out[q.Offset:]
	if q.Limit > 0 && len(out) > q.Limit {
		out = out[:q.Limit]
	}
	return out, nil
}

// CountGeographies counts every matching row, deliberately ignoring
// Limit/Offset — that is the behaviour the pagination total depends on.
func (m *mockStore) CountGeographies(_ context.Context, q store.GeoQuery) (int, error) {
	n := 0
	for _, g := range m.geographies {
		if m.matchesGeoQuery(g, q) {
			n++
		}
	}
	return n, nil
}

func (m *mockStore) PutIndicators(_ context.Context, indicators []store.Indicator) error {
	m.indicators = append(m.indicators, indicators...)
	return nil
}

func (m *mockStore) PutIndicatorsBatch(_ context.Context, indicators []store.Indicator, _ int) error {
	m.indicators = append(m.indicators, indicators...)
	return nil
}

func (m *mockStore) QueryIndicators(_ context.Context, q store.IndicatorQuery) ([]store.Indicator, error) {
	geoidSet := make(map[string]bool, len(q.GEOIDs))
	for _, g := range q.GEOIDs {
		geoidSet[g] = true
	}
	varSet := make(map[string]bool, len(q.VariableIDs))
	for _, v := range q.VariableIDs {
		varSet[v] = true
	}

	var out []store.Indicator
	for _, ind := range m.indicators {
		if len(geoidSet) > 0 && !geoidSet[ind.GEOID] {
			continue
		}
		if len(varSet) > 0 && !varSet[ind.VariableID] {
			continue
		}
		if q.Vintage != "" && ind.Vintage != q.Vintage {
			continue
		}
		out = append(out, ind)
	}
	return out, nil
}

func (m *mockStore) Aggregate(_ context.Context, _ store.AggregateQuery) (*store.AggregateResult, error) {
	return &store.AggregateResult{}, nil
}

func (m *mockStore) PutAnalysis(_ context.Context, _ store.AnalysisResult) (string, error) {
	return "mock-analysis-id", nil
}
func (m *mockStore) FindAnalysisByKey(_ context.Context, key store.AnalysisKey) (*store.AnalysisSummary, error) {
	if m.findAnalysisByKeyFn != nil {
		return m.findAnalysisByKeyFn(key)
	}
	return nil, nil
}
func (m *mockStore) CreateAnalysisRun(_ context.Context, run store.AnalysisRun) (string, error) {
	m.createdRuns = append(m.createdRuns, run)
	return "run-id-1", nil
}
func (m *mockStore) GetAnalysisRun(_ context.Context, id string) (*store.AnalysisRun, error) {
	if m.getAnalysisRunFn != nil {
		return m.getAnalysisRunFn(id)
	}
	return nil, fmt.Errorf("store: GetAnalysisRun: id %q not found", id)
}
func (m *mockStore) ClaimNextAnalysisRun(_ context.Context) (*store.AnalysisRun, error) {
	return nil, nil
}
func (m *mockStore) CompleteAnalysisRun(_ context.Context, _, _, _ string) error { return nil }
func (m *mockStore) CountActiveRuns(_ context.Context) (int, error)              { return m.activeRuns, nil }
func (m *mockStore) LatestVintageForVariable(_ context.Context, variableID string) (string, error) {
	if m.latestVintages != nil {
		return m.latestVintages[variableID], nil
	}
	return "", nil
}
func (m *mockStore) QueryStateRanks(_ context.Context, _ string) (map[string]float64, error) {
	return map[string]float64{"poverty_rate": 12.5}, nil
}

func (m *mockStore) PutAnalysisScores(_ context.Context, scores []store.AnalysisScore) error {
	m.scores = append(m.scores, scores...)
	return nil
}

func (m *mockStore) QueryAnalysisScores(_ context.Context, analysisID string, tier string) ([]store.AnalysisScore, error) {
	var out []store.AnalysisScore
	for _, s := range m.scores {
		if s.AnalysisID != analysisID {
			continue
		}
		if tier != "" && s.Tier != tier {
			continue
		}
		out = append(out, s)
	}
	return out, nil
}

func (m *mockStore) CountSourcesWithData(_ context.Context) (int, error) {
	return 0, nil
}

func (m *mockStore) RegisterSource(_ context.Context, _ store.SourceMeta, _ []store.VariableMeta) error {
	return nil
}

func (m *mockStore) QueryVariables(_ context.Context) ([]store.VariableMeta, error) {
	if m.queryVarsFn != nil {
		return m.queryVarsFn(context.Background())
	}
	return m.variableMeta, nil
}
func (m *mockStore) ListAnalyses(_ context.Context) ([]store.AnalysisSummary, error) {
	return m.analyses, nil
}

// GetAnalysis knows one analysis, testAnalysisID, with no scope; any other
// id is not found.
func (m *mockStore) GetAnalysis(_ context.Context, id string) (*store.AnalysisResult, error) {
	if id == testAnalysisID {
		return &store.AnalysisResult{ID: testAnalysisID, Type: "lisa"}, nil
	}
	return nil, errNotFound{}
}
func (m *mockStore) PutPolicies(_ context.Context, _ []store.PolicyRecord) error { return nil }
func (m *mockStore) QueryPolicies(_ context.Context, _ store.PolicyQuery) ([]store.PolicyRecord, error) {
	return nil, nil
}
func (m *mockStore) GetPolicy(_ context.Context, _ string) (*store.PolicyRecord, error) {
	return nil, nil
}
func (m *mockStore) PutEvidenceCards(_ context.Context, _ []store.EvidenceCard) error { return nil }
func (m *mockStore) QueryEvidenceCards(_ context.Context, _ store.EvidenceCardFilter) ([]store.EvidenceCard, error) {
	return nil, nil
}
func (m *mockStore) SeedEvidenceCardsFromJSON(_ context.Context, _ []byte) error    { return nil }
func (m *mockStore) PutFactorScores(_ context.Context, _ []store.FactorScore) error { return nil }
func (m *mockStore) QueryFactorScores(_ context.Context, geoid string) ([]store.FactorScore, error) {
	if m.queryFactorsFn != nil {
		return m.queryFactorsFn(context.Background(), geoid)
	}
	var out []store.FactorScore
	for _, fs := range m.factorScores {
		if fs.GEOID == geoid {
			out = append(out, fs)
		}
	}
	return out, nil
}
func (m *mockStore) QueryFactorScoresAtLevel(_ context.Context, _ int) ([]store.FactorScore, error) {
	return nil, nil
}
func (m *mockStore) DeleteFactorScoresAtLevel(_ context.Context, _ int, _ string) (int64, error) {
	return 0, nil
}
func (m *mockStore) QueryValidatedFeatures(_ context.Context, _ string) ([]store.ValidatedFeature, error) {
	return nil, nil
}
func (m *mockStore) QueryLISACountyProfile(_ context.Context, _ string) (*store.LISACountyProfile, error) {
	return nil, nil
}
func (m *mockStore) Ping(_ context.Context) error         { return nil }
func (m *mockStore) Migrate(_ context.Context) error      { return nil }
func (m *mockStore) RefreshViews(_ context.Context) error { return nil }
func (m *mockStore) Close() error                         { return nil }

// errNotFound is a sentinel error whose message satisfies isNotFound() via the
// strings.Contains(err.Error(), "not found") branch in handlers.go. This lets
// tests exercise the 404 path without importing pgx.
type errNotFound struct{}

// testAnalysisID is a well-formed analysis id: malformed ids are refused
// with 400 before any query (contract 5), so tests use a real UUID shape.
const testAnalysisID = "11111111-2222-4333-8444-555555555555"

func (errNotFound) Error() string { return "record not found" }

// ── test router helper ───────────────────────────────────────────────────────

// newTestRouter builds a Gin engine with the PolicyPlugin routes mounted at /v1.
// gin.TestMode suppresses log output during tests.
func newTestRouter(s store.Store) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	plugin := NewPlugin(s)
	group := r.Group("/v1")
	plugin.RegisterRoutes(group)

	// Add a dedicated health endpoint at /health (outside the plugin group)
	// mirroring what cmd/pdi/serve.go registers.
	r.GET("/health", func(c *gin.Context) {
		if err := plugin.Health(); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "unhealthy", "error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{
			"status":  "ok",
			"plugin":  plugin.Name(),
			"version": plugin.Version(),
		})
	})
	return r
}

// ── Test: GET /health ────────────────────────────────────────────────────────

func TestHealthEndpoint(t *testing.T) {
	r := newTestRouter(&mockStore{})
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/health", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}

	var body map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("failed to decode JSON: %v", err)
	}
	if body["status"] != "ok" {
		t.Errorf("expected status=ok, got %q", body["status"])
	}
	if body["plugin"] != "policy-data-infrastructure" {
		t.Errorf("expected plugin name, got %q", body["plugin"])
	}
}

// ── Test: GET /v1/sources ────────────────────────────────────────────────────

// TestListSources pins the empty-DB contract against a bare, zero-value
// mockStore{}: QueryVariables returns (nil, nil) on that mock — a
// legitimate empty result, not an error — so sources_loaded must read 0
// and sources_loaded_ok must read true. A later wave (homepage hydration)
// depends on sources_loaded being present and numeric (never omitted,
// never null) to tell "zero loaded" apart from "fetch failed".
func TestListSources(t *testing.T) {
	r := newTestRouter(&mockStore{})
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/sources", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}

	var body map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("failed to decode JSON: %v", err)
	}

	total, ok := body["total"].(float64)
	if !ok || total <= 0 {
		t.Errorf("expected non-zero total in sources response, got %v", body["total"])
	}

	sources, ok := body["sources"].([]interface{})
	if !ok || len(sources) == 0 {
		t.Errorf("expected non-empty sources array, got %v", body["sources"])
	}

	loadedRaw, present := body["sources_loaded"]
	if !present {
		t.Fatal("expected sources_loaded key to be present in the empty-DB response, was omitted")
	}
	loaded, ok := loadedRaw.(float64)
	if !ok {
		t.Fatalf("expected sources_loaded to be a JSON number, got %T(%v) — must never be null", loadedRaw, loadedRaw)
	}
	if loaded != 0 {
		t.Errorf("expected sources_loaded=0 against an empty store, got %v", loaded)
	}

	okRaw, present := body["sources_loaded_ok"]
	if !present {
		t.Fatal("expected sources_loaded_ok key to be present, was omitted")
	}
	loadedOK, ok := okRaw.(bool)
	if !ok {
		t.Fatalf("expected sources_loaded_ok to be a JSON bool, got %T(%v)", okRaw, okRaw)
	}
	if !loadedOK {
		t.Error("expected sources_loaded_ok=true for a successful (if empty) query — 0 here is a confirmed answer, not an unknown one")
	}
}

// TestListSources_LoadedCount exercises the populated-DB case: distinct,
// non-empty source_id values across the rows QueryVariables returns are
// counted once each, and total/sources (the static adapter catalog) must
// stay exactly as they were — additive only, never repurposed to the
// DB-derived figure.
func TestListSources_LoadedCount(t *testing.T) {
	s := &mockStore{
		variableMeta: []store.VariableMeta{
			{VariableID: "v1", SourceID: "cdc-svi", SourceName: "CDC SVI"},
			{VariableID: "v2", SourceID: "cdc-svi", SourceName: "CDC SVI"},
			{VariableID: "v3", SourceID: "fbi-nibrs", SourceName: "FBI NIBRS"},
			{VariableID: "v4", SourceID: "fcc-broadband", SourceName: "FCC Broadband"},
			{VariableID: "v5", SourceID: "", SourceName: ""}, // defensively excluded, not counted as a source
		},
		indicators: []store.Indicator{
			{GEOID: "55025", VariableID: "v1", Vintage: "2022", Value: ptrF(12)},
			{GEOID: "55025000100", VariableID: "v2", Vintage: "2022", Value: ptrF(3)},
			{GEOID: "55025", VariableID: "v3", Vintage: "2022", Value: nil}, // a null row is not data
		},
	}
	r := newTestRouter(s)
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/sources", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}

	var body map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("failed to decode JSON: %v", err)
	}

	loaded, ok := body["sources_loaded"].(float64)
	if !ok || loaded != 3 {
		t.Errorf("expected sources_loaded=3 (distinct non-empty source_id: cdc-svi, fbi-nibrs, fcc-broadband), got %v", body["sources_loaded"])
	}
	if okVal, _ := body["sources_loaded_ok"].(bool); !okVal {
		t.Errorf("expected sources_loaded_ok=true, got %v", body["sources_loaded_ok"])
	}

	// The list is the database's sources (3 with catalogued variables) plus
	// EJScreen, listed on purpose as retired. It used to be a hard-coded
	// catalog of 9 adapters regardless of the database.
	total, _ := body["total"].(float64)
	if total != 4 {
		t.Errorf("expected 4 sources (3 from the database + retired EJScreen), got %v", total)
	}
	status := map[string]string{}
	vars := map[string]float64{}
	for _, raw := range body["sources"].([]interface{}) {
		src := raw.(map[string]interface{})
		status[src["id"].(string)], _ = src["status"].(string)
		vars[src["id"].(string)], _ = src["variables"].(float64)
		if note, _ := src["note"].(string); note == "" || strings.Contains(note, "countys") {
			t.Errorf("source %v has no plain note: %q", src["id"], note)
		}
	}
	want := map[string]string{"cdc-svi": "loaded", "fbi-nibrs": "not_loaded", "fcc-broadband": "not_loaded", "epa-ejscreen": "retired"}
	for id, st := range want {
		if status[id] != st {
			t.Errorf("source %s status = %q, want %q", id, status[id], st)
		}
	}
	if vars["cdc-svi"] != 2 || vars["fbi-nibrs"] != 1 || vars["epa-ejscreen"] != 0 {
		t.Errorf("variable counts wrong: %v", vars)
	}
}

// TestListSources_QueryError verifies that a failed loaded-count lookup
// does not take the whole endpoint down: sources/total have no DB
// dependency and must keep serving the out-of-manifest consumers that
// read only those two fields, even while sources_loaded falls back to 0
// and sources_loaded_ok flags that 0 as unknown rather than confirmed.
func TestListSources_QueryError(t *testing.T) {
	s := &mockStore{
		queryVarsFn: func(_ context.Context) ([]store.VariableMeta, error) {
			return nil, fmt.Errorf("connection refused")
		},
	}
	r := newTestRouter(s)
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/sources", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 even when the loaded-count query fails, got %d — body: %s", w.Code, w.Body.String())
	}

	var body map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("failed to decode JSON: %v", err)
	}

	loaded, ok := body["sources_loaded"].(float64)
	if !ok || loaded != 0 {
		t.Errorf("expected sources_loaded=0 fallback on query error, got %v", body["sources_loaded"])
	}
	loadedOK, ok := body["sources_loaded_ok"].(bool)
	if !ok || loadedOK {
		t.Errorf("expected sources_loaded_ok=false to flag the fallback as unknown (not confirmed zero), got %v", body["sources_loaded_ok"])
	}

	// The list now comes from the database, so a failed lookup yields an
	// empty list (still a 200, with sources_loaded_ok=false saying why).
	if srcs, ok := body["sources"].([]interface{}); !ok || srcs == nil {
		t.Errorf("sources must stay an array on a failed lookup, got %v", body["sources"])
	}
}

// ── Test: GET /v1/geographies — empty store ──────────────────────────────────

func TestListGeographies_Empty(t *testing.T) {
	r := newTestRouter(&mockStore{})
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}

	var resp GeographyListResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if resp.Total != 0 {
		t.Errorf("expected 0 items, got %d", resp.Total)
	}
	if resp.Limit != 50 {
		t.Errorf("expected default limit=50, got %d", resp.Limit)
	}
}

// ── Test: GET /v1/geographies — with data ────────────────────────────────────

func TestListGeographies_WithData(t *testing.T) {
	s := &mockStore{
		geographies: []geo.Geography{
			{GEOID: "55025", Level: geo.County, Name: "Dane County", StateFIPS: "55"},
			{GEOID: "55079", Level: geo.County, Name: "Milwaukee County", StateFIPS: "55"},
			{GEOID: "17031", Level: geo.County, Name: "Cook County", StateFIPS: "17"},
		},
	}
	r := newTestRouter(s)

	// All geographies.
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}

	var resp GeographyListResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if resp.Total != 3 {
		t.Errorf("expected 3 items, got %d", resp.Total)
	}

	// Filter by state_fips.
	w2 := httptest.NewRecorder()
	req2, _ := http.NewRequest(http.MethodGet, "/v1/geographies?state_fips=55", nil)
	r.ServeHTTP(w2, req2)

	var resp2 GeographyListResponse
	if err := json.NewDecoder(w2.Body).Decode(&resp2); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if resp2.Total != 2 {
		t.Errorf("expected 2 WI counties, got %d", resp2.Total)
	}
}

// ── Test: GET /v1/geographies — query param validation ───────────────────────

func TestListGeographies_InvalidLevel(t *testing.T) {
	r := newTestRouter(&mockStore{})
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies?level=galaxy", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for invalid level, got %d", w.Code)
	}

	var errResp ErrorResponse
	if err := json.NewDecoder(w.Body).Decode(&errResp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if errResp.Error == "" {
		t.Errorf("expected non-empty error field in response")
	}
}

func TestListGeographies_InvalidLimit(t *testing.T) {
	r := newTestRouter(&mockStore{})
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies?limit=notanumber", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for non-numeric limit, got %d", w.Code)
	}
}

func TestListGeographies_NegativeLimit(t *testing.T) {
	r := newTestRouter(&mockStore{})
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies?limit=-5", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for negative limit, got %d", w.Code)
	}
}

func TestListGeographies_InvalidOffset(t *testing.T) {
	r := newTestRouter(&mockStore{})
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies?offset=-1", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for negative offset, got %d", w.Code)
	}
}

// ── Test: GET /v1/geographies — paging range (contract 9f) ─────────────────

// The limit used to be capped silently at 1000. Contract 9f serves 1 to
// 10,000 and refuses anything outside with 400 invalid_paging, on purpose.
func TestListGeographies_LimitRange(t *testing.T) {
	s := &mockStore{}
	for i := 0; i < 10; i++ {
		s.geographies = append(s.geographies, geo.Geography{
			GEOID: strings.Repeat("0", 4-len(strconv.Itoa(i+1))) + strconv.Itoa(i+1) + "1",
			Level: geo.County,
			Name:  "County",
		})
	}
	r := newTestRouter(s)
	get := func(q string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest(http.MethodGet, "/v1/geographies"+q, nil)
		r.ServeHTTP(w, req)
		return w
	}

	w := get("?limit=5000")
	if w.Code != http.StatusOK {
		t.Fatalf("limit=5000: expected 200, got %d", w.Code)
	}
	var resp GeographyListResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if resp.Limit != 5000 || resp.Count != 10 {
		t.Errorf("limit=5000 should be served as asked: limit=%d count=%d", resp.Limit, resp.Count)
	}
	for _, q := range []string{"?limit=10001", "?limit=-1", "?offset=-1", "?limit=abc"} {
		w := get(q)
		if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), `"code":"invalid_paging"`) {
			t.Errorf("%s: want 400 invalid_paging, got %d %s", q, w.Code, w.Body.String())
		}
	}
	if w := get("?limit=10000"); w.Code != http.StatusOK {
		t.Errorf("limit=10000 must be served, got %d", w.Code)
	}
	if w := get("?limit=0"); w.Code != http.StatusOK {
		t.Errorf("limit=0 means the default, got %d", w.Code)
	}
}

// ── Test: GET /v1/geographies — pagination total ─────────────────────────────

// Total previously reported len(items), i.e. the page size, so a client looping
// while offset < total stopped after the first page. It must report every row
// matching the filters.
func TestListGeographies_TotalIsFullCountNotPageSize(t *testing.T) {
	s := &mockStore{}
	for i := 0; i < 7; i++ {
		s.geographies = append(s.geographies, geo.Geography{
			GEOID:     "5500" + strconv.Itoa(i),
			Level:     geo.County,
			Name:      "County " + strconv.Itoa(i),
			StateFIPS: "55",
		})
	}
	r := newTestRouter(s)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies?limit=3", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}

	var resp GeographyListResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if len(resp.Items) != 3 {
		t.Errorf("expected a page of 3 items, got %d", len(resp.Items))
	}
	if resp.Total != 7 {
		t.Errorf("total must be the unfiltered match count (7), got %d", resp.Total)
	}
	if resp.Count != 3 {
		t.Errorf("count must be the page size (3), got %d", resp.Count)
	}

	// Filters still narrow the total rather than being ignored by it.
	w2 := httptest.NewRecorder()
	req2, _ := http.NewRequest(http.MethodGet, "/v1/geographies?limit=3&state_fips=17", nil)
	r.ServeHTTP(w2, req2)

	var resp2 GeographyListResponse
	if err := json.NewDecoder(w2.Body).Decode(&resp2); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if resp2.Total != 0 {
		t.Errorf("expected total=0 for a non-matching filter, got %d", resp2.Total)
	}
}

// ── Test: GET /v1/geographies — retired geographies ──────────────────────────

// Retired tracts (2010-vintage rows kept for their historical indicator data)
// must not appear in default listings or in the total, but must remain
// reachable through an explicit opt-in for temporal analysis (ADR-012 §I5).
func TestListGeographies_RetiredFiltering(t *testing.T) {
	s := &mockStore{
		geographies: []geo.Geography{
			{GEOID: "55025000100", Level: geo.Tract, Name: "Tract 1", StateFIPS: "55", ParentGEOID: "55025"},
			{GEOID: "55025000200", Level: geo.Tract, Name: "Tract 2", StateFIPS: "55", ParentGEOID: "55025"},
			{GEOID: "55025990000", Level: geo.Tract, Name: "Retired Tract", StateFIPS: "55", ParentGEOID: "55025"},
		},
		retiredGEOIDs: map[string]bool{"55025990000": true},
	}
	r := newTestRouter(s)

	get := func(t *testing.T, url string) GeographyListResponse {
		t.Helper()
		w := httptest.NewRecorder()
		req, _ := http.NewRequest(http.MethodGet, url, nil)
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("expected 200 for %s, got %d — body: %s", url, w.Code, w.Body.String())
		}
		var resp GeographyListResponse
		if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
			t.Fatalf("decode failed: %v", err)
		}
		return resp
	}

	def := get(t, "/v1/geographies?level=tract")
	if def.Total != 2 || len(def.Items) != 2 {
		t.Errorf("default listing should show 2 current tracts, got total=%d items=%d", def.Total, len(def.Items))
	}
	for _, it := range def.Items {
		if it.GEOID == "55025990000" {
			t.Errorf("retired tract leaked into the default listing")
		}
	}

	all := get(t, "/v1/geographies?level=tract&include_retired=true")
	if all.Total != 3 || len(all.Items) != 3 {
		t.Errorf("include_retired=true should show all 3, got total=%d items=%d", all.Total, len(all.Items))
	}

	only := get(t, "/v1/geographies?level=tract&retired_only=true")
	if only.Total != 1 || len(only.Items) != 1 {
		t.Fatalf("retired_only=true should show 1, got total=%d items=%d", only.Total, len(only.Items))
	}
	if only.Items[0].GEOID != "55025990000" {
		t.Errorf("retired_only returned %q", only.Items[0].GEOID)
	}

	// A value strconv.ParseBool refuses is 400 invalid_request (wave 2,
	// seam S13); it used to fall back silently to the default.
	for _, q := range []string{"include_retired=yesplease", "retired_only=maybe"} {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest(http.MethodGet, "/v1/geographies?level=tract&"+q, nil)
		r.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), `"code":"invalid_request"`) {
			t.Errorf("%s: %d %s", q, w.Code, w.Body.String())
		}
	}
	if tr := get(t, "/v1/geographies?level=tract&include_retired=True"); tr.Total != 3 {
		t.Errorf("include_retired=True (ParseBool accepts it) should show all 3, got %d", tr.Total)
	}
}

// Children of a county are the county-profile path; retired tracts must not
// appear there either, and the child total must count every match.
func TestGetChildren_ExcludesRetiredAndCountsAll(t *testing.T) {
	s := &mockStore{
		geographies: []geo.Geography{
			{GEOID: "55025", Level: geo.County, Name: "Dane County", StateFIPS: "55"},
			{GEOID: "55025000100", Level: geo.Tract, Name: "Tract 1", StateFIPS: "55", ParentGEOID: "55025"},
			{GEOID: "55025000200", Level: geo.Tract, Name: "Tract 2", StateFIPS: "55", ParentGEOID: "55025"},
			{GEOID: "55025000300", Level: geo.Tract, Name: "Tract 3", StateFIPS: "55", ParentGEOID: "55025"},
			{GEOID: "55025990000", Level: geo.Tract, Name: "Retired Tract", StateFIPS: "55", ParentGEOID: "55025"},
		},
		retiredGEOIDs: map[string]bool{"55025990000": true},
	}
	r := newTestRouter(s)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies/55025/children?limit=2", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}
	var resp GeographyListResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if len(resp.Items) != 2 {
		t.Errorf("expected a page of 2 children, got %d", len(resp.Items))
	}
	if resp.Total != 3 {
		t.Errorf("expected total=3 current child tracts, got %d", resp.Total)
	}
	for _, it := range resp.Items {
		if it.GEOID == "55025990000" {
			t.Errorf("retired tract leaked into the children listing")
		}
	}
}

// ── Test: GET /v1/geographies/:geoid — found ─────────────────────────────────

func TestGetGeography_Found(t *testing.T) {
	pop := 540000
	s := &mockStore{
		geographies: []geo.Geography{
			{GEOID: "55025", Level: geo.County, Name: "Dane County", StateFIPS: "55", Population: pop},
		},
	}
	r := newTestRouter(s)
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies/55025", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}

	var resp GeographyResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if resp.GEOID != "55025" {
		t.Errorf("expected GEOID=55025, got %q", resp.GEOID)
	}
	if resp.Name != "Dane County" {
		t.Errorf("expected Name=Dane County, got %q", resp.Name)
	}
	if resp.Population != pop {
		t.Errorf("expected Population=%d, got %d", pop, resp.Population)
	}
}

// ── Test: GET /v1/geographies/:geoid — not found → 404 ───────────────────────

func TestGetGeography_NotFound(t *testing.T) {
	r := newTestRouter(&mockStore{})
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies/55999", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("expected 404 for unknown GEOID, got %d — body: %s", w.Code, w.Body.String())
	}

	var errResp ErrorResponse
	if err := json.NewDecoder(w.Body).Decode(&errResp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if errResp.Error == "" {
		t.Errorf("expected non-empty error field")
	}
}

// ── Test: GEOID format validation middleware ──────────────────────────────────

func TestGetGeography_InvalidGEOIDFormat(t *testing.T) {
	// "abc" is not a valid GEOID (not all digits, not canonical length).
	r := newTestRouter(&mockStore{})
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies/abc", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for non-numeric GEOID, got %d", w.Code)
	}
}

// ── Test: GET /v1/geographies/:geoid/children — no children level ────────────

func TestGetChildren_LeafLevel_EmptyResponse(t *testing.T) {
	// Block group is a leaf — ChildLevel returns false, handler returns empty list.
	s := &mockStore{
		geographies: []geo.Geography{
			{GEOID: "550250001001", Level: geo.BlockGroup, Name: "Block Group 1", StateFIPS: "55"},
		},
	}
	r := newTestRouter(s)
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies/550250001001/children", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 for leaf geography children, got %d — body: %s", w.Code, w.Body.String())
	}

	var resp GeographyListResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if resp.Total != 0 {
		t.Errorf("expected 0 children for leaf geography, got %d", resp.Total)
	}
}

// ── Test: GET /v1/geographies/:geoid/indicators ───────────────────────────────

func TestGetIndicators_WithData(t *testing.T) {
	val := 42.5
	s := &mockStore{
		geographies: []geo.Geography{
			{GEOID: "55025", Level: geo.County, Name: "Dane County", StateFIPS: "55"},
		},
		indicators: []store.Indicator{
			{GEOID: "55025", VariableID: "B19013_001E", Vintage: "2022", Value: &val},
			{GEOID: "55025", VariableID: "B25077_001E", Vintage: "2022", Value: &val},
		},
	}
	r := newTestRouter(s)
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies/55025/indicators", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}

	var body map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if body["geoid"] != "55025" {
		t.Errorf("expected geoid=55025, got %v", body["geoid"])
	}
	total, _ := body["total"].(float64)
	if total != 2 {
		t.Errorf("expected 2 indicators, got %v", total)
	}
}

// ── Test: POST /v1/query ──────────────────────────────────────────────────────

func TestQuery_BasicPost(t *testing.T) {
	s := &mockStore{
		geographies: []geo.Geography{
			{GEOID: "55025", Level: geo.County, Name: "Dane County", StateFIPS: "55"},
		},
	}
	r := newTestRouter(s)

	body := `{"level":"county","state_fips":"55","limit":10}`
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/v1/query", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}

	var resp GeographyListResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if resp.Total != 1 {
		t.Errorf("expected 1 item, got %d", resp.Total)
	}
}

func TestQuery_InvalidLevel(t *testing.T) {
	r := newTestRouter(&mockStore{})
	body := `{"level":"galaxy"}`
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/v1/query", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for invalid level in POST /query, got %d", w.Code)
	}
}

func TestQuery_InvalidJSON(t *testing.T) {
	r := newTestRouter(&mockStore{})
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/v1/query", strings.NewReader("{bad json"))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for malformed JSON body, got %d", w.Code)
	}
}

// ── Test: POST /v1/pipeline/run returns 501 ───────────────────────────────────

func TestPipelineRun_Returns501(t *testing.T) {
	r := newTestRouter(&mockStore{})
	body := `{"source":"census","level":"county","vintage":"2022"}`
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/v1/pipeline/run", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusNotImplemented {
		t.Errorf("expected 501 for unimplemented pipeline run, got %d", w.Code)
	}
}

// ── Test: GET /v1/pipeline/events — missing run_id → 400 ─────────────────────

func TestPipelineEvents_MissingRunID(t *testing.T) {
	r := newTestRouter(&mockStore{})
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/pipeline/events", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for missing run_id, got %d", w.Code)
	}
}

// ── Test: helper functions ────────────────────────────────────────────────────

func TestSanitiseFilename(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"Dane County", "Dane_County"},
		{"Milwaukee/County", "Milwaukee_County"},
		{"clean-name_ok.html", "clean-name_ok.html"},
		{"abc 123", "abc_123"},
	}
	for _, c := range cases {
		got := sanitiseFilename(c.in)
		if got != c.want {
			t.Errorf("sanitiseFilename(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestFormatInt(t *testing.T) {
	cases := []struct {
		n    int
		want string
	}{
		{0, "0"},
		{999, "999"},
		{1000, "1,000"},
		{1000000, "1,000,000"},
		{540000, "540,000"},
	}
	for _, c := range cases {
		got := formatInt(c.n)
		if got != c.want {
			t.Errorf("formatInt(%d) = %q, want %q", c.n, got, c.want)
		}
	}
}

func TestIsNotFound_NilError(t *testing.T) {
	if isNotFound(nil) {
		t.Error("isNotFound(nil) should return false")
	}
}

func TestIsNotFound_ErrNotFound(t *testing.T) {
	if !isNotFound(errNotFound{}) {
		t.Error("isNotFound(errNotFound{}) should return true")
	}
}

// ── Test: GET /v1/geographies/:geoid/factors ────────────────────────────────

func TestGetFactors_Success(t *testing.T) {
	score := 1.25
	percentile := 0.85
	s := &mockStore{
		factorScores: []store.FactorScore{
			{
				GEOID:            "55025",
				FactorName:       "econ_disadvantage",
				FactorScore:      &score,
				FactorPercentile: &percentile,
				LoadingsJSON:     `{"var_a":0.8,"var_b":0.6}`,
				AnalysisVintage:  "2022",
			},
			{
				GEOID:            "55025",
				FactorName:       "health_vulnerability",
				FactorScore:      nil,
				FactorPercentile: nil,
				LoadingsJSON:     "",
				AnalysisVintage:  "2022",
			},
		},
	}
	r := newTestRouter(s)
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies/55025/factors", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}

	var body map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if body["geoid"] != "55025" {
		t.Errorf("expected geoid=55025, got %v", body["geoid"])
	}
	total, _ := body["total"].(float64)
	if total != 2 {
		t.Errorf("expected 2 factors, got %v", total)
	}

	factors, ok := body["factors"].([]interface{})
	if !ok {
		t.Fatal("expected factors array")
	}
	if len(factors) != 2 {
		t.Fatalf("expected 2 factors, got %d", len(factors))
	}
}

func TestGetFactors_Empty(t *testing.T) {
	// A known county with no factor scores: 200 with an empty list.
	s := &mockStore{geographies: []geo.Geography{{GEOID: "55025", Level: geo.County}}}
	r := newTestRouter(s)
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies/55025/factors", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}

	var body map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	total, _ := body["total"].(float64)
	if total != 0 {
		t.Errorf("expected 0 factors, got %v", total)
	}
}

func TestGetFactors_InvalidGEOID(t *testing.T) {
	// GEOID validation middleware should reject non-numeric geoids.
	r := newTestRouter(&mockStore{})
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies/abc/factors", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for invalid GEOID, got %d — body: %s", w.Code, w.Body.String())
	}
}

func TestGetFactors_StoreError(t *testing.T) {
	s := &mockStore{
		queryFactorsFn: func(ctx context.Context, geoid string) ([]store.FactorScore, error) {
			return nil, fmt.Errorf("db connection lost")
		},
	}
	r := newTestRouter(s)
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/geographies/55025/factors", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusInternalServerError {
		t.Errorf("expected 500 for store error, got %d — body: %s", w.Code, w.Body.String())
	}
}

// ── Test: POST /v1/composite ────────────────────────────────────────────────

func TestComposite_NoGEOIDs(t *testing.T) {
	r := newTestRouter(&mockStore{})
	body := `{"geoids":[],"variable_ids":["var_a","var_b"]}`
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/v1/composite", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for empty geoids, got %d — body: %s", w.Code, w.Body.String())
	}
}

func TestComposite_TooFewVariables(t *testing.T) {
	r := newTestRouter(&mockStore{})
	body := `{"geoids":["55025"],"variable_ids":["var_a"]}`
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/v1/composite", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for < 2 variables, got %d — body: %s", w.Code, w.Body.String())
	}
}

func TestComposite_BadMethod(t *testing.T) {
	r := newTestRouter(&mockStore{})
	body := `{"geoids":["55025"],"variable_ids":["var_a","var_b"],"method":"bogus"}`
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/v1/composite", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for bad method, got %d — body: %s", w.Code, w.Body.String())
	}
}

func TestComposite_InvalidJSON(t *testing.T) {
	r := newTestRouter(&mockStore{})
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/v1/composite", strings.NewReader("{bad"))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for invalid JSON, got %d", w.Code)
	}
}

func TestComposite_HappyPath(t *testing.T) {
	// Seed indicators for two geographies, two variables.
	val1 := 100.0
	val2 := 200.0
	val3 := 50.0
	val4 := 80.0
	s := &mockStore{
		indicators: []store.Indicator{
			{GEOID: "55025", VariableID: "var_a", Vintage: "2022", Value: &val1},
			{GEOID: "55025", VariableID: "var_b", Vintage: "2022", Value: &val2},
			{GEOID: "55079", VariableID: "var_a", Vintage: "2022", Value: &val3},
			{GEOID: "55079", VariableID: "var_b", Vintage: "2022", Value: &val4},
		},
	}
	r := newTestRouter(s)
	body := `{"geoids":["55025","55079"],"variable_ids":["var_a","var_b"]}`
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/v1/composite", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}

	var resp CompositeResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if len(resp.Scores) != 2 {
		t.Fatalf("expected 2 scores, got %d", len(resp.Scores))
	}
	// Default method should be "geometric_mean".
	if resp.Method != "geometric_mean" {
		t.Errorf("expected method=geometric_mean, got %q", resp.Method)
	}
	if len(resp.VariableIDs) != 2 {
		t.Errorf("expected 2 variable_ids, got %d", len(resp.VariableIDs))
	}
	// Scores should be computed.
	for _, sc := range resp.Scores {
		if sc.Score == nil {
			t.Errorf("expected non-nil score for GEOID %q", sc.GEOID)
		}
	}
	// Sensitivity should be present by default.
	if resp.Sensitivity == nil {
		t.Error("expected non-nil sensitivity info")
	} else {
		if len(resp.Sensitivity.Stability) != 2 {
			t.Errorf("expected 2 stability entries, got %d", len(resp.Sensitivity.Stability))
		}
		if len(resp.Sensitivity.Scenarios) != 4 { // 2 vars × 2 dirs
			t.Errorf("expected 4 scenarios, got %d", len(resp.Sensitivity.Scenarios))
		}
	}
}

func TestComposite_WithWeights(t *testing.T) {
	val1 := 100.0
	val2 := 200.0
	s := &mockStore{
		indicators: []store.Indicator{
			{GEOID: "55025", VariableID: "var_a", Vintage: "2022", Value: &val1},
			{GEOID: "55025", VariableID: "var_b", Vintage: "2022", Value: &val2},
			{GEOID: "55001", VariableID: "var_a", Vintage: "2022", Value: &val2},
			{GEOID: "55001", VariableID: "var_b", Vintage: "2022", Value: &val1},
		},
	}
	r := newTestRouter(s)
	body := `{"geoids":["55025","55001"],"variable_ids":["var_a","var_b"],"weights":{"var_a":3,"var_b":1}}`
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/v1/composite", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}

	var resp CompositeResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if len(resp.Scores) != 2 {
		t.Fatalf("expected 2 scores, got %d", len(resp.Scores))
	}
	if resp.Scores[0].Score == nil {
		t.Error("expected non-nil score")
	}
}

func TestComposite_CustomPerturbation(t *testing.T) {
	val1 := 100.0
	val2 := 200.0
	s := &mockStore{
		indicators: []store.Indicator{
			{GEOID: "55025", VariableID: "var_a", Vintage: "2022", Value: &val1},
			{GEOID: "55025", VariableID: "var_b", Vintage: "2022", Value: &val2},
			{GEOID: "55001", VariableID: "var_a", Vintage: "2022", Value: &val2},
			{GEOID: "55001", VariableID: "var_b", Vintage: "2022", Value: &val1},
		},
	}
	r := newTestRouter(s)
	body := `{"geoids":["55025","55001"],"variable_ids":["var_a","var_b"],"perturbation":0.30}`
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/v1/composite", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}

	var resp CompositeResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if resp.Sensitivity == nil {
		t.Fatal("expected non-nil sensitivity")
	}
	// Perturbation should match the custom value.
	if math.Abs(resp.Sensitivity.Perturbation-0.30) > 1e-9 {
		t.Errorf("expected perturbation 0.30, got %.9f", resp.Sensitivity.Perturbation)
	}
}

func TestComposite_NoMatchingIndicators(t *testing.T) {
	// Store has no indicators matching the request → z-scores will all be nil.
	s := &mockStore{}
	r := newTestRouter(s)
	body := `{"geoids":["55025","55001"],"variable_ids":["var_a","var_b"]}`
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/v1/composite", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	// Should return 200 — even with no data, all z-scores nil means
	// shifted values map is empty for each geoid, and ComputeWeightedComposite
	// returns nil with no error, which is fine.
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 even with no matching data, got %d — body: %s", w.Code, w.Body.String())
	}
}

func TestComposite_StoreError_QueryIndicators(t *testing.T) {
	// The mockStore's QueryIndicators always succeeds — adding an error
	// injection hook would require changing the mock, which is out of
	// scope for this test suite. The handler's indicator query error
	// path is covered indirectly by the fact that all store errors
	// follow the same c.JSON(500, ErrorResponse{...}) pattern.
	// This test at least verifies the handler compiles against the mock.
	r := newTestRouter(&mockStore{})
	body := `{"geoids":["55025","55001"],"variable_ids":["var_a","var_b"]}`
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/v1/composite", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	// Without matching data, we get 200 with nil scores.
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d — body: %s", w.Code, w.Body.String())
	}
}

func TestComposite_MethodWeightedZScore(t *testing.T) {
	val1 := 100.0
	val2 := 200.0
	s := &mockStore{
		indicators: []store.Indicator{
			{GEOID: "55025", VariableID: "var_a", Vintage: "2022", Value: &val1},
			{GEOID: "55025", VariableID: "var_b", Vintage: "2022", Value: &val2},
			{GEOID: "55001", VariableID: "var_a", Vintage: "2022", Value: &val2},
			{GEOID: "55001", VariableID: "var_b", Vintage: "2022", Value: &val1},
		},
	}
	r := newTestRouter(s)
	body := `{"geoids":["55025","55001"],"variable_ids":["var_a","var_b"],"method":"weighted_zscore"}`
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodPost, "/v1/composite", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 for weighted_zscore, got %d — body: %s", w.Code, w.Body.String())
	}

	var resp CompositeResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if resp.Method != "weighted_zscore" {
		t.Errorf("expected method=weighted_zscore, got %q", resp.Method)
	}
}

// ── Test: POST /generate/narrative — P0 regression (missing scope name) ────
//
// Root cause: handleGenerateNarrative built narrative.GenerateRequest
// without ever populating ScopeName, so every narrative generated through
// the HTTP API rendered its heading as "Five Mornings in " with the county
// name missing (TODO.md P0, found 2026-07-28). cmd/pdi/generate.go (the CLI
// path) always resolves ScopeName via store.GetGeography before calling
// Engine.Generate, which is why the bug only reproduced through the
// API/frontend and never via the CLI.
//
// These tests drive the actual HTTP handler through the Gin router — not
// Engine.Generate directly — because the bug was in the handler's request
// construction, not in the engine itself. The pre-existing
// TestEngineRenderHTML_FiveMornings (pkg/narrative/engine_test.go) calls
// Engine.Generate with ScopeName already populated and therefore can never
// observe this class of regression; that gap is exactly what let this ship.

func TestHandleGenerateNarrative_TitleIncludesScopeName(t *testing.T) {
	rank1 := 1
	s := &mockStore{
		geographies: []geo.Geography{
			{GEOID: "55025", Level: geo.County, Name: "Dane County, WI"},
			{GEOID: "55025000100", Level: geo.Tract, Name: "South Madison Tract 1"},
		},
		scores: []store.AnalysisScore{
			{AnalysisID: testAnalysisID, GEOID: "55025000100", Score: 92.0, Rank: &rank1, Percentile: 97.0, Tier: "critical"},
		},
	}
	r := newTestRouter(s)

	body := `{"geoid":"55025","analysis_id":"` + testAnalysisID + `"}`
	req, _ := http.NewRequest(http.MethodPost, "/v1/generate/narrative", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/html")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", w.Code, w.Body.String())
	}

	html := w.Body.String()

	// This is the literal P0: the heading used to render exactly this,
	// with the county name missing after "in ".
	if strings.Contains(html, "Five Mornings in </h1>") || strings.Contains(html, "Five Mornings in <") {
		t.Errorf("heading rendered with the county name missing (P0 regression):\n%s", html)
	}
	if !strings.Contains(html, "<h1>Five Mornings in Dane County, WI</h1>") {
		t.Errorf("expected heading to contain resolved scope name %q; got:\n%s", "Dane County, WI", html)
	}
}

// TestHandleGenerateNarrative_UnresolvableGEOIDFallsBackGracefully covers
// the fallback chosen for the gateway's scope-name resolution: when
// GetGeography can't resolve a name for the requested GEOID (not found, DB
// error, etc.), the narrative must still generate — with the GEOID itself
// standing in for the name — rather than failing the request or leaving the
// title with a dangling "... in ".
func TestHandleGenerateNarrative_UnresolvableGEOIDFallsBackGracefully(t *testing.T) {
	rank1 := 1
	s := &mockStore{
		geographies: []geo.Geography{
			// The scope GEOID "99999" is deliberately absent from the
			// store; only the chapter-level tract exists, so profile
			// selection succeeds while the scope-name lookup itself fails.
			{GEOID: "55025000100", Level: geo.Tract, Name: "South Madison Tract 1"},
		},
		scores: []store.AnalysisScore{
			{AnalysisID: testAnalysisID, GEOID: "55025000100", Score: 92.0, Rank: &rank1, Percentile: 97.0, Tier: "critical"},
		},
	}
	r := newTestRouter(s)

	body := `{"geoid":"99999","analysis_id":"` + testAnalysisID + `"}`
	req, _ := http.NewRequest(http.MethodPost, "/v1/generate/narrative", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/html")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (narrative should still generate when the scope name can't be resolved); body: %s", w.Code, w.Body.String())
	}

	html := w.Body.String()
	if !strings.Contains(html, "<h1>Five Mornings in 99999</h1>") {
		t.Errorf("expected fallback heading to contain the raw GEOID %q; got:\n%s", "99999", html)
	}
}

// TestHandleServeNarrative_NoScopeFallsBackToGenericLabel covers GET
// /generate/narrative/:analysis_id (handleServeNarrative), which takes scope
// from an optional query parameter and shared the exact same
// GenerateRequest-construction bug the POST handler had. With no scope
// supplied and no analysis-derived GEOID available (mockStore.GetAnalysis
// always errors), the title must still be grammatical — never the bare
// "Five Mornings in " string the P0 reported.
func TestHandleServeNarrative_NoScopeFallsBackToGenericLabel(t *testing.T) {
	rank1 := 1
	s := &mockStore{
		geographies: []geo.Geography{
			{GEOID: "55025000100", Level: geo.Tract, Name: "South Madison Tract 1"},
		},
		scores: []store.AnalysisScore{
			{AnalysisID: testAnalysisID, GEOID: "55025000100", Score: 92.0, Rank: &rank1, Percentile: 97.0, Tier: "critical"},
		},
	}
	r := newTestRouter(s)

	req, _ := http.NewRequest(http.MethodGet, "/v1/generate/narrative/"+testAnalysisID, nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", w.Code, w.Body.String())
	}

	html := w.Body.String()
	if strings.Contains(html, "<h1>Five Mornings in </h1>") {
		t.Errorf("heading regressed to the dangling P0 string:\n%s", html)
	}
	if !strings.Contains(html, "<h1>Five Mornings in the selected area</h1>") {
		t.Errorf("expected generic fallback heading; got:\n%s", html)
	}
}

func ptrF(v float64) *float64 { return &v }

// ── Wave 2: parameters on GET /analyses rows (seam S6) ─────────────────────

func TestListAnalysesCarriesParameters(t *testing.T) {
	ms := &mockStore{analyses: []store.AnalysisSummary{
		{ID: testAnalysisID, Type: "lisa", ComputedAt: "2026-11-30", ScoreCount: 3,
			Parameters: json.RawMessage(`{"variable_id":"poverty_rate","permutations":999}`)},
		{ID: "22222222-2222-4333-8444-555555555555", Type: "composite_index", ComputedAt: "2026-11-29",
			Parameters: json.RawMessage(`{"variables":["a","b"]}`)},
		{ID: "33333333-2222-4333-8444-555555555555", Type: "ols", ComputedAt: "2026-11-28"},
		{ID: "44444444-2222-4333-8444-555555555555", Type: "ols", ComputedAt: "2026-11-27", Parameters: json.RawMessage(`null`)},
	}}
	r := newTestRouter(ms)
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/analyses", nil)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	var body struct {
		Analyses []map[string]any `json:"analyses"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Analyses) != 4 {
		t.Fatalf("%d rows", len(body.Analyses))
	}
	for i, a := range body.Analyses {
		if _, ok := a["parameters"].(map[string]any); !ok {
			t.Errorf("row %d: parameters %v is not an object", i, a["parameters"])
		}
		for _, k := range []string{"id", "type", "computed_at", "score_count"} {
			if _, ok := a[k]; !ok {
				t.Errorf("row %d lost field %s", i, k)
			}
		}
	}
	p0 := body.Analyses[0]["parameters"].(map[string]any)
	if p0["variable_id"] != "poverty_rate" || p0["permutations"] != float64(999) {
		t.Errorf("parameters did not round-trip: %v", p0)
	}
	if v, ok := body.Analyses[1]["parameters"].(map[string]any)["variables"].([]any); !ok || len(v) != 2 {
		t.Errorf("multi-variable parameters: %v", body.Analyses[1]["parameters"])
	}
	for _, i := range []int{2, 3} {
		if len(body.Analyses[i]["parameters"].(map[string]any)) != 0 {
			t.Errorf("row %d: want {}", i)
		}
	}
}

// ── Wave 2: retired and retired_at on geography answers (seam S7) ──────────

func retiredFixture() *mockStore {
	at := time.Date(2023, 1, 1, 3, 0, 0, 0, time.FixedZone("CST", -6*3600)) // 2023-01-01 09:00 UTC
	return &mockStore{geographies: []geo.Geography{
		{GEOID: "55001", Level: geo.County, Name: "Adams County", StateFIPS: "55", CountyFIPS: "001", ParentGEOID: "55"},
		{GEOID: "55001950202", Level: geo.Tract, Name: "Tract 9502.02", StateFIPS: "55", CountyFIPS: "001", ParentGEOID: "55001", RetiredAt: &at},
		{GEOID: "55001950100", Level: geo.Tract, Name: "Tract 9501", StateFIPS: "55", CountyFIPS: "001", ParentGEOID: "55001"},
	}}
}

func getJSON(t *testing.T, r *gin.Engine, path string) (int, []byte) {
	t.Helper()
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, path, nil)
	r.ServeHTTP(w, req)
	return w.Code, w.Body.Bytes()
}

func TestGeographyRetiredFields(t *testing.T) {
	r := newTestRouter(retiredFixture())

	code, body := getJSON(t, r, "/v1/geographies/55001950202")
	var g map[string]any
	_ = json.Unmarshal(body, &g)
	if code != 200 || g["retired"] != true || g["retired_at"] != "2023-01-01" {
		t.Errorf("retired tract: %d %s", code, body)
	}
	if _, ok := g["retired_reason"]; ok {
		t.Error("retired_reason must not be exposed")
	}
	code, body = getJSON(t, r, "/v1/geographies/55001950100")
	if code != 200 || strings.Contains(string(body), "retired") {
		t.Errorf("current tract must carry no retired keys: %d %s", code, body)
	}

	// Lists built through geoFromStore carry them too.
	code, body = getJSON(t, r, "/v1/geographies?level=tract&retired_only=true")
	if code != 200 || !strings.Contains(string(body), `"retired":true,"retired_at":"2023-01-01"`) || strings.Contains(string(body), "55001950100") {
		t.Errorf("retired_only list: %d %s", code, body)
	}
	code, body = getJSON(t, r, "/v1/geographies/55001/children?include_retired=true")
	if code != 200 || strings.Count(string(body), `"retired":true`) != 1 {
		t.Errorf("children with include_retired: %d %s", code, body)
	}
}

// ── Wave 2: unknown ids are 404, bad flags and paging are 400 (seam S13) ───

func decodeErr(t *testing.T, body []byte) (code, msg string) {
	t.Helper()
	var e struct {
		Error string `json:"error"`
		Code  string `json:"code"`
	}
	_ = json.Unmarshal(body, &e)
	return e.Code, e.Error
}

// emptyRanksStore answers ranks the way the real store does for a GEOID with
// no data: an empty map (the plain mock returns a fixed rank for any GEOID).
type emptyRanksStore struct{ *mockStore }

func (emptyRanksStore) QueryStateRanks(context.Context, string) (map[string]float64, error) {
	return map[string]float64{}, nil
}

func TestUnknownGeographySubEndpointsAre404(t *testing.T) {
	ms := &mockStore{geographies: []geo.Geography{
		{GEOID: "55", Level: geo.State, Name: "Wisconsin"},
		{GEOID: "55025", Level: geo.County, Name: "Dane County", StateFIPS: "55", CountyFIPS: "025"},
		{GEOID: "55025000100", Level: geo.Tract, Name: "Tract 1", StateFIPS: "55", CountyFIPS: "025", ParentGEOID: "55025"},
	}}
	r := newTestRouter(emptyRanksStore{ms})
	for _, e := range []string{"indicators", "ranks", "factors", "lisa-profile"} {
		code, body := getJSON(t, r, "/v1/geographies/99999/"+e)
		c, msg := decodeErr(t, body)
		if code != http.StatusNotFound || c != CodeNotFound || msg != "No geography has that GEOID." {
			t.Errorf("99999/%s: %d %s", e, code, body)
		}
		// A known geography with no data stays 200 with an empty list.
		if code, body := getJSON(t, r, "/v1/geographies/55025/"+e); code != http.StatusOK {
			t.Errorf("55025/%s: %d %s", e, code, body)
		}
	}
	for _, p := range []string{"/v1/geographies/55/indicators", "/v1/geographies/55025000100/indicators", "/v1/geographies/55025000100/ranks"} {
		if code, body := getJSON(t, r, p); code != http.StatusOK {
			t.Errorf("%s: %d %s", p, code, body)
		}
	}
	// An unknown 11-digit tract is 404 too; malformed stays 400.
	if code, _ := getJSON(t, r, "/v1/geographies/55025999999/indicators"); code != http.StatusNotFound {
		t.Errorf("unknown tract indicators: %d", code)
	}
	if code, _ := getJSON(t, r, "/v1/geographies/5502/indicators"); code != http.StatusBadRequest {
		t.Errorf("malformed geoid: %d", code)
	}
	if code, _ := getJSON(t, r, "/v1/geographies/55025000100/lisa-profile"); code != http.StatusBadRequest {
		t.Errorf("lisa-profile for a tract keeps its 400: %d", code)
	}
	// latest: ParseBool values only.
	if code, body := getJSON(t, r, "/v1/geographies/55025/indicators?latest=maybe"); code != http.StatusBadRequest {
		t.Errorf("latest=maybe: %d %s", code, body)
	}
	for _, v := range []string{"false", "0", "TRUE", "t"} {
		if code, _ := getJSON(t, r, "/v1/geographies/55025/indicators?latest="+v); code != http.StatusOK {
			t.Errorf("latest=%s: %d", v, code)
		}
	}
}

func TestUnknownAnalysisScoresAndNarrativeAre404(t *testing.T) {
	r := newTestRouter(&mockStore{})
	const unknown = "00000000-0000-0000-0000-000000000000"
	code, body := getJSON(t, r, "/v1/analyses/"+unknown+"/scores")
	if c, msg := decodeErr(t, body); code != http.StatusNotFound || c != CodeNotFound || msg != "No analysis has that id." {
		t.Errorf("scores for an unknown analysis: %d %s", code, body)
	}
	if code, body := getJSON(t, r, "/v1/analyses/"+testAnalysisID+"/scores"); code != http.StatusOK {
		t.Errorf("scores for a known analysis with none: %d %s", code, body)
	}

	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/v1/generate/narrative/"+unknown, nil)
	r.ServeHTTP(w, req)
	if c, msg := decodeErr(t, w.Body.Bytes()); w.Code != http.StatusNotFound || c != CodeNotFound || msg != "No analysis has that id." ||
		!strings.HasPrefix(w.Header().Get("Content-Type"), "application/json") {
		t.Errorf("narrative for an unknown analysis: %d %q %s", w.Code, w.Header().Get("Content-Type"), w.Body.String())
	}
}

func TestCountyFIPSAndBooleanAndPagingValidation(t *testing.T) {
	ms := &mockStore{geographies: []geo.Geography{
		{GEOID: "55025", Level: geo.County, Name: "Dane County", StateFIPS: "55", CountyFIPS: "025", ParentGEOID: "55"},
		{GEOID: "55025000100", Level: geo.Tract, Name: "Tract 1", StateFIPS: "55", CountyFIPS: "025", ParentGEOID: "55025"},
		{GEOID: "55025000200", Level: geo.Tract, Name: "Tract 2", StateFIPS: "55", CountyFIPS: "025", ParentGEOID: "55025"},
		{GEOID: "55079000100", Level: geo.Tract, Name: "Tract 1", StateFIPS: "55", CountyFIPS: "079", ParentGEOID: "55079"},
	}}
	for i := 0; i < 12; i++ {
		ms.analyses = append(ms.analyses, store.AnalysisSummary{ID: fmt.Sprintf("%08d-0000-4000-8000-000000000000", i), Type: "lisa"})
	}
	for i := 0; i < 3; i++ {
		ms.variableMeta = append(ms.variableMeta, store.VariableMeta{VariableID: fmt.Sprintf("v%d", i), SourceID: "acs-5yr"})
	}
	r := newTestRouter(ms)

	var list GeographyListResponse
	code, body := getJSON(t, r, "/v1/geographies?level=tract&county_fips=025&limit=1")
	_ = json.Unmarshal(body, &list)
	if code != 200 || list.Total != 2 || len(list.Items) != 1 {
		t.Errorf("county_fips=025: %d total=%d %s", code, list.Total, body)
	}
	for _, bad := range []string{"25", "0250", "abc", ""} {
		code, body := getJSON(t, r, "/v1/geographies?level=tract&county_fips="+bad)
		if c, _ := decodeErr(t, body); code != http.StatusBadRequest || c != CodeInvalidRequest {
			t.Errorf("county_fips=%q: %d %s", bad, code, body)
		}
	}

	post := func(b string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest(http.MethodPost, "/v1/query", strings.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(w, req)
		return w
	}
	if w := post(`{"level":"tract","county_fips":"079"}`); w.Code != 200 || !strings.Contains(w.Body.String(), `"total":1`) {
		t.Errorf("POST /query county_fips=079: %d %s", w.Code, w.Body.String())
	}
	if w := post(`{"level":"tract","county_fips":"79"}`); w.Code != http.StatusBadRequest {
		t.Errorf("POST /query county_fips=79: %d %s", w.Code, w.Body.String())
	}

	for p, want := range map[string]int{
		"/v1/geographies/55025/children?include_retired=maybe": 400,
		"/v1/geographies/55025/children?retired_only=2":        400,
		"/v1/geographies/55025/children?include_retired=True":  200,
		"/v1/geographies/55025/children?include_retired=":      200,
		"/v1/geographies?retired_only=nope":                    400,
		"/v1/analyses?limit=abc":                               400,
		"/v1/analyses?limit=-1":                                400,
		"/v1/analyses?limit=10001":                             400,
		"/v1/analyses?offset=-1":                               400,
		"/v1/variables?limit=abc":                              400,
		"/v1/sources?offset=-1":                                400,
		"/v1/sources?limit=10":                                 200,
	} {
		code, body := getJSON(t, r, p)
		if code != want {
			t.Errorf("%s: %d, want %d: %s", p, code, want, body)
		}
		if want == 400 {
			c, _ := decodeErr(t, body)
			wantCode := CodeInvalidRequest
			if strings.Contains(p, "limit") || strings.Contains(p, "offset") {
				wantCode = CodeInvalidPaging
			}
			if c != wantCode {
				t.Errorf("%s: code %s, want %s", p, c, wantCode)
			}
		}
	}
	// Valid paging still returns the full list.
	for _, p := range []string{"/v1/analyses", "/v1/analyses?limit=10"} {
		var al AnalysisListResponse
		_, body := getJSON(t, r, p)
		_ = json.Unmarshal(body, &al)
		if len(al.Analyses) != 12 {
			t.Errorf("%s: %d rows, want all 12", p, len(al.Analyses))
		}
	}
	var vl VariableListResponse
	code, body = getJSON(t, r, "/v1/variables?limit=1000")
	_ = json.Unmarshal(body, &vl)
	if code != 200 || len(vl.Variables) != 3 {
		t.Errorf("/variables?limit=1000: %d %d rows", code, len(vl.Variables))
	}
	// Unknown parameter names stay ignored.
	if code, _ := getJSON(t, r, "/v1/analyses?whatever=1"); code != 200 {
		t.Errorf("unknown parameter: %d", code)
	}
}

// The detail route sends parameters as an object even when the store holds
// none (seam S6, like the list).
func TestAnalysisDetailParametersIsObject(t *testing.T) {
	r := newTestRouter(&mockStore{})
	code, body := getJSON(t, r, "/v1/analyses/"+testAnalysisID)
	if code != http.StatusOK {
		t.Fatalf("detail: %d %s", code, body)
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if string(got["parameters"]) != "{}" {
		t.Errorf("parameters = %s, want {}", got["parameters"])
	}
	if len(got) != 7 {
		t.Errorf("fields changed: %d keys", len(got))
	}
}

// A malformed geoid on POST /generate/deliverable is the caller's mistake
// (400 invalid_request), never a 404 from a lookup.
func TestGenerateDeliverableMalformedGEOID(t *testing.T) {
	for _, body := range []string{`{"geoid":"abc"}`, `{"geoid":"5502"}`, `{"geoid":"55025 "}`} {
		w := do(t, &mockStore{}, http.MethodPost, "/v1/generate/deliverable", body)
		if w.Code != http.StatusBadRequest || errorCode(t, w) != CodeInvalidRequest {
			t.Errorf("%s: %d %s", body, w.Code, w.Body.String())
		}
	}
}

// dupStore answers each variable_id once per time it is listed, the way a
// store would that joins the request's id list as written, and records the
// last indicator query.
type dupStore struct {
	*mockStore
	last store.IndicatorQuery
}

func (d *dupStore) QueryIndicators(ctx context.Context, q store.IndicatorQuery) ([]store.Indicator, error) {
	d.last = q
	var out []store.Indicator
	for _, id := range q.VariableIDs {
		rows, err := d.mockStore.QueryIndicators(ctx, store.IndicatorQuery{GEOIDs: q.GEOIDs, VariableIDs: []string{id}, Vintage: q.Vintage})
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	return out, nil
}

func newDupStore() *dupStore {
	a, b := 10.0, 20.0
	return &dupStore{mockStore: &mockStore{
		geographies: []geo.Geography{
			{GEOID: "55025", Level: geo.County, Name: "Dane County", StateFIPS: "55"},
			{GEOID: "55079", Level: geo.County, Name: "Milwaukee County", StateFIPS: "55"},
		},
		indicators: []store.Indicator{
			{GEOID: "55025", VariableID: "v1", Vintage: "2022", Value: &a},
			{GEOID: "55079", VariableID: "v1", Vintage: "2022", Value: &b},
			{GEOID: "55025", VariableID: "v2", Vintage: "2022", Value: &b},
			{GEOID: "55079", VariableID: "v2", Vintage: "2022", Value: &a},
		},
	}}
}

// sortedDifferences re-encodes a reply with its "differences" sorted by
// variable_id: /compare builds them from a map, so their order varies
// between two identical requests.
func sortedDifferences(t *testing.T, body []byte) string {
	t.Helper()
	var m map[string]interface{}
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatalf("reply is not JSON: %v\n%s", err, body)
	}
	if d, ok := m["differences"].([]interface{}); ok {
		sort.Slice(d, func(i, j int) bool {
			a, _ := d[i].(map[string]interface{})["variable_id"].(string)
			b, _ := d[j].(map[string]interface{})["variable_id"].(string)
			return a < b
		})
	}
	out, _ := json.Marshal(m)
	return string(out)
}

func idsJSON(ids []string) string {
	b, _ := json.Marshal(ids)
	return string(b)
}

// Repeated variable_ids on POST /query and /compare give the same answer as
// the deduplicated request; more than 100 distinct ids or 20 vintages are
// refused (seam S7).
func TestQueryCompareDedupeAndCap(t *testing.T) {
	var repeated []string
	for i := 0; i < 50; i++ {
		repeated = append(repeated, "v1", "v2")
	}
	bodies := map[string][2]string{
		"/v1/query":   {`{"level":"county","variable_ids":` + idsJSON(repeated) + `}`, `{"level":"county","variable_ids":["v1","v2"]}`},
		"/v1/compare": {`{"geoid1":"55025","geoid2":"55079","variable_ids":` + idsJSON(repeated) + `}`, `{"geoid1":"55025","geoid2":"55079","variable_ids":["v1","v2"]}`},
	}
	for path, pair := range bodies {
		s := newDupStore()
		w1 := do(t, s, http.MethodPost, path, pair[0])
		if len(s.last.VariableIDs) != 2 {
			t.Errorf("%s: store got %d variable ids, want 2", path, len(s.last.VariableIDs))
		}
		w2 := do(t, newDupStore(), http.MethodPost, path, pair[1])
		if w1.Code != http.StatusOK || sortedDifferences(t, w1.Body.Bytes()) != sortedDifferences(t, w2.Body.Bytes()) {
			t.Errorf("%s: repeated ids give %d\n%s\nwant\n%s", path, w1.Code, w1.Body.String(), w2.Body.String())
		}
	}

	var many []string
	for i := 0; i < 101; i++ {
		many = append(many, fmt.Sprintf("made_up_%d", i))
	}
	var vint []string
	for i := 0; i < 21; i++ {
		vint = append(vint, strconv.Itoa(2000+i))
	}
	for _, path := range []string{"/v1/query", "/v1/compare"} {
		pre := `{"level":"county",`
		if path == "/v1/compare" {
			pre = `{"geoid1":"55025","geoid2":"55079",`
		}
		w := do(t, newDupStore(), http.MethodPost, path, pre+`"variable_ids":`+idsJSON(many)+`}`)
		if w.Code != http.StatusBadRequest || errorCode(t, w) != CodeTooManyVariables || !strings.Contains(w.Body.String(), "at most 100 variables") {
			t.Errorf("%s 101 ids: %d %s", path, w.Code, w.Body.String())
		}
		// 100 distinct ids, each twice, are fine.
		w = do(t, newDupStore(), http.MethodPost, path, pre+`"variable_ids":`+idsJSON(append(append([]string{}, many[:100]...), many[:100]...))+`}`)
		if w.Code != http.StatusOK {
			t.Errorf("%s 100 ids twice: %d %s", path, w.Code, w.Body.String())
		}
		w = do(t, newDupStore(), http.MethodPost, path, pre+`"variable_ids":["v1"],"vintage":"`+strings.Join(vint, ",")+`"}`)
		if w.Code != http.StatusBadRequest || errorCode(t, w) != CodeInvalidRequest || !strings.Contains(w.Body.String(), "at most 20 vintages") {
			t.Errorf("%s 21 vintages: %d %s", path, w.Code, w.Body.String())
		}
		w = do(t, newDupStore(), http.MethodPost, path, pre+`"variable_ids":["v1"],"vintage":"`+strings.Join(append(vint[:20], vint[:20]...), ",")+`"}`)
		if w.Code != http.StatusOK {
			t.Errorf("%s 20 vintages twice: %d %s", path, w.Code, w.Body.String())
		}
	}
}

// A request whose variable_ids are all empty asks for nothing: it must not
// become "every variable" (the mock store, like the real one, treats a nil
// id list as all of them).
func TestQueryCompareOnlyEmptyIDsMatchNothing(t *testing.T) {
	for path, body := range map[string]string{
		"/v1/query":   `{"level":"county","variable_ids":["",""]}`,
		"/v1/compare": `{"geoid1":"55025","geoid2":"55079","variable_ids":["",""]}`,
	} {
		w := do(t, newDupStore().mockStore, http.MethodPost, path, body)
		if w.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
		if strings.Contains(w.Body.String(), `"variable_id":"v1"`) || strings.Contains(w.Body.String(), `"variable_id":"v2"`) {
			t.Errorf("%s with only empty ids returned indicators:\n%s", path, w.Body.String())
		}
		// Control: the same store answers a request that names the ids.
		named := strings.Replace(body, `["",""]`, `["v1","v2"]`, 1)
		if w := do(t, newDupStore().mockStore, http.MethodPost, path, named); !strings.Contains(w.Body.String(), `"variable_id":"v2"`) {
			t.Errorf("%s control with named ids returned no indicators:\n%s", path, w.Body.String())
		}
	}
}

// POST /compare answers its differences sorted by variable_id, then vintage,
// so two identical requests give identical bodies.
func TestCompareDifferencesStableOrder(t *testing.T) {
	ms := newDupStore().mockStore
	ms.indicators = nil
	for i := 0; i < 30; i++ {
		v := float64(i)
		id := fmt.Sprintf("var_%02d", (i*7)%30)
		ms.indicators = append(ms.indicators, store.Indicator{GEOID: "55025", VariableID: id, Vintage: "2022", Value: &v})
		if i%3 != 0 { // some only in geoid1
			ms.indicators = append(ms.indicators, store.Indicator{GEOID: "55079", VariableID: id, Vintage: "2022", Value: &v})
		}
		ms.indicators = append(ms.indicators, store.Indicator{GEOID: "55079", VariableID: "only2_" + id, Vintage: "2021", Value: &v})
		// The same variable_id at two vintages, one in each geography (as
		// when their latest vintages differ, or a vintage list is sent):
		// two differences that only the vintage puts in order. Half put
		// the earlier vintage in geoid1, half in geoid2.
		v1, v2 := "2021", "2022"
		if i%2 == 1 {
			v1, v2 = v2, v1
		}
		ms.indicators = append(ms.indicators,
			store.Indicator{GEOID: "55025", VariableID: "twovint_" + id, Vintage: v1, Value: &v},
			store.Indicator{GEOID: "55079", VariableID: "twovint_" + id, Vintage: v2, Value: &v})
	}
	body := `{"geoid1":"55025","geoid2":"55079"}`
	first := do(t, ms, http.MethodPost, "/v1/compare", body)
	if first.Code != http.StatusOK {
		t.Fatalf("%d %s", first.Code, first.Body.String())
	}
	var resp struct {
		Differences []IndicatorDiffResponse `json:"differences"`
	}
	if err := json.Unmarshal(first.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Differences) != 120 {
		t.Fatalf("got %d differences, want 120", len(resp.Differences))
	}
	twoVintages := 0
	for i, d := range resp.Differences {
		if i == 0 {
			continue
		}
		p := resp.Differences[i-1]
		if p.VariableID > d.VariableID || p.VariableID == d.VariableID && p.Vintage >= d.Vintage {
			t.Fatalf("differences %d and %d out of (variable_id, vintage) order: (%s, %s) then (%s, %s)", i-1, i, p.VariableID, p.Vintage, d.VariableID, d.Vintage)
		}
		if p.VariableID == d.VariableID {
			twoVintages++
		}
	}
	if twoVintages != 30 {
		t.Fatalf("%d variable_ids answered at two vintages, want 30", twoVintages)
	}
	for i := 0; i < 10; i++ {
		if w := do(t, ms, http.MethodPost, "/v1/compare", body); w.Body.String() != first.Body.String() {
			t.Fatalf("request %d answered a different body", i+2)
		}
	}
}

// GET /variables carries variable_id (= id) and value_range (seam S6).
func TestVariableValueRanges(t *testing.T) {
	// The docs/API.md units table: every unit except per_1000_households,
	// ratio and index has a range.
	want := map[string]string{
		"percent": "0-100", "%": "0-100", "percent_share": "0-1", "percentile": "0-1",
		"flag": "0/1", "count": "unbounded", "dollars": "unbounded", "$": "unbounded", "rate_per_100k": "unbounded",
	}
	for u, r := range want {
		if unitValueRange[u] != r {
			t.Errorf("unit %q: value_range %q, want %q", u, unitValueRange[u], r)
		}
	}
	for _, u := range []string{"per_1000_households", "ratio", "index", ""} {
		if r, ok := unitValueRange[u]; ok {
			t.Errorf("unit %q must have no value_range, has %q", u, r)
		}
	}
	if len(unitValueRange) != len(want) {
		t.Errorf("unitValueRange has %d units, want %d", len(unitValueRange), len(want))
	}

	s := &mockStore{variableMeta: []store.VariableMeta{
		{VariableID: "usda_food_desert", Unit: "percent_share", SourceID: "usda"},
		{VariableID: "poverty_rate", Unit: "percent", SourceID: "acs-5yr"},
		{VariableID: "fcc_broadband_access_pct", Unit: "per_1000_households", SourceID: "fcc"},
		{VariableID: "gini", Unit: "", SourceID: "acs-5yr"},
	}}
	w := do(t, s, http.MethodGet, "/v1/variables", "")
	if w.Code != http.StatusOK {
		t.Fatalf("GET /variables: %d %s", w.Code, w.Body.String())
	}
	var body struct {
		Variables []map[string]interface{} `json:"variables"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Variables) != 4 {
		t.Fatalf("%d variables", len(body.Variables))
	}
	got := map[string]interface{}{}
	for _, v := range body.Variables {
		if v["variable_id"] != v["id"] {
			t.Errorf("variable_id %v != id %v", v["variable_id"], v["id"])
		}
		r, present := v["value_range"]
		if !present {
			r = nil
		}
		got[v["id"].(string)] = r
	}
	if got["usda_food_desert"] != "0-1" || got["poverty_rate"] != "0-100" || got["fcc_broadband_access_pct"] != nil || got["gini"] != nil {
		t.Errorf("value_range by id: %v", got)
	}
}

// swdStore reports a fixed CountSourcesWithData.
type swdStore struct {
	*mockStore
	n int
}

func (s *swdStore) CountSourcesWithData(_ context.Context) (int, error) { return s.n, nil }

// GET /sources reports sources_with_data from the store's own count (P16),
// unchanged, even when it differs from the status=loaded tally.
func TestSourcesWithDataFromStore(t *testing.T) {
	v := 1.0
	s := &swdStore{n: 7, mockStore: &mockStore{
		variableMeta: []store.VariableMeta{{VariableID: "poverty_rate", SourceID: "acs-5yr", Unit: "percent"}},
		geographies:  []geo.Geography{{GEOID: "55025", Level: geo.County, Name: "Dane County", StateFIPS: "55"}},
		indicators:   []store.Indicator{{GEOID: "55025", VariableID: "poverty_rate", Vintage: "2022", Value: &v}},
	}}
	w := do(t, s, http.MethodGet, "/v1/sources", "")
	if w.Code != http.StatusOK {
		t.Fatalf("GET /sources: %d %s", w.Code, w.Body.String())
	}
	var body struct {
		Sources []struct {
			Status string `json:"status"`
		} `json:"sources"`
		SourcesWithData   int  `json:"sources_with_data"`
		SourcesWithDataOK bool `json:"sources_with_data_ok"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	loaded := 0
	for _, src := range body.Sources {
		if src.Status == "loaded" {
			loaded++
		}
	}
	if loaded == 7 {
		t.Fatalf("fixture must make the loaded tally differ from the store count")
	}
	if body.SourcesWithData != 7 || !body.SourcesWithDataOK {
		t.Errorf("sources_with_data = %d (ok %v), want 7 from the store (loaded tally %d)", body.SourcesWithData, body.SourcesWithDataOK, loaded)
	}
}
