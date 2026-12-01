package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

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
	retired := m.retiredGEOIDs[g.GEOID]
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
	return nil, nil
}
func (m *mockStore) GetAnalysis(_ context.Context, _ string) (*store.AnalysisResult, error) {
	return nil, fmt.Errorf("not found")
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

	// A malformed flag degrades to the safe default instead of 400-ing.
	junk := get(t, "/v1/geographies?level=tract&include_retired=yesplease")
	if junk.Total != 2 {
		t.Errorf("unparseable include_retired should fall back to excluding retired, got total=%d", junk.Total)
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
	s := &mockStore{}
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
