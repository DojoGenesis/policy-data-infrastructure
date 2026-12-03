package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/DojoGenesis/policy-data-infrastructure/pkg/geo"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/store"
)

// Tests for the API contract (sections 5 and 9f) and the audit's security
// findings. Each one fails against the code before this change.

func do(t *testing.T, s store.Store, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := newTestRouter(s)
	var req *http.Request
	if body != "" {
		req = httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	} else {
		req = httptest.NewRequest(method, path, nil)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func errorCode(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	var e map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &e); err != nil {
		t.Fatalf("not JSON: %s", w.Body.String())
	}
	if _, ok := e["error"].(string); !ok {
		t.Fatalf("error shape lacks a string error: %s", w.Body.String())
	}
	if _, has := e["detail"]; has {
		t.Fatalf("error shape still carries detail: %s", w.Body.String())
	}
	code, _ := e["code"].(string)
	return code
}

// ── composite bounds (contract 9f) ──────────────────────────────────────────

func compositeStore(nGeo, nVar int) (*mockStore, []string, []string) {
	s := &mockStore{}
	geoids := make([]string, nGeo)
	vars := make([]string, nVar)
	for v := 0; v < nVar; v++ {
		vars[v] = fmt.Sprintf("var_%d", v)
	}
	for g := 0; g < nGeo; g++ {
		geoids[g] = fmt.Sprintf("55%03d", 2*g+1)
		for v := 0; v < nVar; v++ {
			val := float64((g*7+v*13)%50 + 1)
			s.indicators = append(s.indicators, store.Indicator{GEOID: geoids[g], VariableID: vars[v], Vintage: "2024", Value: &val})
		}
	}
	return s, geoids, vars
}

func compositeBody(geoids, vars []string, extra string) string {
	g, _ := json.Marshal(geoids)
	v, _ := json.Marshal(vars)
	return fmt.Sprintf(`{"geoids":%s,"variable_ids":%s%s}`, g, v, extra)
}

func TestComposite_ContractRefusals(t *testing.T) {
	s, geoids, vars := compositeStore(101, 26)
	cases := []struct {
		name, body, code string
	}{
		{"one geography", compositeBody(geoids[:1], vars[:2], ""), CodeTooFewGeographies},
		{"duplicates are dropped before counting", compositeBody([]string{geoids[0], geoids[0], geoids[0]}, vars[:2], ""), CodeTooFewGeographies},
		{"101 geographies", compositeBody(geoids[:101], vars[:2], ""), CodeTooManyGeographies},
		{"one variable", compositeBody(geoids[:3], vars[:1], ""), CodeTooFewVariables},
		{"duplicate variables", compositeBody(geoids[:3], []string{vars[0], vars[0]}, ""), CodeTooFewVariables},
		{"26 variables", compositeBody(geoids[:3], vars[:26], ""), CodeTooManyVariables},
		{"weight for an unrequested variable", compositeBody(geoids[:3], vars[:2], `,"weights":{"var_0":1,"nope":2}`), CodeUnknownWeightVariable},
		{"negative weight", compositeBody(geoids[:3], vars[:2], `,"weights":{"var_0":-1}`), CodeInvalidRequest},
		{"perturbation out of range", compositeBody(geoids[:3], vars[:2], `,"perturbation":1.5`), CodeInvalidRequest},
		{"bad method", compositeBody(geoids[:3], vars[:2], `,"method":"median"`), CodeInvalidRequest},
		{"malformed geoid", compositeBody([]string{"55025", "abc"}, vars[:2], ""), CodeInvalidRequest},
		{"bad JSON", `{"geoids":`, CodeInvalidRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := do(t, s, http.MethodPost, "/v1/composite", tc.body)
			if w.Code != http.StatusBadRequest {
				t.Fatalf("status %d, want 400: %s", w.Code, w.Body.String())
			}
			if got := errorCode(t, w); got != tc.code {
				t.Fatalf("code %q, want %q", got, tc.code)
			}
		})
	}
}

// The county page sends all 72 counties with its chosen variables.
func TestComposite_SeventyTwoCounties(t *testing.T) {
	s, geoids, vars := compositeStore(72, 3)
	// Duplicates in the request are dropped, not counted.
	req := append(append([]string{}, geoids...), geoids[0], geoids[1])
	w := do(t, s, http.MethodPost, "/v1/composite", compositeBody(req, vars, ""))
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	var resp CompositeResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Scores) != 72 {
		t.Fatalf("%d scores, want 72", len(resp.Scores))
	}
	if resp.Sensitivity == nil || len(resp.Sensitivity.Stability) != 72 {
		t.Fatalf("stability must be keyed by each of the 72 geoids: %+v", resp.Sensitivity)
	}
	if _, ok := resp.Sensitivity.Stability["55025"]; !ok {
		t.Fatal("Dane County missing from stability")
	}
}

// Made-up variable_ids are refused before any work. They used to be echoed
// in missing_variables for every geography in every score set: 25 ids of
// 2,000 characters over 100 geographies built a 256 MB reply.
func TestComposite_UnknownVariableIDsRefused(t *testing.T) {
	s, geoids, vars := compositeStore(100, 2)
	for _, v := range vars {
		s.variableMeta = append(s.variableMeta, store.VariableMeta{VariableID: v, Name: v})
	}
	long := make([]string, 25)
	for i := range long {
		long[i] = fmt.Sprintf("%04d", i) + strings.Repeat("x", 1996)
	}
	cases := map[string][]string{
		"25 made-up 2,000-character ids":  long,
		"one unknown short id":            {vars[0], "not_a_variable"},
		"a known id padded past 64 bytes": {vars[0], vars[1] + strings.Repeat("_", 64)},
	}
	for name, ids := range cases {
		t.Run(name, func(t *testing.T) {
			w := do(t, s, http.MethodPost, "/v1/composite", compositeBody(geoids, ids, ""))
			if w.Code != http.StatusBadRequest || errorCode(t, w) != CodeInvalidRequest {
				t.Fatalf("status %d: %.300s", w.Code, w.Body.String())
			}
			if w.Body.Len() > 512 {
				t.Fatalf("refusal is %d bytes; it must be small and must not echo ids", w.Body.Len())
			}
		})
	}
	// Even with no catalogue loaded, an over-long id is refused.
	bare, g2, _ := compositeStore(3, 2)
	if w := do(t, bare, http.MethodPost, "/v1/composite", compositeBody(g2, long[:2], "")); w.Code != http.StatusBadRequest {
		t.Fatalf("over-long ids with no catalogue: %d", w.Code)
	}
	// Known ids still work.
	if w := do(t, s, http.MethodPost, "/v1/composite", compositeBody(geoids, vars, "")); w.Code != http.StatusOK {
		t.Fatalf("known ids: %d %.300s", w.Code, w.Body.String())
	}
}

// missing_variables appears once per geography in the base scores and not
// again in every sensitivity scenario; a geography with no score gets no
// stability entry (a scoreless place keeps its last rank and read as 1).
func TestComposite_ScenarioEntriesAndStability(t *testing.T) {
	s, geoids, vars := compositeStore(3, 2)
	// 55005 lacks var_1; 55999 has no data at all.
	kept := s.indicators[:0]
	for _, ind := range s.indicators {
		if !(ind.GEOID == geoids[2] && ind.VariableID == vars[1]) {
			kept = append(kept, ind)
		}
	}
	s.indicators = kept
	req := append(append([]string{}, geoids...), "55999")
	w := do(t, s, http.MethodPost, "/v1/composite", compositeBody(req, vars, ""))
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	var resp CompositeResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	missingBase := 0
	for _, sc := range resp.Scores {
		missingBase += len(sc.MissingVars)
		if sc.GEOID == "55999" && sc.Score != nil {
			t.Fatalf("55999 has no data but a score")
		}
	}
	if missingBase == 0 {
		t.Fatal("base scores must still carry missing_variables")
	}
	if resp.Sensitivity == nil || len(resp.Sensitivity.Scenarios) == 0 {
		t.Fatal("no sensitivity scenarios")
	}
	for _, sc := range resp.Sensitivity.Scenarios {
		if len(sc.Scores) != len(req) {
			t.Fatalf("scenario has %d scores, want %d", len(sc.Scores), len(req))
		}
		for _, e := range sc.Scores {
			if len(e.MissingVars) != 0 {
				t.Fatalf("scenario %s/%s repeats missing_variables for %s", sc.PerturbedVar, sc.Direction, e.GEOID)
			}
		}
	}
	if _, ok := resp.Sensitivity.Stability["55999"]; ok {
		t.Fatalf("stability reported for a geography with no score: %v", resp.Sensitivity.Stability)
	}
	if _, ok := resp.Sensitivity.Stability[geoids[0]]; !ok {
		t.Fatalf("stability missing for a scored geography: %v", resp.Sensitivity.Stability)
	}
}

// Every JSON POST has the frozen 262,144-byte cap (contract 9f).
func TestJSONPostBodyCap(t *testing.T) {
	big := `{"name_search":"` + strings.Repeat("a", MaxJSONBodyBytes) + `"}`
	for _, path := range []string{"/v1/query", "/v1/composite", "/v1/compare", "/v1/aggregate", "/v1/generate/narrative"} {
		w := do(t, &mockStore{}, http.MethodPost, path, big)
		if w.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("%s: status %d, want 413", path, w.Code)
			continue
		}
		if code := errorCode(t, w); code != CodeRequestTooLarge {
			t.Errorf("%s: code %q", path, code)
		}
	}
	// A body under the cap is read normally.
	if w := do(t, &mockStore{}, http.MethodPost, "/v1/query", `{"level":"county"}`); w.Code != http.StatusOK {
		t.Fatalf("a small body was refused: %d", w.Code)
	}
}

// POST /query validates paging like the GET lists; a negative offset used to
// reach Postgres and come back as a 500 with its error text.
func TestQuery_PagingValidated(t *testing.T) {
	for _, body := range []string{`{"offset":-1}`, `{"limit":-5}`, `{"limit":10001}`} {
		w := do(t, &mockStore{}, http.MethodPost, "/v1/query", body)
		if w.Code != http.StatusBadRequest || errorCode(t, w) != CodeInvalidPaging {
			t.Errorf("%s: %d %s", body, w.Code, w.Body.String())
		}
	}
}

func TestChildren_PagingValidated(t *testing.T) {
	s := &mockStore{geographies: []geo.Geography{{GEOID: "55025", Level: geo.County}}}
	w := do(t, s, http.MethodGet, "/v1/geographies/55025/children?limit=-1", "")
	if w.Code != http.StatusBadRequest || errorCode(t, w) != CodeInvalidPaging {
		t.Fatalf("children accepted a bad limit: %d %s", w.Code, w.Body.String())
	}
}

// ── no internal error text in public responses (finding pdi-backend#11) ─────

const leakText = `ERROR: invalid input syntax for type uuid: "abc" (SQLSTATE 22P02) at /srv/pdi/pkg/store/postgres.go:812`

// leakStore fails every read with database-style text.
type leakStore struct{ *mockStore }

func leak() error { return errors.New(leakText) }

func (leakStore) GetGeography(context.Context, string) (*geo.Geography, error) { return nil, leak() }
func (leakStore) QueryGeographies(context.Context, store.GeoQuery) ([]geo.Geography, error) {
	return nil, leak()
}
func (leakStore) CountGeographies(context.Context, store.GeoQuery) (int, error) { return 0, leak() }
func (leakStore) QueryIndicators(context.Context, store.IndicatorQuery) ([]store.Indicator, error) {
	return nil, leak()
}
func (leakStore) QueryVariables(context.Context) ([]store.VariableMeta, error) { return nil, leak() }
func (leakStore) ListAnalyses(context.Context) ([]store.AnalysisSummary, error) {
	return nil, leak()
}
func (leakStore) GetAnalysis(context.Context, string) (*store.AnalysisResult, error) {
	return nil, leak()
}
func (leakStore) QueryAnalysisScores(context.Context, string, string) ([]store.AnalysisScore, error) {
	return nil, leak()
}
func (leakStore) QueryPolicies(context.Context, store.PolicyQuery) ([]store.PolicyRecord, error) {
	return nil, leak()
}
func (leakStore) GetPolicy(context.Context, string) (*store.PolicyRecord, error) { return nil, leak() }
func (leakStore) QueryEvidenceCards(context.Context, store.EvidenceCardFilter) ([]store.EvidenceCard, error) {
	return nil, leak()
}
func (leakStore) QueryFactorScores(context.Context, string) ([]store.FactorScore, error) {
	return nil, leak()
}
func (leakStore) QueryStateRanks(context.Context, string) (map[string]float64, error) {
	return nil, leak()
}
func (leakStore) QueryLISACountyProfile(context.Context, string) (*store.LISACountyProfile, error) {
	return nil, leak()
}
func (leakStore) Aggregate(context.Context, store.AggregateQuery) (*store.AggregateResult, error) {
	return nil, leak()
}
func (leakStore) CountSourcesWithData(context.Context) (int, error) { return 0, leak() }
func (leakStore) GetAnalysisRun(context.Context, string) (*store.AnalysisRun, error) {
	return nil, leak()
}
func (leakStore) LatestVintageForVariable(context.Context, string) (string, error) {
	return "", leak()
}

func TestNoInternalErrorTextInResponses(t *testing.T) {
	s := leakStore{&mockStore{}}
	const id = "11111111-2222-4333-8444-555555555555"
	reqs := []struct{ method, path, body string }{
		{"GET", "/v1/geographies", ""},
		{"GET", "/v1/geographies/55025", ""},
		{"GET", "/v1/geographies/55025/children", ""},
		{"GET", "/v1/geographies/55025/indicators", ""},
		{"GET", "/v1/geographies/55025/ranks", ""},
		{"GET", "/v1/geographies/55025/factors", ""},
		{"GET", "/v1/geographies/55025/lisa-profile", ""},
		{"GET", "/v1/variables", ""},
		{"GET", "/v1/sources", ""},
		{"GET", "/v1/analyses", ""},
		{"GET", "/v1/analyses/" + id, ""},
		{"GET", "/v1/analyses/" + id + "/scores", ""},
		{"GET", "/v1/analyses/runs/" + id, ""},
		{"GET", "/v1/policies", ""},
		{"GET", "/v1/policies/FH-AG-001", ""},
		{"GET", "/v1/evidence-cards", ""},
		{"GET", "/v1/videos/zscore?geoid=55025", ""},
		{"GET", "/v1/generate/narrative/" + id, ""},
		{"POST", "/v1/query", `{"level":"county"}`},
		{"POST", "/v1/compare", `{"geoid1":"55025","geoid2":"55001"}`},
		{"POST", "/v1/aggregate", `{"variable_id":"x","level":"county","function":"avg"}`},
		{"POST", "/v1/composite", `{"geoids":["55025","55001"],"variable_ids":["a","b"]}`},
		{"POST", "/v1/generate/narrative", `{"geoid":"55025","analysis_id":"` + id + `"}`},
		{"POST", "/v1/generate/deliverable", `{"geoid":"55025"}`},
		{"POST", "/v1/analyses", `{"type":"spearman","scope_level":"county","scope_geoid":"55025","parameters":{"x_variable":"a","y_variable":"b"}}`},
	}
	for _, rq := range reqs {
		w := do(t, s, rq.method, rq.path, rq.body)
		b := w.Body.String()
		for _, frag := range []string{"SQLSTATE", "invalid input syntax", "postgres.go", "/srv/"} {
			if strings.Contains(b, frag) {
				t.Errorf("%s %s leaked %q: %s", rq.method, rq.path, frag, b)
			}
		}
		if w.Code >= 500 && !strings.Contains(b, `"code":"internal_error"`) {
			t.Errorf("%s %s: a 500 must be the plain internal_error shape: %s", rq.method, rq.path, b)
		}
	}
}

// Malformed ids are 400 before any query; a missing row is 404.
func TestMalformedIDsAre400(t *testing.T) {
	for _, path := range []string{
		"/v1/analyses/abc", "/v1/analyses/abc/scores", "/v1/analyses/runs/abc",
		"/v1/generate/narrative/abc", "/v1/geographies/55025/lisa-profile?analysis_id=abc",
		"/v1/geographies/55025?analysis_id=abc",
	} {
		w := do(t, leakStore{&mockStore{}}, http.MethodGet, path, "")
		if w.Code != http.StatusBadRequest || errorCode(t, w) != CodeInvalidID {
			t.Errorf("%s: %d %s", path, w.Code, w.Body.String())
		}
	}
	w := do(t, &mockStore{}, http.MethodGet, "/v1/analyses/00000000-0000-4000-8000-000000000000", "")
	if w.Code != http.StatusNotFound || errorCode(t, w) != CodeNotFound {
		t.Errorf("unknown analysis: %d %s", w.Code, w.Body.String())
	}
	if w := do(t, &mockStore{}, http.MethodGet, "/v1/policies/NOPE", ""); w.Code != http.StatusNotFound {
		t.Errorf("unknown policy: %d %s", w.Code, w.Body.String())
	}
}

// ── HEAD wherever GET works ─────────────────────────────────────────────────

func TestHEADOnAPIRoutes(t *testing.T) {
	s := &mockStore{geographies: []geo.Geography{{GEOID: "55025", Level: geo.County, Name: "Dane"}}}
	for _, path := range []string{"/v1/geographies", "/v1/geographies/55025", "/v1/variables", "/v1/sources", "/v1/policies", "/v1/evidence-cards", "/v1/analyses", "/v1/videos/zscore"} {
		if w := do(t, s, http.MethodHead, path, ""); w.Code != http.StatusOK {
			t.Errorf("HEAD %s = %d", path, w.Code)
		}
	}
	// Every other GET route answers HEAD with the same status as GET.
	for _, path := range []string{
		"/v1/pipeline/events", "/v1/geographies/55025/children", "/v1/geographies/55025/indicators",
		"/v1/geographies/55025/ranks", "/v1/geographies/55025/factors", "/v1/geographies/55025/lisa-profile",
		"/v1/policies/NOPE", "/v1/analyses/abc", "/v1/analyses/abc/scores", "/v1/analyses/runs/abc",
		"/v1/generate/narrative/abc",
	} {
		g, h := do(t, s, http.MethodGet, path, ""), do(t, s, http.MethodHead, path, "")
		if g.Code != h.Code {
			t.Errorf("%s: GET %d, HEAD %d", path, g.Code, h.Code)
		}
	}
}

// ── real list totals (contract 5) ───────────────────────────────────────────

type countingStore struct {
	*mockStore
	policies []store.PolicyRecord
	cards    []store.EvidenceCard
}

// The list methods filter by category first, then page; the Count methods
// return the filtered length, as the database does. A handler that counted
// without the filter would report the unfiltered total.
func (c countingStore) filteredPolicies(q store.PolicyQuery) []store.PolicyRecord {
	var out []store.PolicyRecord
	for _, p := range c.policies {
		if q.Category == "" || p.Category == q.Category {
			out = append(out, p)
		}
	}
	return out
}
func (c countingStore) filteredCards(f store.EvidenceCardFilter) []store.EvidenceCard {
	var out []store.EvidenceCard
	for _, e := range c.cards {
		if f.Category == "" || e.Category == f.Category {
			out = append(out, e)
		}
	}
	return out
}
func page[T any](rows []T, offset, limit int) []T {
	if offset > len(rows) {
		offset = len(rows)
	}
	end := offset + limit
	if end > len(rows) {
		end = len(rows)
	}
	return rows[offset:end]
}
func (c countingStore) QueryPolicies(_ context.Context, q store.PolicyQuery) ([]store.PolicyRecord, error) {
	return page(c.filteredPolicies(q), q.Offset, q.Limit), nil
}
func (c countingStore) CountPolicies(_ context.Context, q store.PolicyQuery) (int, error) {
	return len(c.filteredPolicies(q)), nil
}
func (c countingStore) QueryEvidenceCards(_ context.Context, f store.EvidenceCardFilter) ([]store.EvidenceCard, error) {
	return page(c.filteredCards(f), f.Offset, f.Limit), nil
}
func (c countingStore) CountEvidenceCards(_ context.Context, f store.EvidenceCardFilter) (int, error) {
	return len(c.filteredCards(f)), nil
}

func TestListTotalsAreRealCounts(t *testing.T) {
	cs := countingStore{mockStore: &mockStore{}}
	// Every third row is Housing: 29 of 85 policies, 24 of 70 cards.
	cat := func(i int) string {
		if i%3 == 0 {
			return "Housing"
		}
		return "Health"
	}
	for i := 0; i < 85; i++ {
		cs.policies = append(cs.policies, store.PolicyRecord{ID: fmt.Sprintf("P%d", i), Category: cat(i)})
	}
	for i := 0; i < 70; i++ {
		cs.cards = append(cs.cards, store.EvidenceCard{PolicyID: fmt.Sprintf("P%d", i), Category: cat(i)})
	}

	var pol PolicyListResponse
	w := do(t, cs, http.MethodGet, "/v1/policies?limit=2", "")
	_ = json.Unmarshal(w.Body.Bytes(), &pol)
	if pol.Total != 85 || pol.Count != 2 || len(pol.Policies) != 2 {
		t.Errorf("/policies?limit=2: total=%d count=%d", pol.Total, pol.Count)
	}

	var ev EvidenceCardListResponse
	w = do(t, cs, http.MethodGet, "/v1/evidence-cards", "")
	_ = json.Unmarshal(w.Body.Bytes(), &ev)
	if ev.Total != 70 || ev.Count != 50 {
		t.Errorf("/evidence-cards: total=%d count=%d (want 70 and the default page of 50)", ev.Total, ev.Count)
	}

	// With a filter the total is the filtered count, not 85 or 70.
	pol = PolicyListResponse{}
	w = do(t, cs, http.MethodGet, "/v1/policies?category=Housing&limit=2", "")
	_ = json.Unmarshal(w.Body.Bytes(), &pol)
	if pol.Total != 29 || pol.Count != 2 || len(pol.Policies) != 2 {
		t.Errorf("/policies?category=Housing&limit=2: total=%d count=%d (want 29 and 2)", pol.Total, pol.Count)
	}
	ev = EvidenceCardListResponse{}
	w = do(t, cs, http.MethodGet, "/v1/evidence-cards?category=Housing", "")
	_ = json.Unmarshal(w.Body.Bytes(), &ev)
	if ev.Total != 24 || ev.Count != 24 {
		t.Errorf("/evidence-cards?category=Housing: total=%d count=%d (want 24 and 24)", ev.Total, ev.Count)
	}
}

// ── unknown population and coordinates are omitted (contract 5) ─────────────

func TestGeographyOmitsUnknownPopulationAndCoordinates(t *testing.T) {
	s := &mockStore{geographies: []geo.Geography{{GEOID: "55025000100", Level: geo.Tract, Name: "Tract 1"}}}
	w := do(t, s, http.MethodGet, "/v1/geographies/55025000100", "")
	var m map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &m); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"population", "lat", "lon"} {
		if _, has := m[k]; has {
			t.Errorf("%s is present for an unknown value: %s", k, w.Body.String())
		}
	}
}

// ── one-analysis LISA profile (contract 5) ──────────────────────────────────

type lisaStore struct{ *mockStore }

func (lisaStore) QueryLISACountyProfileForAnalysis(_ context.Context, geoid, id string) (*store.LISACountyProfile, error) {
	const a1 = "aaaaaaaa-0000-4000-8000-000000000001"
	if id != "" && id != a1 {
		return nil, fmt.Errorf("analysis %s for county %s: %w", id, geoid, store.ErrNotFound)
	}
	return &store.LISACountyProfile{
		GEOID: geoid, TotalTracts: 125,
		Clusters:   []store.LISAClusterEntry{{Cluster: "HH", Count: 20}, {Cluster: "NS", Count: 105}},
		AnalysisID: a1, AnalysisName: "LISA poverty", VariableID: "poverty_rate", VariableName: "Poverty rate",
		AnalysesAvailable: []store.LISAAnalysisRef{{ID: a1, Name: "LISA poverty", VariableID: "poverty_rate"}},
	}, nil
}

func TestLISAProfileDescribesOneAnalysis(t *testing.T) {
	w := do(t, lisaStore{&mockStore{}}, http.MethodGet, "/v1/geographies/55025/lisa-profile", "")
	var resp LISACountyProfileResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.AnalysisID == "" || resp.VariableID != "poverty_rate" || resp.TotalTracts != 125 || len(resp.AnalysesAvailable) != 1 {
		t.Fatalf("profile fields missing: %s", w.Body.String())
	}
	w = do(t, lisaStore{&mockStore{}}, http.MethodGet, "/v1/geographies/55025/lisa-profile?analysis_id=bbbbbbbb-0000-4000-8000-000000000002", "")
	if w.Code != http.StatusNotFound || errorCode(t, w) != CodeNotFound {
		t.Fatalf("unknown analysis_id: %d %s", w.Code, w.Body.String())
	}
	// A known county with no LISA data still returns an array, never null.
	w = do(t, &mockStore{geographies: []geo.Geography{{GEOID: "55025", Level: geo.County}}}, http.MethodGet, "/v1/geographies/55025/lisa-profile", "")
	if !strings.Contains(w.Body.String(), `"analyses_available":[]`) || !strings.Contains(w.Body.String(), `"clusters":[]`) {
		t.Fatalf("empty profile must carry arrays: %s", w.Body.String())
	}
}

// lisaRecordingStore records the analysis_id the handler passes on.
type lisaRecordingStore struct {
	*mockStore
	got *string
}

func (r lisaRecordingStore) QueryLISACountyProfileForAnalysis(_ context.Context, geoid, id string) (*store.LISACountyProfile, error) {
	*r.got = id
	return &store.LISACountyProfile{GEOID: geoid, AnalysisID: id, VariableID: "poverty_rate"}, nil
}

// An upper-case UUID passes validation and reaches the store unchanged;
// resolving it case-insensitively is the store's job (postgres.go).
func TestLISAProfileUpperCaseAnalysisIDPassesValidation(t *testing.T) {
	const upper = "AAAAAAAA-0000-4000-8000-0000000000AB"
	var got string
	w := do(t, lisaRecordingStore{&mockStore{}, &got}, http.MethodGet, "/v1/geographies/55025/lisa-profile?analysis_id="+upper, "")
	if w.Code == http.StatusBadRequest {
		t.Fatalf("upper-case analysis_id refused: %d %s", w.Code, w.Body.String())
	}
	if got != upper {
		t.Errorf("store received analysis_id %q, want %q unchanged", got, upper)
	}
}

// lisaNoVarStore's newest analysis was stored without a variable, as one
// production analysis is ("unknown variable").
type lisaNoVarStore struct{ *mockStore }

func (lisaNoVarStore) QueryLISACountyProfileForAnalysis(_ context.Context, geoid, id string) (*store.LISACountyProfile, error) {
	const blank, pov = "cccccccc-0000-4000-8000-000000000001", "cccccccc-0000-4000-8000-000000000002"
	avail := []store.LISAAnalysisRef{
		{ID: blank, Name: "Spatial clusters: unknown variable", VariableID: ""},
		{ID: pov, Name: "Spatial clusters: Poverty Rate", VariableID: "poverty_rate"},
	}
	switch id {
	case "", blank:
		return &store.LISACountyProfile{GEOID: geoid, TotalTracts: 9,
			Clusters:   []store.LISAClusterEntry{{Cluster: "NS", Count: 9}},
			AnalysisID: blank, AnalysisName: avail[0].Name, AnalysesAvailable: avail}, nil
	case pov:
		return &store.LISACountyProfile{GEOID: geoid, TotalTracts: 125,
			Clusters:   []store.LISAClusterEntry{{Cluster: "HH", Count: 3}, {Cluster: "NS", Count: 122}},
			AnalysisID: pov, AnalysisName: avail[1].Name, VariableID: "poverty_rate", VariableName: "Poverty Rate",
			AnalysesAvailable: avail}, nil
	}
	return nil, fmt.Errorf("analysis %s: %w", id, store.ErrNotFound)
}

// An analysis with no variable is never the default and is not offered.
func TestLISAProfileSkipsAnalysesWithoutVariable(t *testing.T) {
	w := do(t, lisaNoVarStore{&mockStore{}}, http.MethodGet, "/v1/geographies/55025/lisa-profile", "")
	var resp LISACountyProfileResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.VariableID != "poverty_rate" || resp.TotalTracts != 125 {
		t.Fatalf("default must be the newest analysis with a variable: %s", w.Body.String())
	}
	for _, a := range resp.AnalysesAvailable {
		if a.VariableID == "" {
			t.Fatalf("analyses_available offers an analysis with no variable: %s", w.Body.String())
		}
	}
	if len(resp.AnalysesAvailable) != 1 {
		t.Fatalf("want 1 analysis available, got %d", len(resp.AnalysesAvailable))
	}
}

// ── variables: levels_with_data from the database (contract 5) ──────────────

func TestVariablesLevelsWithData(t *testing.T) {
	v := 1.0
	s := &mockStore{
		variableMeta: []store.VariableMeta{
			{VariableID: "poverty_rate", SourceID: "acs-5yr"},
			{VariableID: "crime_rate", SourceID: "fbi-nibrs"},
			{VariableID: "food_desert", SourceID: "usda-food"},
		},
		indicators: []store.Indicator{
			{GEOID: "55025", VariableID: "poverty_rate", Value: &v},
			{GEOID: "55025000100", VariableID: "poverty_rate", Value: &v},
			{GEOID: "55025000100", VariableID: "food_desert", Value: &v},
			{GEOID: "55025", VariableID: "crime_rate", Value: nil},
			{GEOID: "55", VariableID: "crime_rate", Value: &v}, // state rows are not a reported level
		},
	}
	w := do(t, s, http.MethodGet, "/v1/variables", "")
	var resp struct {
		Variables []struct {
			ID     string   `json:"id"`
			Levels []string `json:"levels_with_data"`
		} `json:"variables"`
		Count int `json:"count"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, x := range resp.Variables {
		if x.Levels == nil {
			t.Fatalf("%s: levels_with_data must be an array: %s", x.ID, w.Body.String())
		}
		got[x.ID] = strings.Join(x.Levels, ",")
	}
	want := map[string]string{"poverty_rate": "county,tract", "food_desert": "tract", "crime_rate": ""}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s levels = %q, want %q", k, got[k], v)
		}
	}
	if resp.Count != 3 {
		t.Errorf("count = %d", resp.Count)
	}
}

// ── video captions (contract 8, finding pdi-interactions#25) ────────────────

func TestVideoCaptionsWording(t *testing.T) {
	inc, pov, pop, white := 89975.0, 10.2, 561504.0, 430000.0
	stInc, stPov, stPop, stWhite := 74631.0, 10.8, 5892000.0, 4600000.0
	s := &mockStore{
		geographies: []geo.Geography{{GEOID: "55025", Level: geo.County, Name: "Dane County", StateFIPS: "55"}},
		indicators: []store.Indicator{
			{GEOID: "55025", VariableID: "median_household_income", Value: &inc},
			{GEOID: "55025", VariableID: "poverty_rate", Value: &pov},
			{GEOID: "55025", VariableID: "total_population", Value: &pop},
			{GEOID: "55025", VariableID: "pop_white_non_hispanic", Value: &white},
			{GEOID: "55", VariableID: "median_household_income", Value: &stInc},
			{GEOID: "55", VariableID: "poverty_rate", Value: &stPov},
			{GEOID: "55", VariableID: "total_population", Value: &stPop},
			{GEOID: "55", VariableID: "pop_white_non_hispanic", Value: &stWhite},
		},
	}
	var all strings.Builder
	for _, name := range []string{"zscore", "ice", "lisa_cluster_map"} {
		for _, q := range []string{"", "?geoid=55025"} {
			w := do(t, s, http.MethodGet, "/v1/videos/"+name+q, "")
			if w.Code != http.StatusOK {
				t.Fatalf("%s%s: %d", name, q, w.Code)
			}
			all.WriteString(w.Body.String())
		}
	}
	text := all.String()
	if !strings.Contains(text, "$89,975") {
		t.Errorf("income lacks thousands separators: %s", text)
	}
	if strings.Contains(text, "$89975") {
		t.Errorf("an unseparated dollar value remains")
	}
	if !strings.Contains(text, "Wisconsin: $74,631") {
		t.Errorf("the comparison must be the state's own value: %s", text)
	}
	for _, banned := range []string{"privilege", "depriv", "advantage", "72,458", "11.2%", "18.8%", "5.7%"} {
		if strings.Contains(strings.ToLower(text), strings.ToLower(banned)) {
			t.Errorf("captions still contain %q", banned)
		}
	}
	if !strings.Contains(text, "-1 to +1") {
		t.Errorf("the ICE caption must state its range")
	}
}

// ── percentile writer helper ────────────────────────────────────────────────

func TestPercentiles100AreRanksNotScores(t *testing.T) {
	a, b, c := 7.5, -3.0, 42.0
	got := Percentiles100([]*float64{&a, nil, &b, &c})
	if got[1] != nil {
		t.Fatal("a nil score must have a nil rank")
	}
	want := []float64{50, 0, 100}
	for i, idx := range []int{0, 2, 3} {
		if got[idx] == nil || *got[idx] != want[i] {
			t.Errorf("rank[%d] = %v, want %v", idx, got[idx], want[i])
		}
	}
}

// The queued composite run writes a real 0-100 rank into the percentile
// column (it used to write the raw score).
func TestCompositeRunWritesRealPercentiles(t *testing.T) {
	s := &mockStore{latestVintages: map[string]string{"a": "2024", "b": "2024"}}
	for i := 1; i <= 5; i++ {
		g := fmt.Sprintf("550250%05d", i*100)
		s.geographies = append(s.geographies, geo.Geography{GEOID: g, Level: geo.Tract, StateFIPS: "55", CountyFIPS: "025"})
		a, b := float64(i), float64(i*10)
		s.indicators = append(s.indicators,
			store.Indicator{GEOID: g, VariableID: "a", Vintage: "2024", Value: &a},
			store.Indicator{GEOID: g, VariableID: "b", Vintage: "2024", Value: &b})
	}
	run := &store.AnalysisRun{
		RunType: "composite_index", ScopeLevel: "county", ScopeGEOID: "55025", Vintage: "2024",
		Parameters: map[string]interface{}{"variables": []interface{}{"a", "b"}, "method": "equal_percentile"},
	}
	_, scores, err := executeCompositeIndex(context.Background(), s, run)
	if err != nil {
		t.Fatal(err)
	}
	if len(scores) != 5 {
		t.Fatalf("%d scores", len(scores))
	}
	for _, sc := range scores {
		if sc.Percentile < 0 || sc.Percentile > 100 {
			t.Fatalf("percentile %v is not a 0-100 rank", sc.Percentile)
		}
		if *sc.Rank == 1 && sc.Percentile != 100 {
			t.Errorf("rank 1 has percentile %v, want 100", sc.Percentile)
		}
		if *sc.Rank == 5 && sc.Percentile != 0 {
			t.Errorf("rank 5 has percentile %v, want 0", sc.Percentile)
		}
	}
}

// narrativeTemplates must name exactly the embedded brief templates.
func TestNarrativeTemplatesMatchEmbedded(t *testing.T) {
	entries, err := os.ReadDir("../narrative/templates")
	if err != nil {
		t.Fatal(err)
	}
	onDisk := map[string]bool{}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmpl") {
			onDisk[strings.TrimSuffix(e.Name(), ".tmpl")] = true
		}
	}
	for name := range onDisk {
		if !narrativeTemplates[name] {
			t.Errorf("template %s.tmpl is embedded but not in narrativeTemplates", name)
		}
	}
	for name := range narrativeTemplates {
		if !onDisk[name] {
			t.Errorf("narrativeTemplates names %s, which has no .tmpl file", name)
		}
	}
}

// Caller mistakes are 400 or 404, never a 500 from the database.
func TestBadTextAndUnknownTemplateAreNot500(t *testing.T) {
	for _, tc := range []struct{ method, path, body string }{
		{"GET", "/v1/geographies?state_fips=%00%ff", ""},
		{"GET", "/v1/geographies/55025/indicators?vintage=%00", ""},
		{"GET", "/v1/policies/%00", ""},
		{"POST", "/v1/query", `{"level":"tract","state_fips":"\u0000"}`},
		{"POST", "/v1/aggregate", `{"variable_id":"\u0000","level":"county","function":"avg"}`},
		{"POST", "/v1/generate/deliverable", `{"geoid":"\u0000"}`},
	} {
		w := do(t, leakStore{&mockStore{}}, tc.method, tc.path, tc.body)
		if w.Code != http.StatusBadRequest || errorCode(t, w) != CodeInvalidRequest {
			t.Errorf("%s %s: %d %s", tc.method, tc.path, w.Code, w.Body.String())
		}
	}
	w := do(t, leakStore{&mockStore{}}, "GET", "/v1/generate/narrative/11111111-2222-4333-8444-555555555555?template=../../etc/passwd", "")
	if w.Code != http.StatusNotFound || errorCode(t, w) != CodeNotFound {
		t.Errorf("unknown template: %d %s", w.Code, w.Body.String())
	}
}

// An aggregate over no rows has no value (null, not 0); an unknown
// variable_id is a 404.
func TestAggregateNoRowsAndUnknownVariable(t *testing.T) {
	s := &mockStore{variableMeta: []store.VariableMeta{{VariableID: "poverty_rate"}}}
	w := do(t, s, http.MethodPost, "/v1/aggregate", `{"variable_id":"poverty_rate","level":"county","function":"avg"}`)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"value":null`) || !strings.Contains(w.Body.String(), `"count":0`) {
		t.Fatalf("avg of no rows: %d %s", w.Code, w.Body.String())
	}
	w = do(t, s, http.MethodPost, "/v1/aggregate", `{"variable_id":"poverty_rate","level":"county","function":"count"}`)
	if !strings.Contains(w.Body.String(), `"value":0`) {
		t.Fatalf("count of no rows is a real 0: %s", w.Body.String())
	}
	w = do(t, s, http.MethodPost, "/v1/aggregate", `{"variable_id":"nope","level":"county","function":"avg"}`)
	if w.Code != http.StatusNotFound || errorCode(t, w) != CodeNotFound {
		t.Fatalf("unknown variable: %d %s", w.Code, w.Body.String())
	}
}

// videoNames must name exactly the pre-rendered videos the site ships.
func TestVideoNamesMatchFiles(t *testing.T) {
	entries, err := os.ReadDir("../../cmd/pdi/frontend/videos")
	if err != nil {
		t.Skipf("frontend videos not readable: %v", err)
	}
	onDisk := map[string]bool{}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".mp4") {
			onDisk[strings.TrimSuffix(e.Name(), ".mp4")] = true
		}
	}
	for n := range onDisk {
		if !videoNames[n] {
			t.Errorf("%s.mp4 ships but is not in videoNames", n)
		}
	}
	for n := range videoNames {
		if !onDisk[n] {
			t.Errorf("videoNames has %s, which has no .mp4", n)
		}
	}
}

// An unknown video is a 404; a video with no caption builder gets no
// captions, not a "Select a county" line while a county is selected.
func TestVideoCaptionsUnknownAndUncaptioned(t *testing.T) {
	s := &mockStore{geographies: []geo.Geography{{GEOID: "55025", Level: geo.County, Name: "Dane"}}}
	if w := do(t, s, http.MethodGet, "/v1/videos/nope?geoid=55025", ""); w.Code != http.StatusNotFound || errorCode(t, w) != CodeNotFound {
		t.Fatalf("unknown video: %d %s", w.Code, w.Body.String())
	}
	for _, path := range []string{"/v1/videos/bootstrap_ci?geoid=55025", "/v1/videos/bootstrap_ci"} {
		w := do(t, s, http.MethodGet, path, "")
		if w.Code != http.StatusOK || strings.Contains(w.Body.String(), "Select a county") || !strings.Contains(w.Body.String(), `"captions":[]`) {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
	}
}

// A request with CF-Connecting-IP whose hop is loopback (the proxy sent no
// X-Forwarded-For) is keyed by the hop and says so in the log, once.
func TestClientKeySharedBucketWarns(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	if err := ConfigureClientIP(r, []string{"127.0.0.1/32"}); err != nil {
		t.Fatal(err)
	}
	var key, src string
	r.GET("/k", func(c *gin.Context) { key, src = ClientKey(c) })
	var buf strings.Builder
	log.SetOutput(&buf)
	defer log.SetOutput(os.Stderr)
	lastSharedBucketWarn.Store(0)
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest("GET", "/k", nil)
		req.RemoteAddr = "127.0.0.1:5555"
		req.Header.Set("CF-Connecting-IP", "203.0.113.9")
		r.ServeHTTP(httptest.NewRecorder(), req)
	}
	if key != "127.0.0.1" || src != "peer" {
		t.Fatalf("key %q from %q", key, src)
	}
	if n := strings.Count(buf.String(), "CF-Connecting-IP but its hop"); n != 1 {
		t.Fatalf("want one warning, got %d: %s", n, buf.String())
	}
	if strings.Contains(buf.String(), "203.0.113.9") {
		t.Fatal("the visitor's address must not be logged")
	}
}
