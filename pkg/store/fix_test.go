package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/DojoGenesis/policy-data-infrastructure/pkg/geo"
	"github.com/jackc/pgx/v5"
)

// ── Unit tests (no database; run under -short) ──────────────────────────────

func TestValidatePaging(t *testing.T) {
	ok := [][2]int{{0, 0}, {1, 0}, {MaxStoreLimit, 0}, {50, 1_000_000}}
	for _, c := range ok {
		if err := validatePaging(c[0], c[1]); err != nil {
			t.Errorf("validatePaging(%d,%d) = %v, want nil", c[0], c[1], err)
		}
	}
	bad := [][2]int{{-1, 0}, {MaxStoreLimit + 1, 0}, {10, -1}}
	for _, c := range bad {
		err := validatePaging(c[0], c[1])
		if !errors.Is(err, ErrInvalidPaging) {
			t.Errorf("validatePaging(%d,%d) = %v, want ErrInvalidPaging", c[0], c[1], err)
		}
		var pe *PagingError
		if !errors.As(err, &pe) {
			t.Errorf("validatePaging(%d,%d): want *PagingError, got %T", c[0], c[1], err)
		}
		if strings.Contains(strings.ToLower(err.Error()), "sql") {
			t.Errorf("paging error leaks internals: %q", err)
		}
	}
}

func TestEscapeLike(t *testing.T) {
	cases := map[string]string{
		"Dane":    "Dane",
		"100%":    `100\%`,
		"a_b":     `a\_b`,
		`back\sl`: `back\\sl`,
	}
	for in, want := range cases {
		if got := escapeLike(in); got != want {
			t.Errorf("escapeLike(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestGeoWhereClause_ParentDerivesFromPrefix(t *testing.T) {
	clause, args := geoWhereClause(GeoQuery{ParentGEOID: "55025"})
	for _, frag := range []string{"parent_geoid = $1", "left(geoid, length($1)) = $1", "COALESCE(parent_geoid, '') = ''"} {
		if !strings.Contains(clause, frag) {
			t.Errorf("parent clause missing %q: %s", frag, clause)
		}
	}
	if strings.Contains(clause, "LIKE") {
		t.Errorf("parent clause must not use LIKE (wildcards): %s", clause)
	}
	if len(args) != 1 || args[0] != "55025" {
		t.Errorf("args = %v, want [55025]", args)
	}
}

func TestLoadMigrationFiles_TracksOnlyUpFiles(t *testing.T) {
	files, err := loadMigrationFiles()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, f := range files {
		if !strings.HasSuffix(f.Name, ".up.sql") {
			t.Errorf("non-up file tracked: %s", f.Name)
		}
		seen[f.Version] = true
	}
	for _, v := range []string{"001", "020", "021", "022"} {
		if !seen[v] {
			t.Errorf("version %s missing from embedded migrations", v)
		}
	}
	// Every legacy file needs an adoption check, or first adoption on
	// production would re-run it.
	for _, f := range files {
		if f.Version <= legacyMaxVersion {
			if _, ok := adoptionChecks[f.Version]; !ok {
				t.Errorf("legacy migration %s has no adoption check", f.Name)
			}
		}
	}
}

func TestMigrationChecksum_IgnoresLineEndings(t *testing.T) {
	a := migrationChecksum([]byte("SELECT 1;\nSELECT 2;\n"))
	b := migrationChecksum([]byte("SELECT 1;\r\nSELECT 2;\r\n"))
	if a != b {
		t.Errorf("CRLF changed the checksum")
	}
}

func TestParseEvidenceCardsJSON_Rejects(t *testing.T) {
	bad := map[string]string{
		"not json":     `{"policy_id":`,
		"empty array":  `[]`,
		"blank id":     `[{"policy_id":"  ","policy_title":"t","category":"c","equity_dimension":"e"}]`,
		"duplicate id": `[{"policy_id":"A"},{"policy_id":"A"}]`,
		"object":       `{"policy_id":"A"}`,
	}
	for name, in := range bad {
		if _, err := parseEvidenceCardsJSON([]byte(in)); err == nil {
			t.Errorf("%s: want error, got nil", name)
		}
	}
	cards, err := parseEvidenceCardsJSON([]byte(`[{"policy_id":"A","findings":null}]`))
	if err != nil {
		t.Fatal(err)
	}
	if string(cards[0].Findings) != "[]" || string(cards[0].StatewideContext) != "{}" {
		t.Errorf("defaults not applied: %+v", cards[0])
	}
}

// ── Integration tests (need PDI_TEST_DATABASE_URL; skipped under -short) ───

func seedLISAFixture(t *testing.T, s *PostgresStore) (older, newer string) {
	t.Helper()
	ctx := context.Background()
	geos := []geo.Geography{
		sampleCounty("55025", "Dane County"),
		sampleCounty("55001", "Adams County"),
		sampleTract("55025000100"), sampleTract("55025000201"), sampleTract("55025000202"),
		sampleTract("55001950100"),
	}
	if err := s.PutGeographies(ctx, geos); err != nil {
		t.Fatal(err)
	}
	ins := func(variable, computed string) string {
		var id string
		if err := s.pool.QueryRow(ctx, `
INSERT INTO analyses (type, scope_geoid, scope_level, parameters, results, vintage, computed_at)
VALUES ('lisa', NULL, 'state', jsonb_build_object('variable', $1::text), '{}', 'TEST', $2::timestamptz)
RETURNING id::text`, variable, computed).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	older = ins("var_older", "2026-01-01T00:00:00Z")
	newer = ins("var_newer", "2026-06-01T00:00:00Z")
	rows := []struct{ a, g, tier string }{
		{older, "55025000100", "HH"}, {older, "55025000201", "NS"}, {older, "55025000202", "NS"},
		{newer, "55025000100", "LL"}, {newer, "55025000201", "LL"}, {newer, "55025000202", "NS"},
		{newer, "55001950100", "HH"}, // another county: must not be counted
	}
	for _, r := range rows {
		if _, err := s.pool.Exec(ctx, `
INSERT INTO analysis_scores (analysis_id, geoid, score, percentile, tier, details)
VALUES ($1::uuid, $2, 0, 0, $3, '{}')`, r.a, r.g, r.tier); err != nil {
			t.Fatal(err)
		}
	}
	return older, newer
}

// Reverting QueryLISACountyProfile to the all-analyses query makes this
// report 6 tracts (3 tracts x 2 analyses) and fails.
func TestLISACountyProfile_OneAnalysisDistinctTracts(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	older, newer := seedLISAFixture(t, s)

	p, err := s.QueryLISACountyProfile(ctx, "55025")
	if err != nil {
		t.Fatal(err)
	}
	if p.TotalTracts != 3 {
		t.Errorf("TotalTracts = %d, want 3 (distinct tracts in ONE analysis)", p.TotalTracts)
	}
	if p.AnalysisID != newer {
		t.Errorf("default analysis = %s, want newest %s", p.AnalysisID, newer)
	}
	if p.VariableID != "var_newer" {
		t.Errorf("VariableID = %q", p.VariableID)
	}
	if len(p.AnalysesAvailable) != 2 || p.AnalysesAvailable[0].ID != newer {
		t.Errorf("AnalysesAvailable = %+v", p.AnalysesAvailable)
	}
	got := map[string]int{}
	for _, c := range p.Clusters {
		got[c.Cluster] = c.Count
	}
	if got["LL"] != 2 || got["NS"] != 1 || len(got) != 2 {
		t.Errorf("clusters = %v, want LL:2 NS:1", got)
	}

	p2, err := s.QueryLISACountyProfileForAnalysis(ctx, "55025", older)
	if err != nil {
		t.Fatal(err)
	}
	if p2.TotalTracts != 3 || p2.AnalysisID != older {
		t.Errorf("older analysis profile = %+v", p2)
	}

	_, err = s.QueryLISACountyProfileForAnalysis(ctx, "55025", "00000000-0000-0000-0000-000000000000")
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown analysis: err = %v, want ErrNotFound", err)
	}

	empty, err := s.QueryLISACountyProfile(ctx, "55999")
	if err != nil {
		t.Fatal(err)
	}
	if empty.TotalTracts != 0 || len(empty.Clusters) != 0 || empty.AnalysisID != "" {
		t.Errorf("county with no LISA data: %+v", empty)
	}
}

func TestLISAFallbackVariableName(t *testing.T) {
	for _, id := range []string{"pct_poc", "median_hh_income", "pct_cost_burdened"} {
		n := lisaFallbackVariableName(id)
		if n == "" || n == id {
			t.Errorf("%s: fallback name %q is empty or the raw id", id, n)
		}
		if got := lisaAnalysisName(id, n, "V"); strings.Contains(got, id) {
			t.Errorf("%s: analysis name %q still shows the raw id", id, got)
		}
	}
	if got := lisaFallbackVariableName("poverty_rate"); got != "" {
		t.Errorf("unknown ids must fall back to the id, got %q", got)
	}
}

// The analysis id is matched without regard to case, and an analysis with a
// multi-variable parameter set (no single "variable") is not offered.
func TestLISACountyProfile_IDCaseAndMultiVariable(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	older, _ := seedLISAFixture(t, s)
	var multi string
	if err := s.pool.QueryRow(ctx, `
INSERT INTO analyses (type, scope_geoid, scope_level, parameters, results, vintage, computed_at)
VALUES ('lisa', NULL, 'state', '{"variables":["a","b"]}', '{}', 'TEST', '2026-07-01T00:00:00Z')
RETURNING id::text`).Scan(&multi); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `
INSERT INTO analysis_scores (analysis_id, geoid, score, percentile, tier, details)
VALUES ($1::uuid, '55025000100', 0, 0, 'HH', '{}')`, multi); err != nil {
		t.Fatal(err)
	}
	p, err := s.QueryLISACountyProfileForAnalysis(ctx, "55025", strings.ToUpper(older))
	if err != nil {
		t.Fatalf("upper-case id: %v", err)
	}
	if p.AnalysisID != older {
		t.Errorf("AnalysisID = %q, want %q", p.AnalysisID, older)
	}
	for _, a := range p.AnalysesAvailable {
		if a.ID == multi {
			t.Errorf("multi-variable analysis %s is offered", multi)
		}
	}
}

// The relabel migration recomputes the label from the stored quadrant code;
// running it twice changes nothing the second time.
func TestLISARelabelMigration_RecomputesFromQuadrant(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	if err := s.PutGeographies(ctx, []geo.Geography{
		sampleCounty("55025", "Dane County"),
		sampleTract("55025000100"), sampleTract("55025000201"), sampleTract("55025000202"),
		sampleTract("55025000204"), sampleTract("55025000205"), sampleTract("55025000206"),
	}); err != nil {
		t.Fatal(err)
	}
	var id string
	if err := s.pool.QueryRow(ctx, `
INSERT INTO analyses (type, scope_level, parameters, results, vintage)
VALUES ('lisa', 'state', '{"variable":"v"}', '{}', 'TEST') RETURNING id::text`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	// Labels as the old generator wrote them: {1:HH, 2:LL, 3:HL, 4:LH}.
	fixture := []struct {
		geoid, oldTier string
		quad           interface{}
		want           string
	}{
		{"55025000100", "HH", 1, "HH"},
		{"55025000201", "LL", 2, "LH"},
		{"55025000202", "HL", 3, "LL"},
		{"55025000204", "LH", 4, "HL"},
		{"55025000205", "NS", 3, "NS"},   // not significant: untouched
		{"55025000206", "HL", nil, "HL"}, // no quadrant code: untouched
	}
	for _, f := range fixture {
		if _, err := s.pool.Exec(ctx, `
INSERT INTO analysis_scores (analysis_id, geoid, score, percentile, tier, details)
VALUES ($1::uuid, $2, 0, 0, $3, jsonb_build_object('quadrant', $4::int))`, id, f.geoid, f.oldTier, f.quad); err != nil {
			t.Fatal(err)
		}
	}
	sql, err := migrationsFS.ReadFile("migrations/022_lisa_relabel_from_quadrant.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	tag, err := s.pool.Exec(ctx, string(sql))
	if err != nil {
		t.Fatal(err)
	}
	if tag.RowsAffected() != 3 {
		t.Errorf("first run updated %d rows, want 3", tag.RowsAffected())
	}
	tag, err = s.pool.Exec(ctx, string(sql))
	if err != nil {
		t.Fatal(err)
	}
	if tag.RowsAffected() != 0 {
		t.Errorf("second run updated %d rows, want 0 (idempotent)", tag.RowsAffected())
	}
	for _, f := range fixture {
		var tier string
		if err := s.pool.QueryRow(ctx, `SELECT tier FROM analysis_scores WHERE analysis_id=$1::uuid AND geoid=$2`,
			id, f.geoid).Scan(&tier); err != nil {
			t.Fatal(err)
		}
		if tier != f.want {
			t.Errorf("%s quadrant %v: tier %q, want %q", f.geoid, f.quad, tier, f.want)
		}
	}
}

func clearEvidenceCards(t *testing.T, s *PostgresStore) {
	t.Helper()
	ctx := context.Background()
	for _, q := range []string{`DELETE FROM evidence_cards`, `DELETE FROM seed_state WHERE name = 'evidence_cards'`} {
		if _, err := s.pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
}

func syntheticCards(cards ...[2]string) []byte {
	parts := make([]string, len(cards))
	for i, c := range cards {
		parts[i] = fmt.Sprintf(`{"policy_id":%q,"policy_title":"T","category":"cat","equity_dimension":"dim","key_finding":%q,"statewide_context":{"n":%d}}`,
			c[0], c[1], i)
	}
	return []byte("[" + strings.Join(parts, ",") + "]")
}

func cardFinding(t *testing.T, s *PostgresStore, policyID string) (string, int, bool) {
	t.Helper()
	var kf string
	var id int
	err := s.pool.QueryRow(context.Background(),
		`SELECT COALESCE(key_finding,''), id FROM evidence_cards WHERE policy_id=$1`, policyID).Scan(&kf, &id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", 0, false
	}
	if err != nil {
		t.Fatal(err)
	}
	return kf, id, true
}

// Reverting SeedEvidenceCardsFromJSON to "skip when the table has rows" fails
// the second-file step: the corrupted card stays and the dropped card stays.
func TestSeedEvidenceCards_ReplacesOnHashChange(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	clearEvidenceCards(t, s)
	t.Cleanup(func() { clearEvidenceCards(t, s) })

	v1 := syntheticCards([2]string{"T-1", "one"}, [2]string{"T-2", "two"}, [2]string{"T-3", "three"})
	res, err := s.SeedEvidenceCards(ctx, v1)
	if err != nil {
		t.Fatal(err)
	}
	if res.Skipped || res.Upserted != 3 {
		t.Fatalf("first seed: %+v", res)
	}
	_, id2, _ := cardFinding(t, s, "T-2")

	// Same file again: no-op, even though a row was corrupted meanwhile.
	if _, err := s.pool.Exec(ctx, `UPDATE evidence_cards SET key_finding='CORRUPT' WHERE policy_id='T-1'`); err != nil {
		t.Fatal(err)
	}
	if res, err = s.SeedEvidenceCards(ctx, v1); err != nil || !res.Skipped {
		t.Fatalf("same hash: res=%+v err=%v, want skipped", res, err)
	}

	// A changed file replaces the table: T-1 restored from the file, T-3 gone.
	v2 := syntheticCards([2]string{"T-1", "one"}, [2]string{"T-2", "two, reworded"})
	if res, err = s.SeedEvidenceCards(ctx, v2); err != nil {
		t.Fatal(err)
	}
	if res.Skipped || res.Upserted != 2 || res.Removed != 1 {
		t.Errorf("second seed: %+v, want upserted 2 removed 1", res)
	}
	if kf, _, _ := cardFinding(t, s, "T-1"); kf != "one" {
		t.Errorf("T-1 key_finding = %q, want restored %q", kf, "one")
	}
	if kf, id, _ := cardFinding(t, s, "T-2"); kf != "two, reworded" || id != id2 {
		t.Errorf("T-2 = (%q, id %d), want reworded text and stable id %d", kf, id, id2)
	}
	if _, _, ok := cardFinding(t, s, "T-3"); ok {
		t.Errorf("T-3 should have been removed")
	}

	// Bad input leaves table and recorded hash untouched.
	for _, bad := range [][]byte{[]byte(`[]`), []byte(`[{"policy_id":"X"},{"policy_id":"X"}]`), []byte(`nope`)} {
		if _, err := s.SeedEvidenceCards(ctx, bad); err == nil {
			t.Errorf("bad input %q accepted", bad)
		}
	}
	n, err := s.CountEvidenceCards(ctx, EvidenceCardFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Errorf("after bad input, %d cards, want 2", n)
	}
	if res, err = s.SeedEvidenceCards(ctx, v2); err != nil || !res.Skipped {
		t.Errorf("hash should still be v2's: res=%+v err=%v", res, err)
	}
}

func TestCounts_PoliciesAndEvidenceCards(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	if _, err := s.pool.Exec(ctx, `DELETE FROM policies WHERE id LIKE 'CNT-%'`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = s.pool.Exec(context.Background(), `DELETE FROM policies WHERE id LIKE 'CNT-%'`) })
	var ps []PolicyRecord
	for i := 0; i < 5; i++ {
		cat := "a"
		if i >= 3 {
			cat = "b"
		}
		ps = append(ps, PolicyRecord{ID: fmt.Sprintf("CNT-%d", i), Candidate: "cnt-test", Category: cat, Title: "t"})
	}
	if err := s.PutPolicies(ctx, ps); err != nil {
		t.Fatal(err)
	}
	page, err := s.QueryPolicies(ctx, PolicyQuery{Candidate: "cnt-test", Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	n, err := s.CountPolicies(ctx, PolicyQuery{Candidate: "cnt-test", Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(page) != 2 || n != 5 {
		t.Errorf("page %d, total %d; want 2 and 5", len(page), n)
	}
	if n, _ = s.CountPolicies(ctx, PolicyQuery{Candidate: "cnt-test", Category: "b"}); n != 2 {
		t.Errorf("filtered total %d, want 2", n)
	}
	if _, err := s.QueryPolicies(ctx, PolicyQuery{Offset: -1}); !errors.Is(err, ErrInvalidPaging) {
		t.Errorf("negative offset: %v", err)
	}
	if _, err := s.QueryEvidenceCards(ctx, EvidenceCardFilter{Limit: -5}); !errors.Is(err, ErrInvalidPaging) {
		t.Errorf("negative limit: %v", err)
	}
}

// Reverting the parent clause to "parent_geoid = $n" makes the children list
// empty (no loader sets parent_geoid) and fails.
func TestQueryGeographies_ChildrenPopulationPaging(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	seedIndicatorDeps(t, s)
	state := geo.Geography{GEOID: "55", Level: geo.State, Name: "Wisconsin", StateFIPS: "55"}
	a := sampleTract("55025000100")
	a.Population = 0
	b := sampleTract("55025000201")
	b.Name = "100% Town"
	b.Population = 0
	c := sampleTract("55001950100")
	c.Name = "1000 Town"
	if err := s.PutGeographies(ctx, []geo.Geography{state, sampleCounty("55025", "Dane County"),
		sampleCounty("55001", "Adams County"), a, b, c}); err != nil {
		t.Fatal(err)
	}

	kids, err := s.QueryGeographies(ctx, GeoQuery{Level: geo.Tract, ParentGEOID: "55025"})
	if err != nil {
		t.Fatal(err)
	}
	n, err := s.CountGeographies(ctx, GeoQuery{Level: geo.Tract, ParentGEOID: "55025"})
	if err != nil {
		t.Fatal(err)
	}
	if len(kids) != 2 || n != 2 {
		t.Errorf("Dane children: %d listed, %d counted, want 2", len(kids), n)
	}
	counties, err := s.QueryGeographies(ctx, GeoQuery{Level: geo.County, ParentGEOID: "55"})
	if err != nil {
		t.Fatal(err)
	}
	if len(counties) != 2 {
		t.Errorf("state children: %d, want 2 counties", len(counties))
	}

	// Population from the latest total_population indicator.
	if _, err := s.pool.Exec(ctx, `
INSERT INTO indicator_meta (variable_id, source_id, name) VALUES ('total_population', 'test-source', 'Total population')
ON CONFLICT DO NOTHING`); err != nil {
		t.Fatal(err)
	}
	if err := s.PutIndicators(ctx, []Indicator{{GEOID: "55025000100", VariableID: "total_population", Vintage: "TEST", Value: fp(3210.4)}}); err != nil {
		t.Fatal(err)
	}
	if err := s.RefreshViews(ctx); err != nil {
		t.Fatal(err)
	}
	g, err := s.GetGeography(ctx, "55025000100")
	if err != nil {
		t.Fatal(err)
	}
	if g.Population != 3210 {
		t.Errorf("population from indicator = %d, want 3210", g.Population)
	}
	g2, _ := s.GetGeography(ctx, "55025000201")
	if g2.Population != 0 {
		t.Errorf("unknown population = %d, want 0 (omitted in JSON)", g2.Population)
	}
	gc, _ := s.GetGeography(ctx, "55025")
	if gc.Population != 550000 {
		t.Errorf("stored population fallback = %d, want 550000", gc.Population)
	}

	// LIKE metacharacters in a name search match literally.
	hits, err := s.QueryGeographies(ctx, GeoQuery{NameSearch: "100%"})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].GEOID != "55025000201" {
		t.Errorf("name search '100%%' = %+v, want only 100%% Town", hits)
	}

	for _, q := range []GeoQuery{{Limit: -1}, {Offset: -1}, {Limit: MaxStoreLimit + 1}} {
		if _, err := s.QueryGeographies(ctx, q); !errors.Is(err, ErrInvalidPaging) {
			t.Errorf("QueryGeographies(%+v) err = %v, want ErrInvalidPaging", q, err)
		}
	}
}

func TestRecoverStaleRuns(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	if _, err := s.pool.Exec(ctx, `DELETE FROM analysis_runs WHERE run_type LIKE 'stale-test%'`); err != nil {
		t.Fatal(err)
	}
	ins := func(kind, status string, startedAgo time.Duration) string {
		var id string
		if err := s.pool.QueryRow(ctx, `
INSERT INTO analysis_runs (run_type, status, started_at)
VALUES ($1, $2, CASE WHEN $2 = 'running' THEN now() - make_interval(secs => $3) END)
RETURNING id::text`, kind, status, startedAgo.Seconds()).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	stale := ins("stale-test-a", "running", 2*time.Hour)
	fresh := ins("stale-test-b", "running", time.Minute)
	queued := ins("stale-test-c", "queued", 0)

	n, err := s.RecoverStaleRuns(ctx, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("recovered %d, want 1", n)
	}
	for id, want := range map[string]string{stale: "failed", fresh: "running", queued: "queued"} {
		r, err := s.GetAnalysisRun(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if r.Status != want {
			t.Errorf("run %s status %q, want %q", id, r.Status, want)
		}
		if want == "failed" && (r.Error == "" || r.FinishedAt == "") {
			t.Errorf("failed run lacks error/finished_at: %+v", r)
		}
	}
	_, _ = s.pool.Exec(ctx, `DELETE FROM analysis_runs WHERE run_type LIKE 'stale-test%'`)
}

// Two Migrate calls record each version once, and 018's DELETE does not run
// again: a row it would delete, inserted after the first Migrate, survives.
// Reverting Migrate to "run every file every time" deletes that row.
func TestMigrate_LedgerRunsEachFileOnce(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `
INSERT INTO factor_scores (geoid, factor_name, factor_score, analysis_vintage)
VALUES ('55999', 'ledger_probe', 1, '2023-efa-v1') ON CONFLICT DO NOTHING`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = s.pool.Exec(context.Background(), `DELETE FROM factor_scores WHERE factor_name='ledger_probe'`)
	})
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	rep := s.LastMigrateReport()
	if len(rep.Applied) != 0 || len(rep.Adopted) != 0 {
		t.Errorf("second Migrate ran files: %+v", rep)
	}
	var probe int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM factor_scores WHERE factor_name='ledger_probe'`).Scan(&probe); err != nil {
		t.Fatal(err)
	}
	if probe != 1 {
		t.Errorf("018's DELETE ran again on the second Migrate")
	}
	files, _ := loadMigrationFiles()
	var recorded, dup int
	if err := s.pool.QueryRow(ctx, `SELECT count(*), count(*) - count(DISTINCT version) FROM schema_migrations`).Scan(&recorded, &dup); err != nil {
		t.Fatal(err)
	}
	if recorded != len(files) || dup != 0 {
		t.Errorf("ledger holds %d rows (%d duplicate), want %d", recorded, dup, len(files))
	}
}

// First adoption on a database migrated by an older binary (no ledger): files
// whose effect is present are adopted without running; a file whose
// post-condition fails (018, given a sentinel MOE row) runs once.
func TestMigrate_AdoptsLegacyDatabase(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	seedIndicatorDeps(t, s)
	if err := s.PutGeographies(ctx, []geo.Geography{sampleCounty("55025", "Dane County")}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutIndicators(ctx, []Indicator{{GEOID: "55025", VariableID: "test_var_a", Vintage: "T",
		Value: fp(1), MarginOfError: fp(-555555555)}}); err != nil {
		t.Fatal(err)
	}
	// Simulate the pre-ledger state.
	if _, err := s.pool.Exec(ctx, `DROP TABLE schema_migrations`); err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	rep := s.LastMigrateReport()
	has := func(list []string, prefix string) bool {
		for _, n := range list {
			if strings.HasPrefix(n, prefix) {
				return true
			}
		}
		return false
	}
	if !has(rep.Applied, "018_") {
		t.Errorf("018 should run (sentinel MOE present): %+v", rep)
	}
	for _, v := range []string{"013_", "014_", "015_", "016_", "019_", "020_"} {
		if !has(rep.Adopted, v) {
			t.Errorf("%s should be adopted without running: %+v", v, rep)
		}
	}
	var sentinels int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM indicators WHERE margin_of_error <= -111111111`).Scan(&sentinels); err != nil {
		t.Fatal(err)
	}
	if sentinels != 0 {
		t.Errorf("018 did not repair the sentinel MOE")
	}
}

// A brand-new database runs every migration and adopts none.
func TestMigrate_FreshDatabaseRunsEverything(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	name := fmt.Sprintf("pdi_fix_fresh_%d", time.Now().UnixNano())
	if _, err := s.pool.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Skipf("cannot create a scratch database: %v", err)
	}
	defer func() { _, _ = s.pool.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)") }()

	cfg := s.pool.Config().ConnConfig.Copy()
	connStr := strings.Replace(os.Getenv("PDI_TEST_DATABASE_URL"), "/"+cfg.Database, "/"+name, 1)
	fresh, err := NewPostgresStore(ctx, connStr)
	if err != nil {
		t.Fatal(err)
	}
	rep := fresh.LastMigrateReport()
	fresh.Close()
	files, _ := loadMigrationFiles()
	if len(rep.Applied) != len(files) || len(rep.Adopted) != 0 {
		t.Errorf("fresh DB: applied %d adopted %d, want %d and 0", len(rep.Applied), len(rep.Adopted), len(files))
	}
}

// sources_with_data comes from the store: three registered sources with
// catalogued variables, indicator rows for two of them, so the count is 2
// (not 3 registered, not the number of variables or rows).
func TestCountSourcesWithData(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	if err := s.PutGeographies(ctx, []geo.Geography{sampleCounty("55025", "Dane County"), sampleCounty("55001", "Adams County")}); err != nil {
		t.Fatal(err)
	}
	for _, src := range []string{"swd-a", "swd-b", "swd-c"} {
		vars := []VariableMeta{
			{VariableID: src + "_v1", SourceID: src, Name: src + " one", Unit: "count", Direction: "neutral"},
			{VariableID: src + "_v2", SourceID: src, Name: src + " two", Unit: "count", Direction: "neutral"},
		}
		if err := s.RegisterSource(ctx, SourceMeta{SourceID: src, Name: src, Category: "test"}, vars); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := s.CountSourcesWithData(ctx); err != nil || n != 0 {
		t.Fatalf("before any indicator: %d, %v; want 0", n, err)
	}
	v := 1.0
	var rows []Indicator
	for _, g := range []string{"55025", "55001"} {
		rows = append(rows,
			Indicator{GEOID: g, VariableID: "swd-a_v1", Vintage: "TEST", Value: &v},
			Indicator{GEOID: g, VariableID: "swd-a_v2", Vintage: "TEST", Value: &v},
			Indicator{GEOID: g, VariableID: "swd-b_v1", Vintage: "TEST", Value: &v},
		)
	}
	if err := s.PutIndicators(ctx, rows); err != nil {
		t.Fatal(err)
	}
	if n, err := s.CountSourcesWithData(ctx); err != nil || n != 2 {
		t.Errorf("CountSourcesWithData = %d, %v; want 2", n, err)
	}
}
