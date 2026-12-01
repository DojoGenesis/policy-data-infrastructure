package main

import (
	"context"
	"strings"
	"testing"

	"github.com/DojoGenesis/policy-data-infrastructure/pkg/store"
)

// The two silent-default defects fixed per the 2026-08-02 handoff (ADR-014 F5):
// composite --weights silently zeroed unlisted variables, and ols took its
// outcome from alphabetical sort order. These tests pin the loud behavior.

func TestCompositeWeightsMustCoverEveryScopeVariable(t *testing.T) {
	varIDs := []string{"cdc_obesity", "poverty_rate", "uninsured_rate"}
	geoids := []string{"55025000100"}
	matrix := [][]*float64{{nil}, {nil}, {nil}}

	// Missing weights must error, naming the uncovered variables.
	_, err := runCompositeAnalysis(context.Background(), nil, "55025", "county",
		varIDs, geoids, matrix, "poverty_rate:0.5", "ACS-2024-5yr")
	if err == nil {
		t.Fatal("expected error for weights covering 1 of 3 variables, got nil")
	}
	for _, want := range []string{"cdc_obesity", "uninsured_rate"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error should name uncovered variable %q; got: %v", want, err)
		}
	}
}

func TestCompositeWeightsRejectUnknownVariables(t *testing.T) {
	varIDs := []string{"poverty_rate"}
	geoids := []string{"55025000100"}
	matrix := [][]*float64{{nil}}

	_, err := runCompositeAnalysis(context.Background(), nil, "55025", "county",
		varIDs, geoids, matrix, "poverty_rate:0.5,not_a_variable:0.5", "ACS-2024-5yr")
	if err == nil {
		t.Fatal("expected error for weight naming an out-of-scope variable, got nil")
	}
	if !strings.Contains(err.Error(), "not_a_variable") {
		t.Errorf("error should name the unknown variable; got: %v", err)
	}
}

func TestParseWeightsRejectsMalformedEntries(t *testing.T) {
	if _, err := parseWeights("poverty_rate"); err == nil {
		t.Error("expected error for entry with no colon")
	}
	if _, err := parseWeights("poverty_rate:abc"); err == nil {
		t.Error("expected error for non-numeric weight")
	}
	m, err := parseWeights("a:0.5, b:0")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if m["a"] != 0.5 || m["b"] != 0 {
		t.Errorf("parsed weights wrong: %#v", m)
	}
}

// percentileStore records what runCompositeAnalysis writes. Embedding the
// interface keeps the stub to the two methods the function calls.
type percentileStore struct {
	store.Store
	scores []store.AnalysisScore
}

func (p *percentileStore) PutAnalysis(context.Context, store.AnalysisResult) (string, error) {
	return "11111111-2222-4333-8444-555555555555", nil
}
func (p *percentileStore) PutAnalysisScores(_ context.Context, s []store.AnalysisScore) error {
	p.scores = append(p.scores, s...)
	return nil
}

// The percentile column must hold a 0-100 rank within the run. It used to
// hold the raw composite score.
func TestCompositeWritesRealPercentiles(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	varIDs := []string{"a", "b"}
	geoids := []string{"55025000100", "55025000200", "55025000300", "55025000400", "55025000500"}
	matrix := [][]*float64{
		{f(1), f(2), f(3), f(4), f(5)},
		{f(10), f(20), f(30), f(40), f(50)},
	}
	ps := &percentileStore{}
	if _, err := runCompositeAnalysis(context.Background(), ps, "55025", "county", varIDs, geoids, matrix, "a:2,b:1", "ACS-2024-5yr"); err != nil {
		t.Fatal(err)
	}
	if len(ps.scores) != 5 {
		t.Fatalf("%d scores written", len(ps.scores))
	}
	seen := map[float64]bool{}
	for _, s := range ps.scores {
		if s.Percentile < 0 || s.Percentile > 100 {
			t.Fatalf("percentile %v is not a 0-100 rank", s.Percentile)
		}
		if s.Percentile == s.Score && s.Score != 0 && s.Score != 100 {
			t.Fatalf("percentile equals the raw score %v", s.Score)
		}
		seen[s.Percentile] = true
	}
	for _, want := range []float64{0, 25, 50, 75, 100} {
		if !seen[want] {
			t.Errorf("five distinct scores should rank at 0/25/50/75/100; got %v", seen)
			break
		}
	}
	// Rank 1 (highest score) is the 100th percentile.
	for _, s := range ps.scores {
		if s.Rank != nil && *s.Rank == 1 && s.Percentile != 100 {
			t.Errorf("rank 1 has percentile %v", s.Percentile)
		}
	}
}
