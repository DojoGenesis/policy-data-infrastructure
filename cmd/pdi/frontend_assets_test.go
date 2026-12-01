package main

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// feAssetsRefPattern finds /static/<path> references in the frontend's HTML,
// JavaScript and CSS. The character class stops at quotes, whitespace, angle
// brackets, parentheses, backticks and the query or hash that may follow.
var feAssetsRefPattern = regexp.MustCompile("/static/[^\\s\"'<>()`?#\\\\]*")

// feAssetsRequired are files whose absence breaks a page outright. They were
// once missing from every clean build because .gitignore skipped *.geojson,
// so the /map page loaded blank. They are named here so the test cannot pass
// by finding no reference to them.
var feAssetsRequired = []string{
	"tracts.geojson",
	"counties.geojson",
}

// TestFrontendStaticReferencesExist walks the embedded frontend and fails if
// any /static/... path that an HTML, JS or CSS file refers to is not in the
// embedded file system. The server serves that file system under /static/, so
// a missing file here is a 404 on the live site.
func TestFrontendStaticReferencesExist(t *testing.T) {
	feFS, err := fs.Sub(frontendFS, "frontend")
	if err != nil {
		t.Fatalf("fs.Sub(frontendFS, frontend): %v", err)
	}

	// refs maps a referenced file path (relative to the frontend root) to the
	// files that mention it.
	refs := map[string][]string{}
	scanned := 0
	walkErr := fs.WalkDir(feFS, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		switch strings.ToLower(path.Ext(p)) {
		case ".html", ".js", ".css":
		default:
			return nil
		}
		data, readErr := fs.ReadFile(feFS, p)
		if readErr != nil {
			return readErr
		}
		scanned++
		for _, m := range feAssetsRefPattern.FindAllString(string(data), -1) {
			// Prose in comments ends a path with punctuation.
			rel := strings.TrimRight(strings.TrimPrefix(m, "/static/"), ".,;:")
			// A trailing slash or an empty remainder is a directory or a
			// prefix that code completes at run time (for example
			// "/static/videos/" + name). It names no single file.
			if rel == "" || strings.HasSuffix(rel, "/") {
				continue
			}
			refs[rel] = append(refs[rel], p)
		}
		return nil
	})
	if walkErr != nil {
		t.Fatalf("walking embedded frontend: %v", walkErr)
	}

	if scanned == 0 {
		t.Fatal("no HTML, JS or CSS files found in the embedded frontend: the test would pass for the wrong reason")
	}
	if len(refs) == 0 {
		t.Fatal("no /static/ references found: the pattern or the walk is broken, and the test would pass for the wrong reason")
	}

	var missing []string
	for rel, from := range refs {
		if _, statErr := fs.Stat(feFS, rel); statErr != nil {
			sort.Strings(from)
			missing = append(missing, "/static/"+rel+"  (referenced by "+strings.Join(feAssetsUnique(from), ", ")+")")
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Errorf("%d /static/ path(s) referenced by the frontend are missing from the embedded file system:\n  %s",
			len(missing), strings.Join(missing, "\n  "))
	}

	for _, name := range feAssetsRequired {
		info, statErr := fs.Stat(feFS, name)
		if statErr != nil {
			t.Errorf("required frontend file %s is missing from the embedded file system (is it ignored by .gitignore?): %v", name, statErr)
			continue
		}
		if info.Size() == 0 {
			t.Errorf("required frontend file %s is empty", name)
		}
		if _, referenced := refs[name]; !referenced {
			t.Errorf("no HTML or JS file refers to /static/%s any more; update feAssetsRequired if that is intended", name)
		}
	}
}

func feAssetsUnique(in []string) []string {
	out := make([]string, 0, len(in))
	for i, s := range in {
		if i == 0 || s != in[i-1] {
			out = append(out, s)
		}
	}
	return out
}

// ── Spanish evidence findings (contract W2, seam S2) ────────────────────────

// digitRuns matches each run of digits. "1,542" and "10.6" read as the runs
// 1 542 and 10 6 in both languages, since PDI writes numbers the 1,542 way
// in Spanish too.
var digitRuns = regexp.MustCompile(`[0-9]+`)

// checkSpanishCards compares evidence_cards.json (an array of cards with
// policy_id and key_finding) with evidence_cards.es.json (one object:
// policy_id -> Spanish key_finding). It returns one message per failing
// policy_id, sorted: a card with no non-empty Spanish finding, a Spanish key
// with no English card, or a Spanish finding whose digit runs differ, in
// order, from the English one. A file that does not parse is one message.
func checkSpanishCards(en, es []byte) []string {
	var cards []struct {
		PolicyID   string `json:"policy_id"`
		KeyFinding string `json:"key_finding"`
	}
	if err := json.Unmarshal(en, &cards); err != nil {
		return []string{"evidence_cards.json does not parse: " + err.Error()}
	}
	var spanish map[string]string
	if err := json.Unmarshal(es, &spanish); err != nil {
		return []string{"evidence_cards.es.json does not parse as one object of strings: " + err.Error()}
	}
	byID := map[string]string{}
	failures := map[string]string{}
	for _, c := range cards {
		byID[c.PolicyID] = c.KeyFinding
		s, ok := spanish[c.PolicyID]
		switch {
		case !ok:
			failures[c.PolicyID] = "has no Spanish finding"
		case strings.TrimSpace(s) == "":
			failures[c.PolicyID] = "has an empty Spanish finding"
		default:
			enRuns := digitRuns.FindAllString(c.KeyFinding, -1)
			esRuns := digitRuns.FindAllString(s, -1)
			if strings.Join(enRuns, " ") != strings.Join(esRuns, " ") {
				failures[c.PolicyID] = fmt.Sprintf("numbers differ: English %v, Spanish %v", enRuns, esRuns)
			}
		}
	}
	for id := range spanish {
		if _, ok := byID[id]; !ok {
			failures[id] = "is in the Spanish file but has no English card"
		}
	}
	out := make([]string, 0, len(failures))
	for id, why := range failures {
		out = append(out, id+": "+why)
	}
	sort.Strings(out)
	return out
}

func TestCheckSpanishCards(t *testing.T) {
	en := `[{"policy_id":"A-1","key_finding":"1,542 tracts; 10.6% poor"},{"policy_id":"B-2","key_finding":"No numbers here."}]`
	cases := []struct {
		name, es string
		want     []string // policy_ids that must fail, in order
	}{
		{"complete", `{"A-1":"1,542 secciones; 10.6% pobres","B-2":"Sin números."}`, nil},
		{"missing key", `{"A-1":"1,542 secciones; 10.6% pobres"}`, []string{"B-2"}},
		{"empty value", `{"A-1":"1,542 secciones; 10.6% pobres","B-2":"  "}`, []string{"B-2"}},
		{"extra key", `{"A-1":"1,542 secciones; 10.6% pobres","B-2":"Sin números.","C-3":"x"}`, []string{"C-3"}},
		{"changed digit", `{"A-1":"1,543 secciones; 10.6% pobres","B-2":"Sin números."}`, []string{"A-1"}},
		{"reordered numbers", `{"A-1":"10.6% pobres; 1,542 secciones","B-2":"Sin números."}`, []string{"A-1"}},
		{"several", `{"A-1":"1,542 secciones; 10.7% pobres","C-3":"x"}`, []string{"A-1", "B-2", "C-3"}},
	}
	for _, tc := range cases {
		got := checkSpanishCards([]byte(en), []byte(tc.es))
		if len(got) != len(tc.want) {
			t.Errorf("%s: got %v, want failures for %v", tc.name, got, tc.want)
			continue
		}
		for i, id := range tc.want {
			if !strings.HasPrefix(got[i], id+": ") {
				t.Errorf("%s: failure %d is %q, want it to name %s", tc.name, i, got[i], id)
			}
		}
	}
	if got := checkSpanishCards([]byte(en), []byte(`["not","an","object"]`)); len(got) != 1 || !strings.Contains(got[0], "does not parse") {
		t.Errorf("non-object Spanish file: %v", got)
	}
}

// TestEvidenceCardsSpanishComplete checks the embedded Spanish findings file
// against the English cards: every card has a Spanish finding that keeps its
// numbers, and the Spanish file has no extra keys.
func TestEvidenceCardsSpanishComplete(t *testing.T) {
	feFS, err := fs.Sub(frontendFS, "frontend")
	if err != nil {
		t.Fatalf("fs.Sub(frontendFS, frontend): %v", err)
	}
	en, err := fs.ReadFile(feFS, "evidence_cards.json")
	if err != nil {
		t.Fatalf("evidence_cards.json: %v", err)
	}
	es, err := fs.ReadFile(feFS, "evidence_cards.es.json")
	if err != nil {
		t.Fatalf("evidence_cards.es.json is missing from the embedded frontend: %v", err)
	}
	for _, f := range checkSpanishCards(en, es) {
		t.Error(f)
	}
}
