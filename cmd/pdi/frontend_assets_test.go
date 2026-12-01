package main

import (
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
