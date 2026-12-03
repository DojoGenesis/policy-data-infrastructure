package main

import (
	"bytes"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"
	"testing"
	"testing/fstest"

	xhtml "golang.org/x/net/html"
)

// Markup rules for the embedded pages (wave 3, seam S9):
//
//   - inline-defer: an inline <script> (no src) with defer or async. Both
//     attributes are ignored on inline scripts, so the code runs at once,
//     not when the author expected.
//   - style-in-main: a <style> element inside <main>. Page styles belong in
//     the head, where every other page keeps them.
//   - a-without-href: an <a> with none of href, :href and x-bind:href
//     outside a <template>. Such a link is not focusable and does nothing.
//
// htmlRuleAllow is the place for a violation that is known and on its way
// out: the page file and the one rule it may break for now. It is ignored
// when PDI_HTML_STRICT=1. It is empty: the three pages that broke a rule
// when the rules arrived were fixed in the same wave. Keep it empty; an
// entry here is a debt, not a fix.
var htmlRuleAllow = map[string]string{}

type htmlViolation struct {
	file string
	line int
	rule string
}

func (v htmlViolation) String() string { return fmt.Sprintf("%s:%d: %s", v.file, v.line, v.rule) }

func hasHTMLAttr(t xhtml.Token, keys ...string) bool {
	for _, a := range t.Attr {
		for _, k := range keys {
			if strings.EqualFold(a.Key, k) {
				return true
			}
		}
	}
	return false
}

// htmlRuleViolations tokenizes one page the way a browser reads it
// (comments and script text are not markup) and returns every violation.
func htmlRuleViolations(name string, data []byte) []htmlViolation {
	z := xhtml.NewTokenizer(bytes.NewReader(data))
	var out []htmlViolation
	line := 1
	mainDepth, templateDepth := 0, 0
	for {
		tt := z.Next()
		raw := z.Raw()
		at := line
		line += bytes.Count(raw, []byte("\n"))
		switch tt {
		case xhtml.ErrorToken:
			return out
		case xhtml.StartTagToken, xhtml.SelfClosingTagToken:
			tok := z.Token()
			switch tok.Data {
			case "main":
				if tt == xhtml.StartTagToken {
					mainDepth++
				}
			case "template":
				if tt == xhtml.StartTagToken {
					templateDepth++
				}
			case "script":
				if !hasHTMLAttr(tok, "src") && hasHTMLAttr(tok, "defer", "async") {
					out = append(out, htmlViolation{name, at, "inline-defer"})
				}
			case "style":
				if mainDepth > 0 {
					out = append(out, htmlViolation{name, at, "style-in-main"})
				}
			case "a":
				if templateDepth == 0 && !hasHTMLAttr(tok, "href", ":href", "x-bind:href") {
					out = append(out, htmlViolation{name, at, "a-without-href"})
				}
			}
		case xhtml.EndTagToken:
			n, _ := z.TagName()
			switch string(n) {
			case "main":
				if mainDepth > 0 {
					mainDepth--
				}
			case "template":
				if templateDepth > 0 {
					templateDepth--
				}
			}
		}
	}
}

// checkHTMLRules returns the violations in every *.html file of fsys that
// allow does not cover (all of them when strict), and the number of files
// read.
func checkHTMLRules(t *testing.T, fsys fs.FS, allow map[string]string, strict bool) ([]htmlViolation, int) {
	t.Helper()
	var bad []htmlViolation
	n := 0
	err := fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || strings.ToLower(path.Ext(p)) != ".html" {
			return nil
		}
		data, err := fs.ReadFile(fsys, p)
		if err != nil {
			return err
		}
		n++
		for _, v := range htmlRuleViolations(p, data) {
			if !strict && allow[p] == v.rule {
				t.Logf("allowed until fixed: %s", v)
				continue
			}
			bad = append(bad, v)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return bad, n
}

// TestFrontendHTMLRules applies the three markup rules to every embedded
// page. Set PDI_HTML_STRICT=1 to ignore the allowlist.
func TestFrontendHTMLRules(t *testing.T) {
	feFS, err := fs.Sub(frontendFS, "frontend")
	if err != nil {
		t.Fatal(err)
	}
	strict := os.Getenv("PDI_HTML_STRICT") == "1"
	bad, n := checkHTMLRules(t, feFS, htmlRuleAllow, strict)
	if n < 10 {
		t.Fatalf("only %d HTML files found in the embedded frontend", n)
	}
	for _, v := range bad {
		t.Errorf("%s", v)
	}
}

// TestFrontendHTMLRulesFire shows each rule catches its pattern, and that
// the exemptions (a src, a <template>, a style outside <main>, a comment)
// hold, on fixtures rather than the live pages.
func TestFrontendHTMLRulesFire(t *testing.T) {
	page := `<!doctype html><html><head><style>h1{}</style>
<script defer src="/static/a.js"></script>
<!-- <script defer>x()</script> -->
</head><body>
<main>
<h1>Privacy</h1>
<style></style>
<script async>y()</script>
<a>no link</a>
<a href="/x">ok</a><a :href="u">ok</a><a x-bind:href="u">ok</a>
<template x-for="i in list"><a @click="go(i)">in a template</a></template>
</main>
<script defer>z()</script>
</body></html>`
	got := htmlRuleViolations("privacy.html", []byte(page))
	want := []string{"privacy.html:7: style-in-main", "privacy.html:8: inline-defer", "privacy.html:9: a-without-href", "privacy.html:13: inline-defer"}
	var gotS []string
	for _, v := range got {
		gotS = append(gotS, v.String())
	}
	if strings.Join(gotS, "|") != strings.Join(want, "|") {
		t.Errorf("violations:\n got %v\nwant %v", gotS, want)
	}

	// An allowlist covers only its own file and rule; strict ignores it.
	// The fixture brings its own list, so this holds while the real one is
	// empty. Its file names are no page's, so the "allowed until fixed" line
	// it logs cannot be read as one about a live page. The allowed file also
	// breaks a second rule, which its entry must not excuse.
	allow := map[string]string{"fixture-allowed.html": "style-in-main"}
	fsys := fstest.MapFS{
		"fixture-allowed.html": {Data: []byte(`<html><body><main><style></style><a>x</a></main></body></html>`)},
		"fixture-blocked.html": {Data: []byte(`<html><body><main><style></style></main></body></html>`)},
	}
	str := func(vs []htmlViolation) string {
		var s []string
		for _, v := range vs {
			s = append(s, v.String())
		}
		return strings.Join(s, "|")
	}
	if bad, _ := checkHTMLRules(t, fsys, allow, false); str(bad) != "fixture-allowed.html:1: a-without-href|fixture-blocked.html:1: style-in-main" {
		t.Errorf("non-strict: %v, want only fixture-allowed.html's a-without-href and fixture-blocked.html's style-in-main", bad)
	}
	if bad, _ := checkHTMLRules(t, fsys, allow, true); str(bad) != "fixture-allowed.html:1: style-in-main|fixture-allowed.html:1: a-without-href|fixture-blocked.html:1: style-in-main" {
		t.Errorf("strict: %v, want all three violations", bad)
	}
}
