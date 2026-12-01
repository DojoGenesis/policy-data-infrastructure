package gateway

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/gin-gonic/gin"
)

// Page-serving tests run against fixture files (contract 9d), never the
// live embedded frontend that page tracks edit while this runs.

// A head written with attributes in an unusual order and quoting, plus both
// Spanish metas.
const fixtureComposites = `<!DOCTYPE html>
<html data-theme="light" lang="en">
<head>
<meta charset="utf-8">
<title>Composites | Policy Data Infrastructure</title>
<meta content="Build an index from indicators." name="description">
<meta name='pdi:title-es' content='Compuestos | Infraestructura de Datos de Políticas'>
<meta content="Crea un índice &amp; compáralo." name="pdi:description-es">
<link href="https://policydatainfrastructure.com/composite" rel="canonical">
<link rel="alternate" hreflang="es" href="https://policydatainfrastructure.com/es/composite">
<meta property="og:title" content="Composites">
<meta content="Build an index." property="og:description">
<meta property="og:url" content="https://policydatainfrastructure.com/composite"/>
</head>
<body><h1 data-en="Composites" data-es="Compuestos">Composites</h1><p>lang="en" in body text stays</p></body>
</html>`

// A page with no Spanish metas yet: the English title and description stay.
const fixtureNoES = `<!doctype html><html lang="en"><head><title>About PDI</title>
<meta name="description" content="About the project.">
<link rel="canonical" href="https://policydatainfrastructure.com/about"></head><body>about</body></html>`

const fixtureIndex = `<!doctype html><html lang="en"><head><title>PDI</title>
<meta name="pdi:title-es" content="Inicio"><link rel="canonical" href="https://policydatainfrastructure.com/"></head><body>home</body></html>`

func siteFS() fstest.MapFS {
	return fstest.MapFS{
		"index.html":           {Data: []byte(fixtureIndex)},
		"composites.html":      {Data: []byte(fixtureComposites)},
		"about.html":           {Data: []byte(fixtureNoES)},
		"404.html":             {Data: []byte(`<!doctype html><html lang="en"><head><title>Not found</title></head><body>missing page</body></html>`)},
		"robots.txt":           {Data: []byte("User-agent: *\nSitemap: https://policydatainfrastructure.com/sitemap.xml\n")},
		"llms.txt":             {Data: []byte("# PDI\n")},
		"styles.css":           {Data: []byte("body{color:red}")},
		"lib/api.js":           {Data: []byte("export const x=1;")},
		"videos/zscore.mp4":    {Data: []byte("not really a video")},
		"tracts.geojson":       {Data: []byte(`{"type":"FeatureCollection","features":[]}`)},
		"composites/README.md": {Data: []byte("x")},
	}
}

func newSiteRouter(t *testing.T, fsys fstest.MapFS) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(SecurityHeaders())
	r.Use(CORS(CORSConfig{AllowOrigins: []string{"https://policydatainfrastructure.com", "http://localhost:*"}}))
	r.Group("/v1").GET("/policy/ping", func(c *gin.Context) { c.String(200, "pong") })
	if err := RegisterSite(r, fsys, SiteOptions{}); err != nil {
		t.Fatal(err)
	}
	return r
}

func siteReq(r *gin.Engine, method, path string, hdr map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func TestSpanishHeadRewrite(t *testing.T) {
	out := string(SpanishHead([]byte(fixtureComposites), "composite"))
	for _, want := range []string{
		`lang="es"`,
		`<title>Compuestos | Infraestructura de Datos de Políticas</title>`,
		`content="Crea un índice &amp; compáralo."`,
		`<link href="https://policydatainfrastructure.com/es/composite" rel="canonical">`,
		`<meta property="og:url" content="https://policydatainfrastructure.com/es/composite">`,
		`<meta property="og:title" content="Compuestos | Infraestructura de Datos de Políticas">`,
		`<meta content="Crea un índice &amp; compáralo." property="og:description">`,
		// Untouched: the hreflang alternate and the body.
		`<link rel="alternate" hreflang="es" href="https://policydatainfrastructure.com/es/composite">`,
		`<p>lang="en" in body text stays</p>`,
		`data-theme="light"`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("Spanish head lacks %q\n%s", want, out)
		}
	}
	if strings.Contains(out, `lang="en"><`) || strings.Contains(out, "Build an index from indicators.") {
		t.Errorf("English head text survived:\n%s", out)
	}
	// Only head tags change: everything after </head> is byte-identical.
	i, j := strings.Index(fixtureComposites, "</head>"), strings.Index(out, "</head>")
	if fixtureComposites[i:] != out[j:] {
		t.Error("the document after </head> was altered")
	}
}

func TestSpanishHeadFallsBackToEnglish(t *testing.T) {
	out := string(SpanishHead([]byte(fixtureNoES), "about"))
	if !strings.Contains(out, "<title>About PDI</title>") || !strings.Contains(out, `content="About the project."`) {
		t.Errorf("without Spanish metas the English title and description must stay:\n%s", out)
	}
	if !strings.Contains(out, `lang="es"`) || !strings.Contains(out, "https://policydatainfrastructure.com/es/about") {
		t.Errorf("lang and canonical must still switch:\n%s", out)
	}
}

func TestSpanishRoutes(t *testing.T) {
	r := newSiteRouter(t, siteFS())

	w := siteReq(r, "GET", "/es/composite", nil)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "<title>Compuestos") {
		t.Fatalf("/es/composite must serve composites.html in Spanish: %d %s", w.Code, w.Body.String())
	}
	for _, p := range []string{"/es", "/es/"} {
		w := siteReq(r, "GET", p, nil)
		if w.Code != 200 || !strings.Contains(w.Body.String(), "<title>Inicio</title>") ||
			!strings.Contains(w.Body.String(), "https://policydatainfrastructure.com/es/") {
			t.Errorf("%s: %d %s", p, w.Code, w.Body.String())
		}
	}
	// Only pages in the table: other names get the 404 page with status 404.
	for _, p := range []string{"/es/404", "/es/static/styles.css", "/es/composites.html", "/es/nope"} {
		w := siteReq(r, "GET", p, nil)
		if w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), "missing page") {
			t.Errorf("%s: %d %s", p, w.Code, w.Body.String())
		}
		if !strings.Contains(w.Body.String(), `lang="es"`) {
			t.Errorf("%s: the Spanish 404 page should carry lang=es", p)
		}
	}
	// English page is untouched.
	w = siteReq(r, "GET", "/composite", nil)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `lang="en"`) {
		t.Fatalf("/composite: %d", w.Code)
	}
}

func TestRedirectsKeepQuery(t *testing.T) {
	r := newSiteRouter(t, siteFS())
	cases := map[string]string{
		"/explorer":             "/",
		"/explorer?geoid=55025": "/?geoid=55025",
		"/es/explorer?x=1":      "/es/?x=1",
		"/composites":           "/composite",
		"/es/composites":        "/es/composite",
	}
	for from, to := range cases {
		w := siteReq(r, "GET", from, nil)
		if w.Code != http.StatusMovedPermanently || w.Header().Get("Location") != to {
			t.Errorf("%s: %d -> %q, want 301 -> %q", from, w.Code, w.Header().Get("Location"), to)
		}
	}
}

func TestHEADWherePagesAndFilesWork(t *testing.T) {
	r := newSiteRouter(t, siteFS())
	for _, p := range []string{"/", "/composite", "/es/composite", "/static/styles.css", "/robots.txt", "/llms.txt"} {
		if w := siteReq(r, "HEAD", p, nil); w.Code != http.StatusOK {
			t.Errorf("HEAD %s = %d", p, w.Code)
		}
	}
}

func TestNotFound(t *testing.T) {
	r := newSiteRouter(t, siteFS())
	w := siteReq(r, "GET", "/nonexistent-xyz", nil)
	if w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), "missing page") {
		t.Fatalf("unknown page: %d %s", w.Code, w.Body.String())
	}
	w = siteReq(r, "GET", "/v1/policy/nope", nil)
	if w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), `"code":"not_found"`) {
		t.Fatalf("unknown API path must be JSON: %d %s", w.Code, w.Body.String())
	}
	// Without 404.html: plain text, still 404.
	fsys := siteFS()
	delete(fsys, "404.html")
	r2 := newSiteRouter(t, fsys)
	if w := siteReq(r2, "GET", "/nonexistent-xyz", nil); w.Code != http.StatusNotFound {
		t.Fatalf("no 404.html: %d", w.Code)
	}
	// A route whose file is missing is skipped, not served empty.
	if w := siteReq(r2, "GET", "/privacy", nil); w.Code != http.StatusNotFound {
		t.Fatalf("/privacy without privacy.html: %d", w.Code)
	}
	fsys["privacy.html"] = &fstest.MapFile{Data: []byte(`<html lang="en"><head><title>Privacy</title></head></html>`)}
	r3 := newSiteRouter(t, fsys)
	if w := siteReq(r3, "GET", "/privacy", nil); w.Code != 200 {
		t.Fatalf("/privacy with privacy.html: %d", w.Code)
	}
}

func TestStaticFiles(t *testing.T) {
	r := newSiteRouter(t, siteFS())

	// No folder listings, and /static/ is not the home page.
	for _, p := range []string{"/static/", "/static/lib/", "/static/videos", "/static/composites/"} {
		w := siteReq(r, "GET", p, nil)
		if w.Code == http.StatusOK || strings.Contains(w.Body.String(), "home") || strings.Contains(w.Body.String(), "<pre>") {
			t.Errorf("%s: %d %s", p, w.Code, w.Body.String())
		}
	}

	// Page files and the 404 page are served at their routes, never as raw
	// copies under /static/ (a 404 page with status 200 before).
	for _, p := range []string{"/static/index.html", "/static/404.html", "/static/composites.html"} {
		if w := siteReq(r, "GET", p, nil); w.Code != http.StatusNotFound {
			t.Errorf("%s: %d, want 404", p, w.Code)
		}
	}

	w := siteReq(r, "GET", "/static/lib/api.js", nil)
	if w.Code != 200 {
		t.Fatalf("api.js: %d", w.Code)
	}
	etag := w.Header().Get("ETag")
	if !strings.HasPrefix(etag, `"`) || len(etag) < 10 {
		t.Fatalf("missing strong ETag: %q", etag)
	}
	if cc := w.Header().Get("Cache-Control"); cc != "no-cache" {
		t.Errorf("script Cache-Control %q", cc)
	}
	if w.Header().Get("Last-Modified") != "" {
		t.Error("Last-Modified must be omitted when the build time is unknown, not invented")
	}
	// Revalidation answers 304 with no body.
	w2 := siteReq(r, "GET", "/static/lib/api.js", map[string]string{"If-None-Match": etag})
	if w2.Code != http.StatusNotModified || w2.Body.Len() != 0 {
		t.Fatalf("revalidation: %d (%d bytes)", w2.Code, w2.Body.Len())
	}
	// The ETag is stable across requests and changes with content.
	if siteReq(r, "GET", "/static/lib/api.js", nil).Header().Get("ETag") != etag {
		t.Error("ETag changed between requests")
	}
	if siteReq(r, "GET", "/static/styles.css", nil).Header().Get("ETag") == etag {
		t.Error("two different files share an ETag")
	}
	if cc := siteReq(r, "GET", "/static/videos/zscore.mp4", nil).Header().Get("Cache-Control"); !strings.Contains(cc, "max-age=604800") {
		t.Errorf("video Cache-Control %q", cc)
	}
	// Pages revalidate too.
	pw := siteReq(r, "GET", "/composite", nil)
	if pw.Header().Get("Cache-Control") != "no-cache" || pw.Header().Get("ETag") == "" {
		t.Errorf("page caching headers: %v", pw.Header())
	}
	if w := siteReq(r, "GET", "/composite", map[string]string{"If-None-Match": pw.Header().Get("ETag")}); w.Code != http.StatusNotModified {
		t.Errorf("page revalidation: %d", w.Code)
	}
	// Path tricks stay inside the file set.
	if w := siteReq(r, "GET", "/static/../index.html", nil); w.Code == 200 && strings.Contains(w.Body.String(), "home") && w.Header().Get("Content-Type") != "text/html; charset=utf-8" {
		t.Errorf("traversal served something odd")
	}

	// A known build time is sent as Last-Modified.
	gin.SetMode(gin.TestMode)
	r2 := gin.New()
	bt := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	if err := RegisterSite(r2, siteFS(), SiteOptions{LastModified: bt}); err != nil {
		t.Fatal(err)
	}
	if lm := siteReq(r2, "GET", "/static/styles.css", nil).Header().Get("Last-Modified"); lm != bt.Format(http.TimeFormat) {
		t.Errorf("Last-Modified %q", lm)
	}
}

func TestRootFiles(t *testing.T) {
	r := newSiteRouter(t, siteFS())
	w := siteReq(r, "GET", "/robots.txt", nil)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "Sitemap:") || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") {
		t.Fatalf("/robots.txt: %d %q", w.Code, w.Header().Get("Content-Type"))
	}
	if w := siteReq(r, "GET", "/sitemap.xml", nil); w.Code != http.StatusNotFound {
		t.Fatalf("a missing root file must 404: %d", w.Code)
	}
}

// cspFixtureHash is the CSP source for one script text, computed here from
// the literal text, independently of the code under test.
func cspFixtureHash(text string) string {
	sum := sha256.Sum256([]byte(text))
	return "'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) + "'"
}

// scriptSrc returns the script-src directive of a policy.
func scriptSrc(policy string) string {
	for _, d := range strings.Split(policy, ";") {
		d = strings.TrimSpace(d)
		if strings.HasPrefix(d, "script-src ") {
			return d
		}
	}
	return ""
}

const (
	cspScriptA = "\n(function(r){r.classList.add('js');})(document.documentElement);\n"
	cspScriptB = "window.__x = 1 < 2 && 'a&amp;b';"
	cspJSONLD  = `{"@context":"https://schema.org","@type":"WebSite"}`
	// The evidence.html trap: a comment whose text holds a literal <script>.
	cspFixtureAlpine = "<!doctype html><html lang=\"en\"><head><title>Alpine page</title>\n" +
		"<!-- Language toggle: replaces the twin files; a <script> tag here is only words -->\n" +
		"<script>" + cspScriptA + "</script>\n" +
		"<script src=\"/static/nav.js\" defer></script>\n" +
		"<script type=\"application/ld+json\">" + cspJSONLD + "</script>\n" +
		"<script type=\"module\">" + cspScriptB + "</script>\n" +
		"</head><body><div x-data=\"{open:false}\">hi</div></body></html>"
	cspFixturePlain = "<!doctype html><html lang=\"en\"><head><title>Privacy</title>\n" +
		"<script>\r\nvar a = 1;\r\n</script></head><body><p>No Alpine; x-data=\"text\" in prose is not an attribute.</p></body></html>"
	cspFixture404 = "<!doctype html><html lang=\"en\"><head><title>Not found</title>" +
		"<script>var nf = 404;</script></head><body>missing page</body></html>"
)

func TestPageCSP(t *testing.T) {
	fsys := siteFS()
	fsys["composites.html"] = &fstest.MapFile{Data: []byte(cspFixtureAlpine)}
	fsys["privacy.html"] = &fstest.MapFile{Data: []byte(cspFixturePlain)}
	fsys["404.html"] = &fstest.MapFile{Data: []byte(cspFixture404)}
	r := newSiteRouter(t, fsys)

	for _, p := range []string{"/composite", "/es/composite"} {
		w := siteReq(r, "GET", p, nil)
		pol := w.Header().Get("Content-Security-Policy")
		ss := scriptSrc(pol)
		for _, want := range []string{"'self'", cspFixtureHash(cspScriptA), cspFixtureHash(cspScriptB), "'unsafe-eval'", "https://static.cloudflareinsights.com"} {
			if !strings.Contains(ss, want) {
				t.Errorf("%s: script-src lacks %s\n%s", p, want, ss)
			}
		}
		if strings.Contains(ss, cspFixtureHash(cspJSONLD)) {
			t.Errorf("%s: the JSON-LD block must not be hashed", p)
		}
		if strings.Contains(ss, "'unsafe-inline'") {
			t.Errorf("%s: script-src keeps 'unsafe-inline': %s", p, ss)
		}
		if n := strings.Count(ss, "'sha256-"); n != 2 {
			t.Errorf("%s: %d hashes, want 2 (the comment's <script> must not be read as a script): %s", p, n, ss)
		}
		if !strings.HasSuffix(pol, cspOtherDirectives) || !strings.Contains(pol, "style-src 'self' 'unsafe-inline'") {
			t.Errorf("%s: other directives changed: %s", p, pol)
		}
	}

	// No x-data attribute: no 'unsafe-eval'. CRLF is hashed as LF.
	w := siteReq(r, "GET", "/privacy", nil)
	ss := scriptSrc(w.Header().Get("Content-Security-Policy"))
	if strings.Contains(ss, "'unsafe-eval'") {
		t.Errorf("/privacy has no Alpine but allows eval: %s", ss)
	}
	if !strings.Contains(ss, cspFixtureHash("\nvar a = 1;\n")) {
		t.Errorf("/privacy: CRLF script text must be hashed with LF line ends: %s", ss)
	}

	// The 404 page carries its own hash list.
	for _, p := range []string{"/nope", "/es/nope"} {
		w = siteReq(r, "GET", p, nil)
		ss = scriptSrc(w.Header().Get("Content-Security-Policy"))
		if w.Code != http.StatusNotFound || !strings.Contains(ss, cspFixtureHash("var nf = 404;")) || strings.Contains(ss, "'unsafe-eval'") {
			t.Errorf("%s: %d %s", p, w.Code, ss)
		}
	}

	// Non-page responses keep the fallback, now without 'unsafe-inline'.
	for _, p := range []string{"/static/styles.css", "/v1/policy/ping", "/robots.txt"} {
		w = siteReq(r, "GET", p, nil)
		if got := w.Header().Get("Content-Security-Policy"); got != ContentSecurityPolicy {
			t.Errorf("%s: CSP %q, want the fallback", p, got)
		}
	}
	if strings.Contains(scriptSrc(ContentSecurityPolicy), "'unsafe-inline'") {
		t.Errorf("fallback script-src keeps 'unsafe-inline': %s", ContentSecurityPolicy)
	}
}

// Comment, CDATA-looking text and attribute order must not change what is
// hashed: the scan matches an HTML parser.
func TestInlineScriptHashesParserShape(t *testing.T) {
	page := "<html><head><!-- <script>not code</script> --><script>a()</script>" +
		"<script type=\"text/javascript\" nonce=\"x\">b()</script>" +
		"<script type=\"application/json\">{}</script><script type=\"TEXT/JAVASCRIPT\">c()</script>" +
		"<script>a()</script><script></script></head><body></body></html>"
	got, alpine := inlineScriptHashes([]byte(page))
	want := []string{}
	for _, s := range []string{"a()", "b()", "c()", ""} {
		h := cspFixtureHash(s)
		want = append(want, h[1:len(h)-1])
	}
	sort.Strings(want)
	if strings.Join(got, " ") != strings.Join(want, " ") || alpine {
		t.Errorf("hashes\n got %v\nwant %v (alpine %v)", got, want, alpine)
	}
}

// <script /> is a start tag to a browser (the slash is ignored), and every
// JavaScript MIME type runs; both must be hashed.
func TestInlineScriptHashesSelfCloseAndMIME(t *testing.T) {
	page := "<html><head><script />a()</script>" +
		"<script type=\"text/ecmascript\">b()</script>" +
		"<script type=\"application/x-javascript\">c()</script>" +
		"<script type=\"text/jscript\">d()</script>" +
		"<script type=\"application/ld+json\">{}</script>" +
		"<script src=\"/x.js\" /></head><body></body></html>"
	got, _ := inlineScriptHashes([]byte(page))
	want := []string{}
	for _, s := range []string{"a()", "b()", "c()", "d()"} {
		h := cspFixtureHash(s)
		want = append(want, h[1:len(h)-1])
	}
	sort.Strings(want)
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("hashes\n got %v\nwant %v", got, want)
	}
}

func TestSecurityHeadersExact(t *testing.T) {
	r := newSiteRouter(t, siteFS())
	for _, p := range []string{"/composite", "/static/styles.css", "/v1/policy/ping", "/nope"} {
		w := siteReq(r, "GET", p, nil)
		if got := w.Header().Get("Cross-Origin-Opener-Policy"); got != "same-origin" {
			t.Errorf("%s: Cross-Origin-Opener-Policy %q", p, got)
		}
		if !strings.Contains(w.Header().Get("Permissions-Policy"), "camera=()") {
			t.Errorf("%s: Permissions-Policy %q", p, w.Header().Get("Permissions-Policy"))
		}
		if w.Header().Get("Referrer-Policy") != "" {
			t.Errorf("%s: Referrer-Policy is the edge's to send", p)
		}
	}
	want := "default-src 'self'; script-src 'self' 'unsafe-eval' https://static.cloudflareinsights.com; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; connect-src 'self' https://cloudflareinsights.com; media-src 'self'; worker-src 'self'; object-src 'none'; base-uri 'self'; form-action 'self'; frame-ancestors 'none'"
	if got := siteReq(r, "GET", "/static/styles.css", nil).Header().Get("Content-Security-Policy"); got != want {
		t.Errorf("fallback CSP\n got %q\nwant %q", got, want)
	}
}

func TestCORS(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(CORS(CORSConfig{AllowOrigins: []string{"https://policydatainfrastructure.com", "http://localhost:*"}}))
	r.GET("/v1/policy/geographies", func(c *gin.Context) { c.String(200, "ok") })
	r.POST("/v1/policy/composite", func(c *gin.Context) { c.String(200, "ok") })

	// Any origin may read.
	w := siteReq(r, "GET", "/v1/policy/geographies", map[string]string{"Origin": "https://madisonequitydata.org"})
	if w.Header().Get("Access-Control-Allow-Origin") != "*" || w.Header().Get("Access-Control-Allow-Credentials") != "" {
		t.Errorf("GET from another site: %v", w.Header())
	}
	w = siteReq(r, "OPTIONS", "/v1/policy/geographies", map[string]string{"Origin": "https://madisonequitydata.org", "Access-Control-Request-Method": "GET"})
	if w.Code != http.StatusNoContent || w.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Errorf("GET preflight: %d %v", w.Code, w.Header())
	}
	// POST keeps the allowlist.
	w = siteReq(r, "POST", "/v1/policy/composite", map[string]string{"Origin": "https://madisonequitydata.org"})
	if w.Code != http.StatusForbidden {
		t.Errorf("POST from an unlisted origin: %d", w.Code)
	}
	w = siteReq(r, "OPTIONS", "/v1/policy/composite", map[string]string{"Origin": "https://evil.example", "Access-Control-Request-Method": "POST"})
	if w.Code != http.StatusForbidden {
		t.Errorf("POST preflight from an unlisted origin: %d", w.Code)
	}
	w = siteReq(r, "POST", "/v1/policy/composite", map[string]string{"Origin": "https://policydatainfrastructure.com"})
	if w.Code != 200 || w.Header().Get("Access-Control-Allow-Origin") != "https://policydatainfrastructure.com" {
		t.Errorf("POST from the site: %d %v", w.Code, w.Header())
	}
	// Wildcard entries now match (they never did before).
	w = siteReq(r, "POST", "/v1/policy/composite", map[string]string{"Origin": "http://localhost:8351"})
	if w.Code != 200 {
		t.Errorf("POST from localhost:8351: %d", w.Code)
	}
}

// gin keeps a separate tree per method; /es next to /es/*page must not panic
// and both must answer HEAD.
func TestEsRouteRegistrationDoesNotConflict(t *testing.T) {
	defer func() {
		if p := recover(); p != nil {
			t.Fatalf("route registration panicked: %v", p)
		}
	}()
	r := newSiteRouter(t, siteFS())
	for _, p := range []string{"/es", "/es/"} {
		if w := siteReq(r, "HEAD", p, nil); w.Code != 200 {
			t.Errorf("HEAD %s = %d", p, w.Code)
		}
	}
}

// ── County heads and the generated sitemap (wave 2, items 02 and 03) ────────

// The county page's section-8 head block, as county.html writes it.
const fixtureCounty = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<script>(function(d){var r=d.documentElement;r.classList.add('js');})(document);</script>
<title>County Profile | PDI</title>
<meta name="description" content="A Wisconsin county profile.">
<meta name="pdi:title-es" content="Perfil del condado | PDI">
<meta name="pdi:description-es" content="Perfil de un condado de Wisconsin.">
<link rel="canonical" href="https://policydatainfrastructure.com/county">
<link rel="alternate" hreflang="en" href="https://policydatainfrastructure.com/county">
<link rel="alternate" hreflang="es" href="https://policydatainfrastructure.com/es/county">
<link rel="alternate" hreflang="x-default" href="https://policydatainfrastructure.com/county">
<meta property="og:url" content="https://policydatainfrastructure.com/county">
<meta property="og:title" content="County Profile | PDI">
<meta property="og:description" content="A Wisconsin county profile.">
<meta name="twitter:title" content="County Profile | PDI">
</head>
<body x-data="{}"><h1>County</h1></body>
</html>`

func countyRouter(t *testing.T, counties map[string]CountyInfo, lm time.Time) (*gin.Engine, fstest.MapFS) {
	t.Helper()
	fsys := siteFS()
	fsys["county.html"] = &fstest.MapFile{Data: []byte(fixtureCounty)}
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(SecurityHeaders())
	if err := RegisterSite(r, fsys, SiteOptions{Counties: counties, LastModified: lm}); err != nil {
		t.Fatal(err)
	}
	return r, fsys
}

var stubCounties = map[string]CountyInfo{
	"55025": {Name: "Dane County", Population: 572674},
	"55001": {Name: "Adams County"},
}

func TestCountyHead(t *testing.T) {
	r, _ := countyRouter(t, stubCounties, time.Time{})
	en := siteReq(r, "GET", "/county?geoid=55025", nil)
	body := en.Body.String()
	for _, want := range []string{
		`<title>Dane County, Wisconsin | PDI</title>`,
		`<meta property="og:title" content="Dane County, Wisconsin | PDI">`,
		`<meta name="twitter:title" content="Dane County, Wisconsin | PDI">`,
		`<meta name="description" content="Poverty, income, housing cost burden, health and food access measures for Dane County, Wisconsin, each with its rank among Wisconsin&#39;s 72 counties. Population 572,674.">`,
		`<meta name="pdi:title-es" content="Condado de Dane, Wisconsin | PDI">`,
		`<meta name="pdi:description-es" content="Medidas de pobreza, ingreso, carga del costo de vivienda, salud y acceso a alimentos del condado de Dane, Wisconsin, cada una con su puesto entre los 72 condados de Wisconsin. Población: 572,674.">`,
		`<link rel="canonical" href="https://policydatainfrastructure.com/county?geoid=55025">`,
		`<meta property="og:url" content="https://policydatainfrastructure.com/county?geoid=55025">`,
		`<link rel="alternate" hreflang="en" href="https://policydatainfrastructure.com/county?geoid=55025">`,
		`<link rel="alternate" hreflang="es" href="https://policydatainfrastructure.com/es/county?geoid=55025">`,
		`<link rel="alternate" hreflang="x-default" href="https://policydatainfrastructure.com/county?geoid=55025">`,
		`<script type="application/ld+json">{"@context":"https://schema.org","@type":"AdministrativeArea","name":"Dane County","identifier":"55025","url":"https://policydatainfrastructure.com/county?geoid=55025","containedInPlace":{"@type":"State","name":"Wisconsin"}}</script>`,
		`lang="en"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("English county head lacks %s", want)
		}
	}
	if strings.Count(body, "application/ld+json") != 1 {
		t.Errorf("want one JSON-LD block")
	}

	es := siteReq(r, "GET", "/es/county?geoid=55025", nil).Body.String()
	for _, want := range []string{
		`lang="es"`,
		`<title>Condado de Dane, Wisconsin | PDI</title>`,
		`<meta property="og:title" content="Condado de Dane, Wisconsin | PDI">`,
		`<meta name="description" content="Medidas de pobreza, ingreso, carga del costo de vivienda, salud y acceso a alimentos del condado de Dane, Wisconsin, cada una con su puesto entre los 72 condados de Wisconsin. Población: 572,674.">`,
		`<meta name="pdi:title-es" content="Condado de Dane, Wisconsin | PDI">`,
		`<link rel="canonical" href="https://policydatainfrastructure.com/es/county?geoid=55025">`,
		`<meta property="og:url" content="https://policydatainfrastructure.com/es/county?geoid=55025">`,
		`<link rel="alternate" hreflang="en" href="https://policydatainfrastructure.com/county?geoid=55025">`,
		`<link rel="alternate" hreflang="es" href="https://policydatainfrastructure.com/es/county?geoid=55025">`,
		`"url":"https://policydatainfrastructure.com/es/county?geoid=55025"`,
	} {
		if !strings.Contains(es, want) {
			t.Errorf("Spanish county head lacks %s", want)
		}
	}

	// Population unknown: no population sentence.
	ad := siteReq(r, "GET", "/county?geoid=55001", nil).Body.String()
	if !strings.Contains(ad, "Wisconsin&#39;s 72 counties.\">") || strings.Contains(ad, "Population") || strings.Contains(ad, "population") {
		t.Errorf("Adams County head with unknown population is wrong")
	}

	// Other query parameters are dropped from the canonical.
	tab := siteReq(r, "GET", "/county?geoid=55025&tab=Housing", nil)
	if tab.Body.String() != body || tab.Header().Get("ETag") != en.Header().Get("ETag") {
		t.Errorf("?tab= must serve the same variant")
	}

	// The variant's CSP is the base page's (JSON-LD is not hashed).
	base := siteReq(r, "GET", "/county", nil)
	if en.Header().Get("Content-Security-Policy") != base.Header().Get("Content-Security-Policy") || base.Header().Get("Content-Security-Policy") == "" {
		t.Errorf("variant CSP differs from the base page's")
	}
	if en.Header().Get("ETag") == base.Header().Get("ETag") || en.Header().Get("Cache-Control") != "no-cache" {
		t.Errorf("variant needs its own ETag and no-cache")
	}
	if w := siteReq(r, "GET", "/county?geoid=55025", map[string]string{"If-None-Match": en.Header().Get("ETag")}); w.Code != http.StatusNotModified {
		t.Errorf("variant revalidation: %d", w.Code)
	}

	// Not in the table, a tract, malformed or injected: the generic head,
	// byte for byte.
	for _, p := range []string{"/county", "/county?geoid=55079", "/county?geoid=55025000100", "/county?geoid=%3Cscript%3E", "/county?geoid=5502"} {
		if got := siteReq(r, "GET", p, nil).Body.String(); got != fixtureCounty {
			t.Errorf("%s: want the original page byte for byte", p)
		}
	}
	esBase := string(SpanishHead([]byte(fixtureCounty), "county"))
	if got := siteReq(r, "GET", "/es/county?geoid=55079", nil).Body.String(); got != esBase {
		t.Errorf("/es/county with an unknown geoid must keep the generic Spanish head")
	}
}

func TestCountyHeadEscapes(t *testing.T) {
	r, _ := countyRouter(t, map[string]CountyInfo{"55025": {Name: `Da<n>e & "Co" County`}}, time.Time{})
	body := siteReq(r, "GET", "/county?geoid=55025", nil).Body.String()
	head := body[:strings.Index(body, "</head>")]
	for _, bad := range []string{`Da<n>e`, `& "Co"`} {
		if strings.Contains(head, bad) {
			t.Errorf("unescaped name in head: %s\n%s", bad, head)
		}
	}
	for _, want := range []string{
		`<title>Da&lt;n&gt;e &amp; &#34;Co&#34; County, Wisconsin | PDI</title>`,
		`content="Da&lt;n&gt;e &amp; &#34;Co&#34; County, Wisconsin | PDI"`,
		"\"name\":\"Da\\u003cn\\u003ee \\u0026 \\\"Co\\\" County\"",
	} {
		if !strings.Contains(head, want) {
			t.Errorf("escaped head lacks %s\n%s", want, head)
		}
	}
}

func TestCountyHeadNilTable(t *testing.T) {
	r, _ := countyRouter(t, nil, time.Time{})
	if got := siteReq(r, "GET", "/county?geoid=55025", nil).Body.String(); got != fixtureCounty {
		t.Errorf("nil table must serve the original bytes")
	}
	// No table: the static sitemap (absent from this FS) is not invented.
	if w := siteReq(r, "GET", "/sitemap.xml", nil); w.Code != http.StatusNotFound {
		t.Errorf("sitemap without a table and without the file: %d", w.Code)
	}
}

func TestGeneratedSitemap(t *testing.T) {
	type xurl struct {
		Loc   string `xml:"loc"`
		Links []struct {
			Hreflang string `xml:"hreflang,attr"`
			Href     string `xml:"href,attr"`
		} `xml:"link"`
		Lastmod string `xml:"lastmod"`
	}
	type urlset struct {
		URLs []xurl `xml:"url"`
	}
	allPages := func() fstest.MapFS {
		fsys := siteFS()
		fsys["sitemap.xml"] = &fstest.MapFile{Data: []byte("<static/>")}
		for _, p := range SitePages {
			if _, ok := fsys[p.File]; !ok {
				fsys[p.File] = &fstest.MapFile{Data: []byte("<html><head><title>x</title></head><body></body></html>")}
			}
		}
		fsys["county.html"] = &fstest.MapFile{Data: []byte(fixtureCounty)}
		return fsys
	}
	for _, lm := range []time.Time{{}, time.Date(2026, 11, 30, 18, 0, 0, 0, time.UTC)} {
		gin.SetMode(gin.TestMode)
		r := gin.New()
		if err := RegisterSite(r, allPages(), SiteOptions{Counties: stubCounties, LastModified: lm}); err != nil {
			t.Fatal(err)
		}
		w := siteReq(r, "GET", "/sitemap.xml", nil)
		if w.Code != 200 || w.Header().Get("Content-Type") != "application/xml; charset=utf-8" || w.Header().Get("ETag") == "" {
			t.Fatalf("sitemap: %d %v", w.Code, w.Header())
		}
		var u urlset
		if err := xml.Unmarshal(w.Body.Bytes(), &u); err != nil {
			t.Fatalf("sitemap does not parse: %v", err)
		}
		if len(u.URLs) != 26+4 {
			t.Errorf("%d urls, want 30", len(u.URLs))
		}
		locs := map[string]xurl{}
		for _, x := range u.URLs {
			locs[x.Loc] = x
			if len(x.Links) != 3 {
				t.Errorf("%s: %d alternates", x.Loc, len(x.Links))
			}
			if lm.IsZero() && x.Lastmod != "" || !lm.IsZero() && x.Lastmod != "2026-11-30" {
				t.Errorf("%s: lastmod %q with LastModified %v", x.Loc, x.Lastmod, lm)
			}
		}
		// The county locs equal the canonicals the county pages write.
		for _, p := range []string{"/county?geoid=55025", "/es/county?geoid=55025", "/county?geoid=55001"} {
			body := siteReq(r, "GET", p, nil).Body.String()
			canon := SiteOrigin + p
			if !strings.Contains(body, `<link rel="canonical" href="`+canon+`">`) {
				t.Errorf("%s does not write canonical %s", p, canon)
			}
			x, ok := locs[canon]
			if !ok {
				t.Errorf("sitemap lacks %s", canon)
				continue
			}
			for _, l := range x.Links {
				want := map[string]string{"en": SiteOrigin + "/county?geoid=" + p[len(p)-5:], "x-default": SiteOrigin + "/county?geoid=" + p[len(p)-5:], "es": SiteOrigin + "/es/county?geoid=" + p[len(p)-5:]}[l.Hreflang]
				if l.Href != want {
					t.Errorf("%s alternate %s = %s, want %s", canon, l.Hreflang, l.Href, want)
				}
			}
		}
		if _, ok := locs[SiteOrigin+"/es/"]; !ok {
			t.Errorf("sitemap lacks the Spanish home")
		}
	}
}
