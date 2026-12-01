package gateway

import (
	"net/http"
	"net/http/httptest"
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

func TestSecurityHeadersExact(t *testing.T) {
	r := newSiteRouter(t, siteFS())
	w := siteReq(r, "GET", "/composite", nil)
	want := "default-src 'self'; script-src 'self' 'unsafe-inline' 'unsafe-eval' https://static.cloudflareinsights.com; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; connect-src 'self' https://cloudflareinsights.com; media-src 'self'; worker-src 'self'; object-src 'none'; base-uri 'self'; form-action 'self'; frame-ancestors 'none'"
	if got := w.Header().Get("Content-Security-Policy"); got != want {
		t.Errorf("CSP\n got %q\nwant %q", got, want)
	}
	if !strings.Contains(w.Header().Get("Permissions-Policy"), "camera=()") {
		t.Errorf("Permissions-Policy %q", w.Header().Get("Permissions-Policy"))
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
