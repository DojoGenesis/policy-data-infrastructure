package gateway

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"html"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	xhtml "golang.org/x/net/html"
)

// ── The public site: pages, Spanish URLs, static files, 404 ────────────────
//
// RegisterSite mounts everything that is not the JSON API, from an fs.FS
// (the embedded frontend in production, an fstest.MapFS in tests, so tests
// never depend on pages other tracks are editing). Every page and file is
// read and hashed once at startup.

// SiteOrigin is the canonical origin written into Spanish canonical URLs.
const SiteOrigin = "https://policydatainfrastructure.com"

// SitePage maps a route (without leading slash; "" is the home page) to the
// file that serves it.
type SitePage struct {
	Route string
	File  string
}

// SitePages is the one page table. /es/<route> serves the same file with a
// Spanish head. A route whose file is missing is skipped (contract 9: no
// track waits on another), so privacy, accessibility and data appear when
// their files land.
var SitePages = []SitePage{
	{"", "index.html"},
	{"county", "county.html"},
	{"compare", "compare.html"},
	{"evidence", "evidence.html"},
	{"candidates", "candidates.html"},
	{"map", "map.html"},
	{"narrative", "narrative.html"},
	{"about", "about.html"},
	{"composite", "composites.html"},
	{"chat", "chat.html"},
	{"privacy", "privacy.html"},
	{"accessibility", "accessibility.html"},
	{"data", "data.html"},
}

// siteRedirects are permanent moves (contract 5). The /es twins are handled
// inside the /es handler.
var siteRedirects = map[string]string{
	"explorer":   "",
	"composites": "composite",
}

// rootFiles are served at the site root when present in the frontend.
var rootFiles = []string{"llms.txt", "robots.txt", "sitemap.xml", "favicon.ico", "sw.js", "manifest.json"}

// SiteOptions configures RegisterSite.
type SiteOptions struct {
	// LastModified is sent as Last-Modified on static files when non-zero
	// (the build time). Leave zero when the build time is unknown: a made-up
	// date is worse than none, and the ETag is enough to revalidate.
	LastModified time.Time

	// Counties maps an exact 5-digit county GEOID to its name and
	// population, read once at startup. When non-nil, /county?geoid=G and
	// /es/county?geoid=G for a G in the map get a head written for that
	// county (seams S8, S15), and /sitemap.xml is generated with every
	// county page. Nil keeps the generic county head and the static sitemap.
	Counties map[string]CountyInfo
}

// CountyInfo is what the county head needs about one county.
type CountyInfo struct {
	Name       string // the API name, e.g. "Dane County"
	Population int64  // 0 = unknown
}

// servedFile is one precomputed response body.
type servedFile struct {
	body  []byte // nil for files streamed from fsys
	path  string // path in fsys when body is nil
	etag  string
	ctype string
	cache string
	csp   string // per-page Content-Security-Policy; "" keeps the fallback
}

// site holds everything RegisterSite computed at startup.
type site struct {
	fsys       fs.FS
	opts       SiteOptions
	pagesEN    map[string]*servedFile // route -> page
	pagesES    map[string]*servedFile
	static     map[string]*servedFile // fsys path -> file
	pagesENRaw map[string][]byte      // route -> the page file as read
	notFound   map[bool]*servedFile   // spanish? -> 404 page (nil when no 404.html)
	counties   sync.Map               // "G|en" or "G|es" -> *servedFile, built on first use
}

func strongETag(b []byte) string {
	sum := sha256.Sum256(b)
	return `"` + hex.EncodeToString(sum[:12]) + `"`
}

// cacheControlFor picks the cache policy by extension. Pages, scripts,
// styles and data files revalidate on every use ("no-cache": a cheap 304
// against the ETag), so a deploy never pairs new HTML with a day-old script.
// Images, video and fonts rarely change and are cached for a week; the map
// geometry for a day.
func cacheControlFor(name string) string {
	switch strings.ToLower(path.Ext(name)) {
	case ".png", ".jpg", ".jpeg", ".gif", ".webp", ".avif", ".svg", ".ico", ".mp4", ".webm", ".woff", ".woff2", ".ttf", ".otf":
		return "public, max-age=604800"
	case ".geojson":
		return "public, max-age=86400"
	}
	return "no-cache"
}

func contentTypeFor(name string) string {
	switch strings.ToLower(path.Ext(name)) {
	case ".html":
		return "text/html; charset=utf-8"
	case ".js", ".mjs":
		return "application/javascript; charset=utf-8"
	case ".css":
		return "text/css; charset=utf-8"
	case ".json":
		if path.Base(name) == "manifest.json" {
			return "application/manifest+json; charset=utf-8"
		}
		return "application/json; charset=utf-8"
	case ".geojson":
		return "application/geo+json"
	case ".txt", ".md", ".csv":
		return "text/plain; charset=utf-8"
	case ".xml":
		return "application/xml; charset=utf-8"
	case ".svg":
		return "image/svg+xml"
	case ".ico":
		return "image/x-icon"
	case ".mp4":
		return "video/mp4"
	}
	if t := mime.TypeByExtension(path.Ext(name)); t != "" {
		return t
	}
	return "application/octet-stream"
}

func pageFile(body []byte) *servedFile {
	return &servedFile{body: body, etag: strongETag(body), ctype: "text/html; charset=utf-8", cache: "no-cache", csp: PageCSP(body)}
}

// ── Per-page Content-Security-Policy (wave 2, seam S9) ──────────────────────

// PageCSP computes a page's policy from its own bytes: script-src allows
// 'self', the sha256 of every inline script that runs, Cloudflare's beacon
// host and, only when some element carries an x-data attribute (Alpine.js
// evaluates attribute expressions), 'unsafe-eval'. The page is read with a
// tokenizer, the way a browser parses it: comments are skipped (a comment
// whose text contains "<script>" is not a script), and each script
// element's raw text is hashed as written, with CRLF and lone CR turned
// into LF, as the CSP spec does before hashing. Scripts with a src are
// covered by 'self'; data blocks (application/ld+json and any other
// non-JavaScript type) never run and are not hashed. The other directives
// are those of ContentSecurityPolicy.
func PageCSP(page []byte) string {
	hashes, alpine := inlineScriptHashes(page)
	var b strings.Builder
	b.WriteString("default-src 'self'; script-src 'self'")
	for _, h := range hashes {
		b.WriteString(" '")
		b.WriteString(h)
		b.WriteByte('\'')
	}
	if alpine {
		b.WriteString(" 'unsafe-eval'")
	}
	b.WriteString(" https://static.cloudflareinsights.com; ")
	b.WriteString(cspOtherDirectives)
	return b.String()
}

// runnableScriptType reports whether a <script type=...> value is executed
// by the browser as classic or module JavaScript.
func runnableScriptType(t string) bool {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "", "module",
		"text/javascript", "application/javascript", "application/ecmascript",
		"application/x-ecmascript", "application/x-javascript", "text/ecmascript",
		"text/javascript1.0", "text/javascript1.1", "text/javascript1.2",
		"text/javascript1.3", "text/javascript1.4", "text/javascript1.5",
		"text/jscript", "text/livescript", "text/x-ecmascript", "text/x-javascript":
		return true
	}
	return false
}

// inlineScriptHashes returns the sorted, de-duplicated "sha256-..." sources
// for the inline scripts of page, and whether any start tag has x-data.
func inlineScriptHashes(page []byte) ([]string, bool) {
	z := xhtml.NewTokenizer(bytes.NewReader(page))
	seen := map[string]bool{}
	var hashes []string
	alpine := false
	add := func(text []byte) {
		norm := strings.ReplaceAll(string(text), "\r\n", "\n")
		norm = strings.ReplaceAll(norm, "\r", "\n")
		sum := sha256.Sum256([]byte(norm))
		h := "sha256-" + base64.StdEncoding.EncodeToString(sum[:])
		if !seen[h] {
			seen[h] = true
			hashes = append(hashes, h)
		}
	}
	inScript := false // inside a script element that runs and has no src
	var text []byte
	for {
		tt := z.Next()
		switch tt {
		case xhtml.ErrorToken:
			if inScript { // unterminated script at end of file
				add(text)
			}
			sort.Strings(hashes)
			return hashes, alpine
		case xhtml.StartTagToken, xhtml.SelfClosingTagToken:
			tok := z.Token()
			for _, a := range tok.Attr {
				if strings.EqualFold(a.Key, "x-data") {
					alpine = true
				}
			}
			if tok.Data == "script" {
				hasSrc := false
				for _, a := range tok.Attr {
					if strings.EqualFold(a.Key, "src") {
						hasSrc = true
					}
				}
				inScript = !hasSrc && runnableScriptType(attr(tok, "type"))
				text = text[:0]
			}
		case xhtml.TextToken:
			if inScript {
				// Raw bytes, not the unescaped text: script data is never
				// entity-decoded by a browser.
				text = append(text, z.Raw()...)
			}
		case xhtml.EndTagToken:
			name, _ := z.TagName()
			if string(name) == "script" && inScript {
				add(text)
				inScript = false
			}
		}
	}
}

// RegisterSite mounts pages, /es pages, redirects, root files, /static and
// the 404 handler on r. It returns an error only if fsys cannot be walked.
func RegisterSite(r *gin.Engine, fsys fs.FS, opts SiteOptions) error {
	s := &site{
		fsys:       fsys,
		opts:       opts,
		pagesEN:    map[string]*servedFile{},
		pagesES:    map[string]*servedFile{},
		pagesENRaw: map[string][]byte{},
		static:     map[string]*servedFile{},
		notFound:   map[bool]*servedFile{},
	}

	for _, p := range SitePages {
		b, err := fs.ReadFile(fsys, p.File)
		if err != nil {
			continue // file not created yet; skip the route
		}
		s.pagesENRaw[p.Route] = b
		s.pagesEN[p.Route] = pageFile(b)
		s.pagesES[p.Route] = pageFile(SpanishHead(b, p.Route))
	}
	if b, err := fs.ReadFile(fsys, "404.html"); err == nil {
		s.notFound[false] = pageFile(b)
		s.notFound[true] = pageFile(SpanishHead(b, ""))
	}

	// Hash every regular file once. Directories are never in the map, so
	// /static/<dir>/ is a 404 and nothing lists a folder.
	err := fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		f, err := fsys.Open(p)
		if err != nil {
			return err
		}
		h := sha256.New()
		_, cerr := io.Copy(h, f)
		f.Close()
		if cerr != nil {
			return cerr
		}
		sum := h.Sum(nil)
		s.static[p] = &servedFile{
			path:  p,
			etag:  `"` + hex.EncodeToString(sum[:12]) + `"`,
			ctype: contentTypeFor(p),
			cache: cacheControlFor(p),
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("site: walk frontend: %w", err)
	}

	// English pages.
	for route, f := range s.pagesEN {
		f := f
		if route == "county" {
			GetHead(r, "/county", func(c *gin.Context) { s.serveCounty(c, false, f) })
			continue
		}
		GetHead(r, "/"+route, func(c *gin.Context) { s.serveBytes(c, f) })
	}
	for from, to := range siteRedirects {
		to := to
		GetHead(r, "/"+from, func(c *gin.Context) { redirectKeepQuery(c, "/"+to) })
	}

	// Spanish pages: one handler for /es and /es/*page, driven by the same
	// table. Only routes in the table are served; /es/404, /es/static/x and
	// anything else get the 404 page with status 404.
	es := func(c *gin.Context) {
		route := strings.Trim(c.Param("page"), "/")
		if to, ok := siteRedirects[route]; ok {
			target := "/es/" + to
			redirectKeepQuery(c, target)
			return
		}
		if f, ok := s.pagesES[route]; ok {
			if route == "county" {
				s.serveCounty(c, true, f)
				return
			}
			s.serveBytes(c, f)
			return
		}
		s.serveNotFound(c)
	}
	GetHead(r, "/es", es)
	GetHead(r, "/es/*page", es)

	// Root files. With a county table the sitemap is generated (it lists
	// every county page); without one the static file is served as before.
	genSitemap := len(opts.Counties) > 0
	if genSitemap {
		f := &servedFile{ctype: "application/xml; charset=utf-8", cache: "no-cache"}
		f.body = s.sitemap()
		f.etag = strongETag(f.body)
		GetHead(r, "/sitemap.xml", func(c *gin.Context) { s.serveBytes(c, f) })
	}
	for _, name := range rootFiles {
		if name == "sitemap.xml" && genSitemap {
			continue
		}
		if f, ok := s.static[name]; ok {
			f := f
			GetHead(r, "/"+name, func(c *gin.Context) { s.serveStatic(c, f) })
		}
	}

	// /static/<path>: files only. The page files and 404.html are served
	// at their routes (with the Spanish head on /es/), never as raw copies
	// here: /static/index.html was a second, canonical-less English home
	// and /static/404.html a 404 page with status 200.
	pageFiles := map[string]bool{"404.html": true}
	for _, pg := range SitePages {
		pageFiles[pg.File] = true
	}
	GetHead(r, "/static/*filepath", func(c *gin.Context) {
		p := strings.TrimPrefix(path.Clean("/"+c.Param("filepath")), "/")
		f, ok := s.static[p]
		if !ok || pageFiles[p] {
			s.serveNotFound(c)
			return
		}
		s.serveStatic(c, f)
	})

	r.NoRoute(s.serveNotFound)
	r.NoMethod(s.serveNotFound)
	return nil
}

// serveCounty serves the county page. When ?geoid= names a county in
// opts.Counties (whatever other parameters come with it) the page gets that
// county's head, built once per (county, language) and cached; any other
// request gets base, today's generic page, unchanged.
func (s *site) serveCounty(c *gin.Context, spanish bool, base *servedFile) {
	geoid := c.Query("geoid")
	info, ok := s.opts.Counties[geoid]
	if !ok || s.opts.Counties == nil {
		s.serveBytes(c, base)
		return
	}
	key := geoid + "|en"
	if spanish {
		key = geoid + "|es"
	}
	if v, ok := s.counties.Load(key); ok {
		s.serveBytes(c, v.(*servedFile))
		return
	}
	src := s.pagesENRaw["county"]
	if spanish {
		src = SpanishHead(src, "county")
	}
	body := CountyHead(src, geoid, info, spanish)
	f := &servedFile{body: body, etag: strongETag(body), ctype: base.ctype, cache: "no-cache", csp: base.csp}
	v, _ := s.counties.LoadOrStore(key, f)
	s.serveBytes(c, v.(*servedFile))
}

// sitemap writes /sitemap.xml: every page route that is served, in its
// English and Spanish form, then /county?geoid=G and /es/county?geoid=G for
// every county in the table (sorted), each with the en, es and x-default
// alternates and, when the build time is known, its date as lastmod.
func (s *site) sitemap() []byte {
	var b bytes.Buffer
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	b.WriteString(`<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" xmlns:xhtml="http://www.w3.org/1999/xhtml">` + "\n")
	lastmod := ""
	if !s.opts.LastModified.IsZero() {
		lastmod = s.opts.LastModified.UTC().Format("2006-01-02")
	}
	esc := func(v string) string {
		var e bytes.Buffer
		_ = xml.EscapeText(&e, []byte(v))
		return e.String()
	}
	entry := func(loc, en, es string) {
		b.WriteString("  <url>\n    <loc>" + esc(loc) + "</loc>\n")
		b.WriteString(`    <xhtml:link rel="alternate" hreflang="en" href="` + esc(en) + `"/>` + "\n")
		b.WriteString(`    <xhtml:link rel="alternate" hreflang="es" href="` + esc(es) + `"/>` + "\n")
		b.WriteString(`    <xhtml:link rel="alternate" hreflang="x-default" href="` + esc(en) + `"/>` + "\n")
		if lastmod != "" {
			b.WriteString("    <lastmod>" + lastmod + "</lastmod>\n")
		}
		b.WriteString("  </url>\n")
	}
	for _, p := range SitePages {
		if _, ok := s.pagesEN[p.Route]; !ok {
			continue
		}
		en, es := SiteOrigin+"/"+p.Route, SiteOrigin+"/es/"+p.Route
		entry(en, en, es)
		entry(es, en, es)
	}
	if _, ok := s.pagesEN["county"]; ok {
		geoids := make([]string, 0, len(s.opts.Counties))
		for g := range s.opts.Counties {
			geoids = append(geoids, g)
		}
		sort.Strings(geoids)
		for _, g := range geoids {
			en, es := SiteOrigin+"/county?geoid="+g, SiteOrigin+"/es/county?geoid="+g
			entry(en, en, es)
			entry(es, en, es)
		}
	}
	b.WriteString("</urlset>\n")
	return b.Bytes()
}

// redirectKeepQuery sends a 301 to target, keeping the query string.
func redirectKeepQuery(c *gin.Context, target string) {
	if q := c.Request.URL.RawQuery; q != "" {
		target += "?" + q
	}
	c.Redirect(http.StatusMovedPermanently, target)
}

// serveBytes writes a precomputed page with its ETag; http.ServeContent
// answers If-None-Match with 304 and handles HEAD and Range.
func (s *site) serveBytes(c *gin.Context, f *servedFile) {
	h := c.Writer.Header()
	h.Set("Content-Type", f.ctype)
	h.Set("Cache-Control", f.cache)
	h.Set("ETag", f.etag)
	if f.csp != "" {
		h.Set("Content-Security-Policy", f.csp)
	}
	http.ServeContent(c.Writer, c.Request, "", time.Time{}, bytes.NewReader(f.body))
}

// serveStatic writes a file from fsys with its precomputed ETag.
func (s *site) serveStatic(c *gin.Context, f *servedFile) {
	file, err := s.fsys.Open(f.path)
	if err != nil {
		s.serveNotFound(c)
		return
	}
	defer file.Close()
	var rs io.ReadSeeker
	if seeker, ok := file.(io.ReadSeeker); ok {
		rs = seeker
	} else {
		b, err := io.ReadAll(file)
		if err != nil {
			internalError(c, err)
			return
		}
		rs = bytes.NewReader(b)
	}
	h := c.Writer.Header()
	h.Set("Content-Type", f.ctype)
	h.Set("Cache-Control", f.cache)
	h.Set("ETag", f.etag)
	http.ServeContent(c.Writer, c.Request, "", s.opts.LastModified, rs)
}

// serveNotFound answers an unknown path: JSON under /v1, the 404 page (in
// Spanish under /es) with status 404 elsewhere, plain text when the site has
// no 404.html.
func (s *site) serveNotFound(c *gin.Context) {
	p := c.Request.URL.Path
	if p == "/v1" || strings.HasPrefix(p, "/v1/") {
		abortError(c, http.StatusNotFound, CodeNotFound, msgNotFound, nil)
		return
	}
	spanish := p == "/es" || strings.HasPrefix(p, "/es/")
	f := s.notFound[spanish]
	if f == nil {
		c.Header("Cache-Control", "no-cache")
		msg := "404 page not found"
		if spanish {
			msg = "404 página no encontrada"
		}
		c.Data(http.StatusNotFound, "text/plain; charset=utf-8", []byte(msg))
		c.Abort()
		return
	}
	c.Header("Cache-Control", "no-cache")
	if f.csp != "" {
		c.Header("Content-Security-Policy", f.csp)
	}
	c.Data(http.StatusNotFound, f.ctype, f.body)
	c.Abort()
}

// ── Spanish head rewrite ─────────────────────────────────────────────────────

type span struct {
	start, end int
	repl       string
}

// SpanishHead returns page with a Spanish head for route R (contract 5/8):
// <html lang="es">, the title and og:title from <meta name="pdi:title-es">,
// the description and og:description from <meta name="pdi:description-es">,
// and the canonical link and og:url pointing at SiteOrigin/es/R. It reads
// the head with a tokenizer, so attribute order and quoting do not matter,
// and splices only the tags it changes into the original bytes, so the rest
// of the document is untouched. When a Spanish meta is missing, the English
// text stays. hreflang alternates are left alone.
func SpanishHead(page []byte, route string) []byte {
	z := xhtml.NewTokenizer(bytes.NewReader(page))
	offset := 0

	type tagAt struct {
		start, end int
		tok        xhtml.Token
	}
	var (
		htmlTag        *tagAt
		titleTextStart = -1
		titleTextEnd   = -1
		titleOpenEnd   = -1
		metas          []tagAt
		canon          []tagAt
		titleES        string
		descES         string
		haveTitleES    bool
		haveDescES     bool
		inTitle        bool
	)

loop:
	for {
		tt := z.Next()
		raw := z.Raw()
		start := offset
		offset += len(raw)
		switch tt {
		case xhtml.ErrorToken:
			break loop
		case xhtml.StartTagToken, xhtml.SelfClosingTagToken:
			tok := z.Token()
			switch tok.Data {
			case "html":
				if htmlTag == nil {
					htmlTag = &tagAt{start, offset, tok}
				}
			case "title":
				if tt == xhtml.StartTagToken {
					inTitle = true
					titleOpenEnd = offset
				}
			case "meta":
				switch strings.ToLower(attr(tok, "name")) {
				case "pdi:title-es":
					titleES, haveTitleES = attr(tok, "content"), true
				case "pdi:description-es":
					descES, haveDescES = attr(tok, "content"), true
				}
				metas = append(metas, tagAt{start, offset, tok})
			case "link":
				if relHas(attr(tok, "rel"), "canonical") {
					canon = append(canon, tagAt{start, offset, tok})
				}
			case "body":
				break loop
			}
		case xhtml.TextToken:
			if inTitle && titleTextStart < 0 {
				titleTextStart, titleTextEnd = start, offset
			}
		case xhtml.EndTagToken:
			name, _ := z.TagName()
			switch string(name) {
			case "title":
				inTitle = false
			case "head":
				break loop
			}
		}
	}

	esURL := SiteOrigin + "/es/" + route
	var edits []span

	if htmlTag != nil {
		edits = append(edits, span{htmlTag.start, htmlTag.end, renderTag(setAttr(htmlTag.tok, "lang", "es"))})
	}
	if haveTitleES && strings.TrimSpace(titleES) != "" {
		esc := html.EscapeString(titleES)
		if titleTextStart >= 0 {
			edits = append(edits, span{titleTextStart, titleTextEnd, esc})
		} else if titleOpenEnd >= 0 {
			edits = append(edits, span{titleOpenEnd, titleOpenEnd, esc})
		}
	}
	for _, m := range metas {
		name := strings.ToLower(attr(m.tok, "name"))
		prop := strings.ToLower(attr(m.tok, "property"))
		var val string
		var ok bool
		switch {
		case prop == "og:title" || name == "twitter:title":
			val, ok = titleES, haveTitleES && strings.TrimSpace(titleES) != ""
		case name == "description" || prop == "og:description" || name == "twitter:description":
			val, ok = descES, haveDescES && strings.TrimSpace(descES) != ""
		case prop == "og:url":
			val, ok = esURL, true
		}
		if ok {
			edits = append(edits, span{m.start, m.end, renderTag(setAttr(m.tok, "content", val))})
		}
	}
	for _, l := range canon {
		edits = append(edits, span{l.start, l.end, renderTag(setAttr(l.tok, "href", esURL))})
	}

	if len(edits) == 0 {
		return page
	}
	// Tags never overlap; order the splices by position.
	sort.Slice(edits, func(i, j int) bool { return edits[i].start < edits[j].start })
	var out bytes.Buffer
	out.Grow(len(page) + 256)
	prev := 0
	for _, e := range edits {
		if e.start < prev {
			continue
		}
		out.Write(page[prev:e.start])
		out.WriteString(e.repl)
		prev = e.end
	}
	out.Write(page[prev:])
	return out.Bytes()
}

// ── County head (wave 2, seams S8 and S15) ──────────────────────────────────

// countyTitles returns the English and Spanish title and description for a
// county (seam S8).
func countyTitles(info CountyInfo) (titleEN, titleES, descEN, descES string) {
	n := info.Name
	b := strings.TrimSuffix(n, " County")
	titleEN = n + ", Wisconsin | PDI"
	titleES = "Condado de " + b + ", Wisconsin | PDI"
	descEN = "Poverty, income, housing cost burden, health and food access measures for " + n +
		", Wisconsin, each with its rank among Wisconsin's 72 counties."
	descES = "Medidas de pobreza, ingreso, carga del costo de vivienda, salud y acceso a alimentos del condado de " + b +
		", Wisconsin, cada una con su puesto entre los 72 condados de Wisconsin."
	if info.Population > 0 {
		p := groupThousands(info.Population)
		descEN += " Population " + p + "."
		descES += " Población: " + p + "."
	}
	return
}

// groupThousands writes n with a comma between groups of three digits
// (572674 -> "572,674"), the convention both languages use on PDI.
func groupThousands(n int64) string {
	neg := n < 0
	if neg {
		n = -n
	}
	d := strconv.FormatInt(n, 10)
	var b strings.Builder
	for i, ch := range d {
		if i > 0 && (len(d)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(ch)
	}
	if neg {
		return "-" + b.String()
	}
	return b.String()
}

// countyLD is the JSON-LD block for a county page. Field order is the
// order written.
type countyLD struct {
	Context   string   `json:"@context"`
	Type      string   `json:"@type"`
	Name      string   `json:"name"`
	ID        string   `json:"identifier"`
	URL       string   `json:"url"`
	Contained ldPlaceT `json:"containedInPlace"`
}

type ldPlaceT struct {
	Type string `json:"@type"`
	Name string `json:"name"`
}

// CountyHead returns page (the county page, already given its Spanish head
// when spanish) with the head written for county geoid: the title,
// og:title and twitter:title; the description, og:description and
// twitter:description; pdi:title-es and pdi:description-es (in both
// languages, since lang-toggle.js reads them); the canonical link and
// og:url carrying only ?geoid=G; the en, es and x-default hreflang links;
// and one JSON-LD AdministrativeArea block before </head>. Like SpanishHead
// it reads the head with a tokenizer and splices only the tags it changes.
func CountyHead(page []byte, geoid string, info CountyInfo, spanish bool) []byte {
	titleEN, titleES, descEN, descES := countyTitles(info)
	title, desc := titleEN, descEN
	if spanish {
		title, desc = titleES, descES
	}
	enURL := SiteOrigin + "/county?geoid=" + geoid
	esURL := SiteOrigin + "/es/county?geoid=" + geoid
	canonical := enURL
	if spanish {
		canonical = esURL
	}

	z := xhtml.NewTokenizer(bytes.NewReader(page))
	offset := 0
	var (
		edits        []span
		inTitle      bool
		titleOpenEnd = -1
		titleDone    bool
		headClose    = -1
	)
loop:
	for {
		tt := z.Next()
		raw := z.Raw()
		start := offset
		offset += len(raw)
		switch tt {
		case xhtml.ErrorToken:
			break loop
		case xhtml.StartTagToken, xhtml.SelfClosingTagToken:
			tok := z.Token()
			switch tok.Data {
			case "title":
				if tt == xhtml.StartTagToken {
					inTitle, titleOpenEnd = true, offset
				}
			case "meta":
				name := strings.ToLower(attr(tok, "name"))
				prop := strings.ToLower(attr(tok, "property"))
				val, ok := "", true
				switch {
				case prop == "og:title" || name == "twitter:title":
					val = title
				case name == "description" || prop == "og:description" || name == "twitter:description":
					val = desc
				case name == "pdi:title-es":
					val = titleES
				case name == "pdi:description-es":
					val = descES
				case prop == "og:url":
					val = canonical
				default:
					ok = false
				}
				if ok {
					edits = append(edits, span{start, offset, renderTag(setAttr(tok, "content", val))})
				}
			case "link":
				rel := attr(tok, "rel")
				switch {
				case relHas(rel, "canonical"):
					edits = append(edits, span{start, offset, renderTag(setAttr(tok, "href", canonical))})
				case relHas(rel, "alternate"):
					href := ""
					switch strings.ToLower(attr(tok, "hreflang")) {
					case "en", "x-default":
						href = enURL
					case "es":
						href = esURL
					}
					if href != "" {
						edits = append(edits, span{start, offset, renderTag(setAttr(tok, "href", href))})
					}
				}
			case "body":
				break loop
			}
		case xhtml.TextToken:
			if inTitle && !titleDone {
				edits = append(edits, span{start, offset, html.EscapeString(title)})
				titleDone = true
			}
		case xhtml.EndTagToken:
			name, _ := z.TagName()
			switch string(name) {
			case "title":
				if inTitle && !titleDone && titleOpenEnd >= 0 {
					edits = append(edits, span{titleOpenEnd, titleOpenEnd, html.EscapeString(title)})
					titleDone = true
				}
				inTitle = false
			case "head":
				headClose = start
				break loop
			}
		}
	}

	ld, err := json.Marshal(countyLD{
		Context: "https://schema.org", Type: "AdministrativeArea", Name: info.Name, ID: geoid, URL: canonical,
		Contained: ldPlaceT{Type: "State", Name: "Wisconsin"},
	})
	if err == nil && headClose >= 0 {
		edits = append(edits, span{headClose, headClose, `<script type="application/ld+json">` + string(ld) + "</script>\n"})
	}

	sort.SliceStable(edits, func(i, j int) bool { return edits[i].start < edits[j].start })
	var out bytes.Buffer
	out.Grow(len(page) + 1024)
	prev := 0
	for _, e := range edits {
		if e.start < prev {
			continue
		}
		out.Write(page[prev:e.start])
		out.WriteString(e.repl)
		prev = e.end
	}
	out.Write(page[prev:])
	return out.Bytes()
}

func attr(t xhtml.Token, key string) string {
	for _, a := range t.Attr {
		if strings.EqualFold(a.Key, key) {
			return a.Val
		}
	}
	return ""
}

func relHas(rel, want string) bool {
	for _, f := range strings.Fields(strings.ToLower(rel)) {
		if f == want {
			return true
		}
	}
	return false
}

func setAttr(t xhtml.Token, key, val string) xhtml.Token {
	for i, a := range t.Attr {
		if strings.EqualFold(a.Key, key) {
			t.Attr[i].Val = val
			return t
		}
	}
	t.Attr = append(t.Attr, xhtml.Attribute{Key: key, Val: val})
	return t
}

// renderTag writes a start tag from its token, values escaped.
func renderTag(t xhtml.Token) string {
	var b strings.Builder
	b.WriteByte('<')
	b.WriteString(t.Data)
	for _, a := range t.Attr {
		b.WriteByte(' ')
		b.WriteString(a.Key)
		b.WriteString(`="`)
		b.WriteString(html.EscapeString(a.Val))
		b.WriteByte('"')
	}
	b.WriteByte('>')
	return b.String()
}
