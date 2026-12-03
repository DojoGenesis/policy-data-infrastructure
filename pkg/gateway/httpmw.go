package gateway

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

// GetHead registers the handlers for both GET and HEAD. gin does not answer
// HEAD on a GET route by itself (it 404s), which made uptime monitors and
// link checkers report /health, /readyz and every page as missing. Go's
// HTTP server drops the body of a HEAD response, so the GET handler can
// serve both.
func GetHead(r gin.IRoutes, path string, handlers ...gin.HandlerFunc) {
	r.GET(path, handlers...)
	r.HEAD(path, handlers...)
}

// PermanentHEADRedirects makes a HEAD request to a path that gin redirects
// for a trailing slash get 301, like GET, instead of the 307 gin's
// RedirectTrailingSlash sends for every method but GET. gin redirects
// before any middleware runs, so this wraps the whole handler: for HEAD
// requests only, a 307 status becomes 301 (Location unchanged). Every other
// method and status passes through untouched; nothing in this service sends
// a 307 itself.
func PermanentHEADRedirects(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			h.ServeHTTP(w, r)
			return
		}
		h.ServeHTTP(&headRedirectWriter{ResponseWriter: w}, r)
	})
}

type headRedirectWriter struct {
	http.ResponseWriter
}

func (w *headRedirectWriter) WriteHeader(code int) {
	if code == http.StatusTemporaryRedirect {
		code = http.StatusMovedPermanently
	}
	w.ResponseWriter.WriteHeader(code)
}

// Flush and Unwrap keep streaming and http.ResponseController working.
func (w *headRedirectWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *headRedirectWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// ContentSecurityPolicy is the fallback policy, sent on every response that
// is not a page: the JSON API, static files, redirects. Pages carry their own
// policy (PageCSP in site.go), computed at startup from each page's inline
// scripts, so neither carries 'unsafe-inline' for scripts. (Contract 9d's
// "no hashes" rule held only while page tracks were rewriting scripts; wave 2
// seam S9 replaced it with hashes computed at every start, which cannot go
// stale.) No PDI page loads a third-party resource; Cloudflare injects its
// analytics beacon at the edge, hence its two hosts. 'unsafe-eval' stays in
// the fallback for Alpine.js; pages without Alpine drop it. The only HTML the
// API returns with scripts in it, POST /generate/deliverable, is sent as an
// attachment, never rendered as a document of this origin.
const ContentSecurityPolicy = "default-src 'self'; " +
	"script-src 'self' 'unsafe-eval' https://static.cloudflareinsights.com; " +
	cspOtherDirectives

// cspOtherDirectives are the directives after script-src, shared by the
// fallback and every page policy. style-src keeps 'unsafe-inline': pages
// carry style= attributes and their own <style> blocks.
const cspOtherDirectives = "style-src 'self' 'unsafe-inline'; " +
	"img-src 'self' data: blob:; " +
	"font-src 'self' data:; " +
	"connect-src 'self' https://cloudflareinsights.com; " +
	"media-src 'self'; " +
	"worker-src 'self'; " +
	"object-src 'none'; " +
	"base-uri 'self'; " +
	"form-action 'self'; " +
	"frame-ancestors 'none'"

// PermissionsPolicy turns off device features no PDI page uses.
const PermissionsPolicy = "camera=(), microphone=(), geolocation=(), payment=(), usb=(), interest-cohort=()"

// SecurityHeaders sets the fallback Content-Security-Policy (pages replace
// it with their own), Permissions-Policy, Cross-Origin-Opener-Policy and
// nosniff on every response. HSTS, X-Frame-Options and Referrer-Policy are
// already added at the edge (Caddy/Cloudflare); frame-ancestors covers
// framing here too.
func SecurityHeaders() gin.HandlerFunc {
	return func(c *gin.Context) {
		h := c.Writer.Header()
		h.Set("Content-Security-Policy", ContentSecurityPolicy)
		h.Set("Permissions-Policy", PermissionsPolicy)
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Cross-Origin-Opener-Policy", "same-origin")
		c.Next()
	}
}

// ── CORS (contract 5) ────────────────────────────────────────────────────────
//
// GET and HEAD (and their preflights) are open to every origin with
// Access-Control-Allow-Origin: *: the API's reads and the static files are
// public data, no credentials are involved, and other sites (Madison Equity
// Data among them) read them from the browser. POST keeps the origin
// allowlist, because the POST endpoints spend server work or model budget.
// Allowlist entries may contain '*' wildcards ("http://localhost:*"); the old
// gin-contrib config listed such entries with wildcards switched off, so they
// never matched.

// CORSConfig holds the POST origin allowlist.
type CORSConfig struct {
	AllowOrigins []string
}

var corsAllowHeaders = "Origin, Content-Type, Accept, Authorization"

// CORS returns the middleware.
func CORS(cfg CORSConfig) gin.HandlerFunc {
	allowed := func(origin string) bool {
		for _, pat := range cfg.AllowOrigins {
			if wildcardMatch(pat, origin) {
				return true
			}
		}
		return false
	}
	return func(c *gin.Context) {
		origin := c.GetHeader("Origin")
		h := c.Writer.Header()
		// Public reads carry the header with or without an Origin, so a
		// shared cache never holds a copy that lacks it.
		if m := c.Request.Method; m == http.MethodGet || m == http.MethodHead {
			h.Set("Access-Control-Allow-Origin", "*")
			c.Next()
			return
		}
		if origin == "" {
			c.Next()
			return
		}
		switch c.Request.Method {
		case http.MethodOptions:
			reqMethod := strings.ToUpper(c.GetHeader("Access-Control-Request-Method"))
			switch {
			case reqMethod == http.MethodGet || reqMethod == http.MethodHead || reqMethod == "":
				h.Set("Access-Control-Allow-Origin", "*")
				h.Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
			case allowed(origin):
				h.Set("Access-Control-Allow-Origin", origin)
				h.Add("Vary", "Origin")
				h.Set("Access-Control-Allow-Methods", "GET, HEAD, POST, OPTIONS")
			default:
				abortError(c, http.StatusForbidden, CodeOriginNotAllowed, "This origin may not send that request.", nil)
				return
			}
			h.Set("Access-Control-Allow-Headers", corsAllowHeaders)
			h.Set("Access-Control-Max-Age", "43200")
			c.AbortWithStatus(http.StatusNoContent)
		default:
			if !allowed(origin) {
				abortError(c, http.StatusForbidden, CodeOriginNotAllowed, "This origin may not send that request.", nil)
				return
			}
			h.Set("Access-Control-Allow-Origin", origin)
			h.Add("Vary", "Origin")
			c.Next()
		}
	}
}

// wildcardMatch reports whether s matches pattern, where '*' matches any run
// of characters (including none). Matching is exact otherwise.
func wildcardMatch(pattern, s string) bool {
	if !strings.Contains(pattern, "*") {
		return pattern == s
	}
	parts := strings.Split(pattern, "*")
	if !strings.HasPrefix(s, parts[0]) {
		return false
	}
	s = s[len(parts[0]):]
	for i := 1; i < len(parts)-1; i++ {
		j := strings.Index(s, parts[i])
		if j < 0 {
			return false
		}
		s = s[j+len(parts[i]):]
	}
	return strings.HasSuffix(s, parts[len(parts)-1])
}

// ── ETag and Cache-Control on read-only JSON routes (wave 2, seam S12) ──────

// jsonETagMaxBuffer is the most JSONETag holds in memory to hash a body.
// Larger bodies are streamed on unchanged, with no ETag.
const jsonETagMaxBuffer = 2 << 20

// JSONETag gives a GET or HEAD 200 JSON response a strong ETag (the first
// 16 bytes of the body's sha256, hex) and the given Cache-Control, and
// answers a matching If-None-Match with 304 and no body. Errors, non-JSON
// responses, other methods and bodies over jsonETagMaxBuffer pass through
// untouched and get no ETag. Headers set before the handler ran (security,
// CORS) are kept on the 304.
func JSONETag(cacheControl string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request.Method != http.MethodGet && c.Request.Method != http.MethodHead {
			c.Next()
			return
		}
		orig := c.Writer
		w := &etagWriter{ResponseWriter: orig, status: http.StatusOK}
		c.Writer = w
		// Restored even when a handler panics, so a recovery middleware's
		// 500 reaches the real writer and not this buffer.
		defer func() { c.Writer = orig }()
		c.Next()
		c.Writer = orig
		if w.overflow {
			return
		}
		ct := orig.Header().Get("Content-Type")
		if w.status == http.StatusOK && strings.HasPrefix(ct, "application/json") {
			sum := sha256.Sum256(w.buf.Bytes())
			etag := `"` + hex.EncodeToString(sum[:16]) + `"`
			h := orig.Header()
			h.Set("ETag", etag)
			h.Set("Cache-Control", cacheControl)
			if ifNoneMatch(c.Request.Header.Get("If-None-Match"), etag) {
				h.Del("Content-Type")
				h.Del("Content-Length")
				orig.WriteHeader(http.StatusNotModified)
				orig.WriteHeaderNow()
				return
			}
		}
		orig.WriteHeader(w.status)
		if w.buf.Len() > 0 {
			_, _ = orig.Write(w.buf.Bytes())
		} else {
			orig.WriteHeaderNow()
		}
	}
}

// ifNoneMatch reports whether an If-None-Match value (a comma list, or *)
// names etag. A weak prefix W/ is ignored (weak comparison, RFC 9110).
func ifNoneMatch(header, etag string) bool {
	if header == "" {
		return false
	}
	for _, v := range strings.Split(header, ",") {
		v = strings.TrimSpace(v)
		if v == "*" || strings.TrimPrefix(v, "W/") == etag {
			return true
		}
	}
	return false
}

// etagWriter holds a handler's status and body so JSONETag can hash the
// body before anything is sent. Past jsonETagMaxBuffer it gives up: it sends
// the status and what it holds, then streams the rest.
type etagWriter struct {
	gin.ResponseWriter
	buf      bytes.Buffer
	status   int
	overflow bool
}

func (w *etagWriter) WriteHeader(code int) {
	if w.overflow {
		return
	}
	if code > 0 {
		w.status = code
	}
}

func (w *etagWriter) WriteHeaderNow() {}

func (w *etagWriter) Status() int { return w.status }

func (w *etagWriter) Written() bool { return w.overflow || w.buf.Len() > 0 }

func (w *etagWriter) Size() int {
	if w.overflow {
		return w.ResponseWriter.Size()
	}
	if w.buf.Len() == 0 {
		return -1
	}
	return w.buf.Len()
}

func (w *etagWriter) Write(b []byte) (int, error) {
	if w.overflow {
		return w.ResponseWriter.Write(b)
	}
	if w.buf.Len()+len(b) > jsonETagMaxBuffer {
		w.overflow = true
		w.ResponseWriter.WriteHeader(w.status)
		if w.buf.Len() > 0 {
			if _, err := w.ResponseWriter.Write(w.buf.Bytes()); err != nil {
				return 0, err
			}
			w.buf.Reset()
		}
		return w.ResponseWriter.Write(b)
	}
	return w.buf.Write(b)
}

func (w *etagWriter) WriteString(s string) (int, error) { return w.Write([]byte(s)) }
