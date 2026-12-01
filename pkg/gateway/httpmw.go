package gateway

import (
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

// ContentSecurityPolicy is the policy frozen in contract section 9d. No PDI
// page loads a third-party resource; Cloudflare injects its analytics beacon
// at the edge, hence its two hosts. 'unsafe-inline' and 'unsafe-eval' are
// needed for today's inline scripts and styles and for Alpine.js, which
// evaluates expressions written in HTML attributes.
const ContentSecurityPolicy = "default-src 'self'; " +
	"script-src 'self' 'unsafe-inline' 'unsafe-eval' https://static.cloudflareinsights.com; " +
	"style-src 'self' 'unsafe-inline'; " +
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

// SecurityHeaders sets the Content-Security-Policy, Permissions-Policy and
// nosniff on every response. HSTS, X-Frame-Options and Referrer-Policy are
// already added at the edge (Caddy/Cloudflare); frame-ancestors covers
// framing here too.
func SecurityHeaders() gin.HandlerFunc {
	return func(c *gin.Context) {
		h := c.Writer.Header()
		h.Set("Content-Security-Policy", ContentSecurityPolicy)
		h.Set("Permissions-Policy", PermissionsPolicy)
		h.Set("X-Content-Type-Options", "nosniff")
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
		if origin == "" {
			c.Next()
			return
		}
		h := c.Writer.Header()
		switch c.Request.Method {
		case http.MethodGet, http.MethodHead:
			h.Set("Access-Control-Allow-Origin", "*")
			c.Next()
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
