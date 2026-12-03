package gateway

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func etagRouter() *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(SecurityHeaders())
	r.Use(CORS(CORSConfig{AllowOrigins: []string{"https://policydatainfrastructure.com"}}))
	mw := JSONETag("public, max-age=300")
	GetHead(r, "/ok", mw, func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"items": []int{1, 2, 3}}) })
	GetHead(r, "/missing", mw, func(c *gin.Context) {
		abortError(c, http.StatusNotFound, CodeNotFound, "No geography has that GEOID.", nil)
	})
	GetHead(r, "/text", mw, func(c *gin.Context) { c.String(http.StatusOK, "plain") })
	GetHead(r, "/big", mw, func(c *gin.Context) {
		c.Header("Content-Type", "application/json; charset=utf-8")
		c.Status(http.StatusOK)
		big := `"` + strings.Repeat("x", jsonETagMaxBuffer+10) + `"`
		for i := 0; i < len(big); i += 4096 {
			end := i + 4096
			if end > len(big) {
				end = len(big)
			}
			_, _ = c.Writer.WriteString(big[i:end])
		}
	})
	r.POST("/ok", mw, func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"ok": true}) })
	return r
}

func etagReq(r *gin.Engine, method, path string, hdr map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func TestJSONETag(t *testing.T) {
	r := etagRouter()

	w := etagReq(r, "GET", "/ok", map[string]string{"Origin": "https://example.org"})
	etag := w.Header().Get("ETag")
	if w.Code != 200 || len(etag) != 34 || !strings.HasPrefix(etag, `"`) {
		t.Fatalf("200 JSON: %d ETag %q", w.Code, etag)
	}
	if cc := w.Header().Get("Cache-Control"); cc != "public, max-age=300" {
		t.Errorf("Cache-Control %q", cc)
	}
	if w.Body.String() != `{"items":[1,2,3]}` {
		t.Errorf("body changed: %q", w.Body.String())
	}
	if etagReq(r, "GET", "/ok", nil).Header().Get("ETag") != etag {
		t.Error("ETag not stable")
	}

	// Revalidation: exact, in a list, weak, and *.
	for _, inm := range []string{etag, `"nope", ` + etag, "W/" + etag, "*"} {
		w2 := etagReq(r, "GET", "/ok", map[string]string{"If-None-Match": inm, "Origin": "https://example.org"})
		if w2.Code != http.StatusNotModified || w2.Body.Len() != 0 {
			t.Errorf("If-None-Match %s: %d (%d bytes)", inm, w2.Code, w2.Body.Len())
		}
		if w2.Header().Get("ETag") != etag || w2.Header().Get("Cache-Control") != "public, max-age=300" ||
			w2.Header().Get("Access-Control-Allow-Origin") != "*" || w2.Header().Get("Content-Security-Policy") == "" {
			t.Errorf("304 lost headers: %v", w2.Header())
		}
	}
	if w3 := etagReq(r, "GET", "/ok", map[string]string{"If-None-Match": `"other"`}); w3.Code != 200 || w3.Body.Len() == 0 {
		t.Errorf("non-matching If-None-Match: %d", w3.Code)
	}

	// HEAD gets the headers.
	h := etagReq(r, "HEAD", "/ok", nil)
	if h.Code != 200 || h.Header().Get("ETag") != etag || h.Header().Get("Cache-Control") == "" {
		t.Errorf("HEAD: %d %v", h.Code, h.Header())
	}

	// Errors, non-JSON and POST: untouched, no ETag.
	e := etagReq(r, "GET", "/missing", nil)
	if e.Code != http.StatusNotFound || e.Header().Get("ETag") != "" || e.Header().Get("Cache-Control") != "" ||
		!strings.Contains(e.Body.String(), `"code":"not_found"`) {
		t.Errorf("404 JSON: %d %v %s", e.Code, e.Header(), e.Body.String())
	}
	if tx := etagReq(r, "GET", "/text", nil); tx.Header().Get("ETag") != "" || tx.Body.String() != "plain" {
		t.Errorf("text: %v %q", tx.Header(), tx.Body.String())
	}
	if p := etagReq(r, "POST", "/ok", map[string]string{"Origin": "https://policydatainfrastructure.com"}); p.Code != 200 || p.Header().Get("ETag") != "" {
		t.Errorf("POST: %d %v", p.Code, p.Header())
	}

	// Over the buffer cap: passed through intact, no ETag.
	b := etagReq(r, "GET", "/big", nil)
	if b.Code != 200 || b.Header().Get("ETag") != "" || b.Body.Len() != jsonETagMaxBuffer+12 ||
		!bytes.HasPrefix(b.Body.Bytes(), []byte(`"xxx`)) || !bytes.HasSuffix(b.Body.Bytes(), []byte(`xx"`)) {
		t.Errorf("big body: %d etag %q len %d", b.Code, b.Header().Get("ETag"), b.Body.Len())
	}
}

// A handler that panics under JSONETag must still answer 500 through the
// recovery middleware, not 200 with an empty body.
func TestJSONETagPanicAnswers500(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(gin.Recovery())
	var m map[string]int
	GetHead(r, "/boom", JSONETag("public, max-age=300"), func(c *gin.Context) {
		c.Writer.WriteString(`{"partial":`)
		m["x"] = 1 // nil map write
	})
	w := etagReq(r, "GET", "/boom", nil)
	if w.Code != http.StatusInternalServerError {
		t.Errorf("panic under JSONETag: %d %q", w.Code, w.Body.String())
	}
	if w.Header().Get("ETag") != "" || w.Header().Get("Cache-Control") != "" {
		t.Errorf("a crash must not be cacheable: %v", w.Header())
	}
}

// Every GET and HEAD of the public API names its CORS header, with or without
// an Origin, so no stored copy lacks it. Non-GET requests keep the allowlist
// and Vary: Origin.
func TestCORSPublicReadsWithoutOrigin(t *testing.T) {
	r := etagRouter()
	for _, method := range []string{"GET", "HEAD"} {
		for _, hdr := range []map[string]string{nil, {"Origin": "https://example.org"}} {
			w := etagReq(r, method, "/ok", hdr)
			if w.Header().Get("Access-Control-Allow-Origin") != "*" {
				t.Errorf("%s %v: ACAO %q", method, hdr, w.Header().Get("Access-Control-Allow-Origin"))
			}
		}
	}
	if w := etagReq(r, "GET", "/missing", nil); w.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Errorf("404 without Origin: %v", w.Header())
	}
	p := etagReq(r, "POST", "/ok", map[string]string{"Origin": "https://policydatainfrastructure.com"})
	if p.Header().Get("Access-Control-Allow-Origin") != "https://policydatainfrastructure.com" || p.Header().Get("Vary") != "Origin" {
		t.Errorf("POST from the site: %v", p.Header())
	}
	if np := etagReq(r, "POST", "/ok", nil); np.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Errorf("POST without Origin: %v", np.Header())
	}
}

func TestPermanentHEADRedirects(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	GetHead(r, "/about", func(c *gin.Context) { c.String(http.StatusOK, "about") })
	r.POST("/q", func(c *gin.Context) { c.String(http.StatusOK, "q") })
	h := PermanentHEADRedirects(r)
	for _, tc := range []struct {
		method, path string
		status       int
		loc          string
	}{
		{"HEAD", "/about/", http.StatusMovedPermanently, "/about"},
		{"GET", "/about/", http.StatusMovedPermanently, "/about"},
		{"POST", "/q/", http.StatusTemporaryRedirect, "/q"},
		{"HEAD", "/about", http.StatusOK, ""},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.status || w.Header().Get("Location") != tc.loc {
			t.Errorf("%s %s: %d %q, want %d %q", tc.method, tc.path, w.Code, w.Header().Get("Location"), tc.status, tc.loc)
		}
	}
	// Without the wrapper gin answers HEAD /about/ with 307.
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest("HEAD", "/about/", nil))
	if w.Code != http.StatusTemporaryRedirect {
		t.Errorf("gin's own answer to HEAD /about/ is %d; the wrapper may no longer be needed", w.Code)
	}
}
