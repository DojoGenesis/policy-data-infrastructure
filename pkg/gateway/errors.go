package gateway

import (
	"bytes"
	"errors"
	"io"
	"log"
	"net/http"
	"regexp"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5"

	"github.com/DojoGenesis/policy-data-infrastructure/pkg/store"
)

// ── One error shape (contract section 5) ───────────────────────────────────
//
// Every error a caller sees is {"error": "<plain message>", "code": "<code>"}.
// Internal error text (SQL, driver messages, file paths, Go type names) goes
// to the server log with the route, never into a response. The audit counted
// 45 places in handlers.go that copied err.Error() into a public reply; they
// all route through the helpers below now.

// Error codes shared by the handlers. Pages may switch on these.
const (
	CodeInvalidRequest   = "invalid_request"
	CodeInvalidID        = "invalid_id"
	CodeInvalidPaging    = "invalid_paging"
	CodeNotFound         = "not_found"
	CodeRequestTooLarge  = "request_too_large"
	CodePromptTooLarge   = "prompt_too_large"
	CodeInternal         = "internal_error"
	CodeNotImplemented   = "not_implemented"
	CodeBudgetExhausted  = "budget_exhausted"
	CodeAuthRequired     = "authentication_required"
	CodeOriginNotAllowed = "origin_not_allowed"
	CodeUnavailable      = "service_unavailable"
)

// Plain messages reused by many handlers.
const (
	msgInternal    = "Something went wrong on the server."
	msgBadJSON     = "The request body is not valid JSON or is missing a required field."
	msgTooLarge    = "The request is too large."
	msgNotFound    = "Not found."
	msgInvalidUUID = "That id is not valid."
)

// MaxJSONBodyBytes caps every JSON POST body (contract 9f): 256 KiB.
const MaxJSONBodyBytes = 262144

// abortError writes the contract error shape and stops the handler chain.
// When err is non-nil it is logged with the route; it is never sent.
func abortError(c *gin.Context, status int, code, msg string, err error) {
	if err != nil {
		log.Printf("gateway: %s %s -> %d %s: %v", c.Request.Method, c.FullPath(), status, code, err)
	}
	c.AbortWithStatusJSON(status, ErrorResponse{Error: msg, Code: code})
}

// AbortError is abortError for callers outside this package (cmd/pdi).
func AbortError(c *gin.Context, status int, code, msg string, err error) {
	abortError(c, status, code, msg, err)
}

// badRequest is a 400 invalid_request with a plain message.
func badRequest(c *gin.Context, msg string) {
	abortError(c, http.StatusBadRequest, CodeInvalidRequest, msg, nil)
}

// internalError is a plain 500; err goes to the log only.
func internalError(c *gin.Context, err error) {
	abortError(c, http.StatusInternalServerError, CodeInternal, msgInternal, err)
}

// storeError maps a store error to the right status: a missing row is 404
// (with notFoundMsg), invalid paging is 400, anything else a plain 500.
func storeError(c *gin.Context, err error, notFoundMsg string) {
	switch {
	case isNotFound(err):
		if notFoundMsg == "" {
			notFoundMsg = msgNotFound
		}
		abortError(c, http.StatusNotFound, CodeNotFound, notFoundMsg, err)
	case errors.Is(err, store.ErrInvalidPaging):
		var pe *store.PagingError
		msg := "limit or offset is out of range."
		if errors.As(err, &pe) {
			// PagingError's message is written to be shown (no SQL).
			msg = pe.Error() + "."
		}
		abortError(c, http.StatusBadRequest, CodeInvalidPaging, msg, nil)
	default:
		internalError(c, err)
	}
}

// isNotFound reports whether err means "no such row". It matches the store's
// sentinel and pgx.ErrNoRows by identity. The older string match on
// "not found" is kept as a fallback because several store methods still
// format their own not-found errors with fmt.Errorf (no %w).
func isNotFound(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, store.ErrNotFound) || errors.Is(err, pgx.ErrNoRows) {
		return true
	}
	return containsFold(err.Error(), "not found")
}

func containsFold(s, sub string) bool {
	n, m := len(s), len(sub)
	for i := 0; i+m <= n; i++ {
		match := true
		for j := 0; j < m; j++ {
			a, b := s[i+j], sub[j]
			if 'A' <= a && a <= 'Z' {
				a += 'a' - 'A'
			}
			if a != b {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

// reUUID matches the canonical textual UUID form the database uses for
// analysis and run ids. Anything else is refused before a query runs, so a
// malformed id is a 400, not a 500 carrying Postgres' cast error.
var reUUID = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

func isUUID(s string) bool { return reUUID.MatchString(s) }

// requireUUIDParam reads a path parameter that must be a UUID. It writes a
// 400 invalid_id and returns ok=false otherwise.
func requireUUIDParam(c *gin.Context, name string) (string, bool) {
	v := c.Param(name)
	if !isUUID(v) {
		abortError(c, http.StatusBadRequest, CodeInvalidID, msgInvalidUUID, nil)
		return "", false
	}
	return v, true
}

// ── Body size ────────────────────────────────────────────────────────────────

// BodyLimit caps request bodies on methods that carry one (contract 9f:
// 262,144 bytes for every JSON POST). Reading past the cap fails with
// *http.MaxBytesError, which bindJSON maps to 413 request_too_large. A
// declared Content-Length above the cap is refused before anything is read.
func BodyLimit(limit int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		switch c.Request.Method {
		case http.MethodPost, http.MethodPut, http.MethodPatch:
		default:
			c.Next()
			return
		}
		if c.Request.ContentLength > limit {
			abortError(c, http.StatusRequestEntityTooLarge, CodeRequestTooLarge, msgTooLarge, nil)
			return
		}
		if c.Request.Body != nil {
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, limit)
		}
		c.Next()
	}
}

// bindJSON decodes the body into dst. A body over the cap is 413
// request_too_large; any other decode or binding failure is a 400 with a
// fixed message (the decoder's own text names Go types and is not shown).
func bindJSON(c *gin.Context, dst any) bool {
	// Read the body once to refuse a NUL character anywhere in it (raw or as
	// the JSON escape \u0000): PostgreSQL rejects NUL in text, so such a
	// field used to reach the database and come back as a 500.
	if c.Request.Body != nil {
		raw, err := io.ReadAll(c.Request.Body)
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				abortError(c, http.StatusRequestEntityTooLarge, CodeRequestTooLarge, msgTooLarge, nil)
				return false
			}
			abortError(c, http.StatusBadRequest, CodeInvalidRequest, msgBadJSON, nil)
			return false
		}
		if bytes.IndexByte(raw, 0) >= 0 || bytes.Contains(bytes.ToLower(raw), []byte(`\u0000`)) {
			abortError(c, http.StatusBadRequest, CodeInvalidRequest, msgBadText, nil)
			return false
		}
		c.Request.Body = io.NopCloser(bytes.NewReader(raw))
	}
	if err := c.ShouldBindJSON(dst); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			abortError(c, http.StatusRequestEntityTooLarge, CodeRequestTooLarge, msgTooLarge, nil)
			return false
		}
		abortError(c, http.StatusBadRequest, CodeInvalidRequest, msgBadJSON, nil)
		return false
	}
	return true
}

// ── Paging (contract 9f) ─────────────────────────────────────────────────────

// MaxPageLimit is the largest limit the public API serves.
const MaxPageLimit = store.MaxStoreLimit // 10,000

// checkPaging validates a limit/offset pair per contract 9f: limit 1..10,000
// is served, 0 means the default, a negative or larger limit or a negative
// offset is invalid. It returns the effective limit.
func checkPaging(limit, offset, def int) (int, int, bool) {
	if limit < 0 || limit > MaxPageLimit || offset < 0 {
		return 0, 0, false
	}
	if limit == 0 {
		limit = def
	}
	return limit, offset, true
}

// queryPaging reads ?limit= and ?offset= and validates them. On failure it
// writes 400 invalid_paging and returns ok=false.
func queryPaging(c *gin.Context, def int) (limit, offset int, ok bool) {
	parse := func(name string) (int, bool) {
		raw := c.Query(name)
		if raw == "" {
			return 0, true
		}
		n, err := strconv.Atoi(raw)
		return n, err == nil
	}
	l, okL := parse("limit")
	o, okO := parse("offset")
	if okL && okO {
		if limit, offset, ok = checkPaging(l, o, def); ok {
			return limit, offset, true
		}
	}
	abortError(c, http.StatusBadRequest, CodeInvalidPaging, pagingMessage, nil)
	return 0, 0, false
}

const pagingMessage = "limit must be between 1 and 10000 and offset must be zero or more."
