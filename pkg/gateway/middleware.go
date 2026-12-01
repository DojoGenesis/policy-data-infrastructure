package gateway

import (
	"net/http"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
)

// reGEOID matches the valid GEOID formats used in this project:
//   - 2 digits  → state
//   - 5 digits  → county
//   - 11 digits → census tract
//   - 12 digits → block group
//   - 14 digits → ward (allows extended FIPS)
//
// All digits, always zero-padded to the canonical length.
var reGEOID = regexp.MustCompile(`^\d{2}(\d{3}(\d{6}(\d{1,3})?)?)?$`)

// ValidateGEOID is a gin middleware that checks the :geoid path parameter
// format before the handler runs. It returns 400 Bad Request for malformed
// GEOIDs so handlers can assume the value is structurally valid.
func ValidateGEOID() gin.HandlerFunc {
	return func(c *gin.Context) {
		geoid := c.Param("geoid")
		if geoid == "" {
			abortError(c, http.StatusBadRequest, CodeInvalidRequest, "A GEOID is required.", nil)
			return
		}
		if !reGEOID.MatchString(geoid) {
			abortError(c, http.StatusBadRequest, CodeInvalidRequest,
				"A GEOID must be 2, 5, 11 or 12 digits (state, county, tract or block group).", nil)
			return
		}
		c.Next()
	}
}

// RejectBadText answers 400 invalid_request when the path or any query
// value carries a NUL byte or is not valid UTF-8. PostgreSQL refuses both in
// text parameters, so before this a caller's typo (?state_fips=%00%ff,
// /policies/%00) reached the database and came back as a 500.
func RejectBadText() gin.HandlerFunc {
	return func(c *gin.Context) {
		if badText(c.Request.URL.Path) {
			abortError(c, http.StatusBadRequest, CodeInvalidRequest, msgBadText, nil)
			return
		}
		for _, vals := range c.Request.URL.Query() {
			for _, v := range vals {
				if badText(v) {
					abortError(c, http.StatusBadRequest, CodeInvalidRequest, msgBadText, nil)
					return
				}
			}
		}
		c.Next()
	}
}

const msgBadText = "The request contains a character the server cannot read (a NUL byte or text that is not UTF-8)."

func badText(s string) bool {
	return strings.IndexByte(s, 0) >= 0 || !utf8.ValidString(s)
}
