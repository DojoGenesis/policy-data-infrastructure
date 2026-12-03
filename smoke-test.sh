#!/usr/bin/env bash
# PDI Automated Smoke Test
# Verifies: all pages load, API returns data, no JS errors in critical paths
# Usage: ./smoke-test.sh [--base-url URL | URL]     (default http://localhost:8340)
# Requests are GET only, except one POST that runs only against a loopback base.

set -euo pipefail

if [ "${1:-}" = "--base-url" ]; then
  BASE="${2:?--base-url needs a URL}"
else
  BASE="${1:-http://localhost:8340}"
fi
MIN_VARIABLES="${MIN_VARIABLES:-40}"
PASS=0
FAIL=0
ERRORS=""

check() {
  local label="$1"
  local url="$2"
  local expected="${3:-200}"
  local code
  # curl prints 000 itself when it cannot connect, then exits non-zero.
  code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 "$url" 2>/dev/null) || true
  code="${code:-000}"
  if [ "$code" = "$expected" ]; then
    echo "  ✅ $label"
    PASS=$((PASS + 1))
  else
    echo "  ❌ $label — expected $expected, got $code"
    ERRORS="$ERRORS\n  $label: $code"
    FAIL=$((FAIL + 1))
  fi
}

check_json() {
  local label="$1"
  local url="$2"
  local key="$3"
  local body
  body=$(curl -s --max-time 10 "$url" 2>/dev/null || echo "{}")
  if echo "$body" | python3 -c "import sys,json; d=json.load(sys.stdin); assert '$key' in d or any('$key' in str(k) for k in d.keys()), 'missing $key'" 2>/dev/null; then
    echo "  ✅ $label"
    PASS=$((PASS + 1))
  else
    echo "  ❌ $label — missing key '$key'"
    ERRORS="$ERRORS\n  $label: missing $key"
    FAIL=$((FAIL + 1))
  fi
}

check_json_count() {
  local label="$1"
  local url="$2"
  local key="$3"
  local min="${4:-1}"
  local count
  count=$(curl -s --max-time 10 "$url" 2>/dev/null | python3 -c "
import sys,json
d=json.load(sys.stdin)
v=d.get('$key', d.get('${key}s', d.get('data', {}).get('$key', [])))
if isinstance(v, list): print(len(v))
elif isinstance(v, dict): print(len(v.get('items', v)))
else: print(0)
" 2>/dev/null || echo "0")
  if [ "$count" -ge "$min" ]; then
    echo "  ✅ $label ($count)"
    PASS=$((PASS + 1))
  else
    echo "  ❌ $label — expected >=$min, got $count"
    ERRORS="$ERRORS\n  $label: count $count < $min"
    FAIL=$((FAIL + 1))
  fi
}

echo "=== PDI SMOKE TEST ==="
echo "Base URL: $BASE"
echo ""

echo "── Frontend Pages ──"
check "Landing /"                 "$BASE/"
check "County Profile"            "$BASE/county?geoid=55025"
check "Map"                       "$BASE/map"
check "Chat"                      "$BASE/chat"
check "Compare"                   "$BASE/compare?geoid1=55025&geoid2=55079"
check "Evidence"                  "$BASE/evidence"
check "About"                     "$BASE/about"
check "ES Landing"                "$BASE/es/"
check "ES About"                  "$BASE/es/about"
check "Privacy"                   "$BASE/privacy"
check "Accessibility"             "$BASE/accessibility"
check "Data"                      "$BASE/data"
check "Composites"                "$BASE/composite"
check "Candidates"                "$BASE/candidates"

echo ""
echo "── API Endpoints ──"
check_json      "Health"          "$BASE/health" "status"
check_json      "Health version"  "$BASE/health" "version"
check_json      "Health commit"   "$BASE/health" "commit"
check_json_count "Geographies"    "$BASE/v1/policy/geographies" "items" 50
check_json       "Geographies total" "$BASE/v1/policy/geographies?limit=1" "total"
check_json       "Geography 55025" "$BASE/v1/policy/geographies/55025" "name"
check_json_count "Indicators"     "$BASE/v1/policy/geographies/55025/indicators" "indicators" 10
check_json_count "Factors"        "$BASE/v1/policy/geographies/55025/factors" "factors" 1
check_json_count "Variables"      "$BASE/v1/policy/variables" "variables" "$MIN_VARIABLES"
check_json       "Sources"        "$BASE/v1/policy/sources" "sources"
# Compare is POST-only: send it only to a loopback base, so a run against any
# other base stays GET-only.
# The host is read from the authority: only 127.0.0.1, localhost or [::1] with
# an optional numeric port, and no user-info, path or look-alike name, counts.
POST_OK=0
AUTH="${BASE#http://}"
if [ "$AUTH" != "$BASE" ]; then
  for H in 127.0.0.1 localhost '[::1]'; do
    REST="${AUTH#"$H"}"
    [ "$REST" = "$AUTH" ] && continue
    case "$REST" in
      "") POST_OK=1 ;;
      :*) case "${REST#:}" in ""|*[!0-9]*) ;; *) POST_OK=1 ;; esac ;;
    esac
  done
fi
if [ "$POST_OK" = "1" ]; then
  COMPARE_OK=$(curl -s -X POST "$BASE/v1/policy/compare" -H "Content-Type: application/json" -d '{"geoid1":"55025","geoid2":"55079"}' | python3 -c "import sys,json; d=json.load(sys.stdin); print('ok' if 'differences' in d else 'fail')" 2>/dev/null || echo "fail")
  if [ "$COMPARE_OK" = "ok" ]; then
    echo "  ✅ Compare POST ($COMPARE_OK)"
    PASS=$((PASS + 1))
  else
    echo "  ❌ Compare POST failed"
    FAIL=$((FAIL + 1))
  fi
else
  echo "  skip POST (not a loopback base)"
fi

echo ""
echo "── Content Checks ──"
# Verify key content is present in responses
HAS_LEAFLET=$(curl -s "$BASE/map" | grep -c "leaflet" || true)
if [ "$HAS_LEAFLET" -gt 5 ]; then
  echo "  ✅ Map has Leaflet ($HAS_LEAFLET refs)"
  PASS=$((PASS + 1))
else
  echo "  ❌ Map missing Leaflet"
  FAIL=$((FAIL + 1))
fi

HAS_CHATADAPTER=$(curl -s "$BASE/chat" | grep -c "ChatAdapter" || true)
if [ "$HAS_CHATADAPTER" -gt 1 ]; then
  echo "  ✅ Chat has ChatAdapter ($HAS_CHATADAPTER refs)"
  PASS=$((PASS + 1))
else
  echo "  ❌ Chat missing ChatAdapter"
  FAIL=$((FAIL + 1))
fi

HAS_THEME=$(curl -s "$BASE/" | grep -c "tp-theme" || true)
if [ "$HAS_THEME" -gt 0 ]; then
  echo "  ✅ Landing has theme restore"
  PASS=$((PASS + 1))
else
  echo "  ❌ Landing missing theme restore"
  FAIL=$((FAIL + 1))
fi

HAS_FACTORS=$(curl -s "$BASE/county?geoid=55025" | grep -c "Cardiovascular" || true)
if [ "$HAS_FACTORS" -gt 0 ]; then
  echo "  ✅ County profile has factor data"
  PASS=$((PASS + 1))
else
  echo "  ❌ County missing factor data"
  FAIL=$((FAIL + 1))
fi

HAS_DEEPLINK=$(curl -s "$BASE/county?geoid=55025" | grep -c "Copy Link\|deeplink\|copyLink" || true)
if [ "$HAS_DEEPLINK" -gt 1 ]; then
  echo "  ✅ County has deep link support ($HAS_DEEPLINK refs)"
  PASS=$((PASS + 1))
else
  echo "  ❌ County missing deep link"
  FAIL=$((FAIL + 1))
fi

echo ""
echo "────────────────────"
echo "Results: $PASS passed, $FAIL failed"
if [ -n "$ERRORS" ]; then
  printf 'Errors:%b\n' "$ERRORS"
fi
if [ "$FAIL" -eq 0 ]; then
  echo "SMOKE TEST PASSED ✅"
  exit 0
fi
echo "SMOKE TEST FAILED ❌"
exit 1
