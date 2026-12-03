#!/usr/bin/env python3
"""Check a PDI server against the API contract in docs/API.md.

The behaviour checked here is implemented in pkg/gateway/httpmw.go (CORS, caps, security headers),
pkg/gateway/errors.go (error shape and codes), pkg/gateway/plugin.go (routes) and cmd/pdi/serve.go
(health, readiness, chat).

usage: pdi-api-check.py http://127.0.0.1:8340 [--no-post]

GET, HEAD and OPTIONS run against any base. POST checks (composite rules, body caps, chat cap)
run ONLY when the base is a loopback address and --no-post is absent: never against production.
Prints one line per check and exits 1 if any failed.
"""
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else "http://127.0.0.1:8340"


def is_loopback(base):
    """True only for http://127.0.0.1, http://localhost or http://[::1] (any port), judged from the
    parsed host: no look-alike names (localhost.example, 127.0.0.1.nip.io), no user-info
    (http://localhost@other.example)."""
    try:
        u = urllib.parse.urlsplit(base)
        u.port  # raises ValueError for a port that is not a number in range
    except ValueError:
        return False
    return u.scheme == "http" and u.hostname in ("127.0.0.1", "localhost", "::1") and u.username is None and u.password is None


LOCAL = is_loopback(BASE)
POST_OK = LOCAL and "--no-post" not in sys.argv
PAUSE = 0 if LOCAL else 1.0
fails = []


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


opener = urllib.request.build_opener(NoRedirect)


def req(method, path, body=None, headers=None):
    time.sleep(PAUSE)
    data = None
    h = {"User-Agent": "pdi-contract-check"}
    if headers:
        h.update(headers)
    if body is not None:
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        h.setdefault("Content-Type", "application/json")
    r = urllib.request.Request(BASE + path, data=data, method=method, headers=h)
    try:
        with opener.open(r, timeout=40) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read()


def js(b):
    try:
        return json.loads(b)
    except Exception:  # noqa: BLE001
        return None


def check(name, ok, detail=""):
    print(("ok   " if ok else "FAIL ") + name + ((" :: " + str(detail)[:230]) if (detail and not ok) else ""))
    if not ok:
        fails.append(name)


def hget(h, k):
    for a, b in h.items():
        if a.lower() == k.lower():
            return b
    return None


INTERNAL = ("pgx", "SQLSTATE", "postgres", "panic", "goroutine", "runtime error", "dial tcp", ".go:", "sql:")

# --- health and lists
s, h, b = req("GET", "/health")
d = js(b) or {}
check("/health 200 with version and commit", s == 200 and "version" in d and "commit" in d, b[:200])

s, h, b = req("GET", "/v1/policy/geographies?level=county&limit=1")
d = js(b) or {}
check("counties: total 72, count 1", d.get("total") == 72 and d.get("count") == 1, {k: v for k, v in d.items() if k != "items"})
item = (d.get("items") or [{}])[0]
check("geography omits unknown lat/lon (never 0)", not ("lat" in item and item.get("lat") == 0) and not ("lon" in item and item.get("lon") == 0), item)

s, h, b = req("GET", "/v1/policy/geographies?level=tract&limit=1")
d = js(b) or {}
check("tracts: total 1542", d.get("total") == 1542, d.get("total"))

s, h, b = req("GET", "/v1/policy/geographies/55025/children?limit=500")
d = js(b) or {}
check("Dane children: 125 tracts", d.get("total") == 125 and len(d.get("items") or []) == 125, (d.get("total"), len(d.get("items") or [])))

for ep, key in (("policies", "policies"), ("evidence-cards", "cards")):
    s, h, b = req("GET", f"/v1/policy/{ep}?limit=1")
    d = js(b) or {}
    check(f"{ep}: count 1 and a real total (> 1)", d.get("count") == 1 and isinstance(d.get("total"), int) and d.get("total") > 1, {k: v for k, v in d.items() if k != key})

s, h, b = req("GET", "/v1/policy/policies?limit=1")
d = js(b) or {}
pol = (d.get("policies") or [{}])[0]
check("policies carry no jurisdiction or status fields", not any(k in pol for k in ("jurisdiction", "status", "status_date", "status_source_url")), list(pol.keys()))

s, h, b = req("GET", "/v1/policy/geographies/55025/lisa-profile")
d = js(b) or {}
check("lisa-profile: one analysis, distinct tracts <= 125", s == 200 and (d.get("total_tracts") or 0) <= 125 and "clusters" in d, d)
check("lisa-profile: carries analysis_id and analyses_available when it has data", (not d.get("clusters")) or ("analysis_id" in d and "analyses_available" in d), list(d.keys()))

s, h, b = req("GET", "/v1/policy/sources")
d = js(b) or {}
srcs = d.get("sources") or []
check("sources: sources_with_data present", isinstance(d.get("sources_with_data"), int), list(d.keys()))
check("sources: every source has status, variables, note", bool(srcs) and all(("status" in x and "variables" in x and "note" in x) for x in srcs), srcs[:1])
check("sources: status values are loaded|not_loaded|retired", all(x.get("status") in ("loaded", "not_loaded", "retired") for x in srcs), sorted({str(x.get("status")) for x in srcs}))
ej = [x for x in srcs if "ejscreen" in json.dumps(x).lower()]
check("sources: EJScreen is not listed as loaded", all(x.get("status") != "loaded" for x in ej), ej)

s, h, b = req("GET", "/v1/policy/variables")
d = js(b) or {}
vs = d.get("variables") or []
check("variables: each has levels_with_data", bool(vs) and all(isinstance(v.get("levels_with_data"), list) for v in vs), vs[:1])

# --- errors and 404s
s, h, b = req("GET", "/v1/policy/geographies/00000")
d = js(b) or {}
check("unknown geoid: JSON error with code, no internals", s in (400, 404) and "error" in d and "code" in d and not any(t in b.decode(errors="replace") for t in INTERNAL), b[:200])
s, h, b = req("GET", "/v1/policy/geographies?level=county&limit=999999")
d = js(b) or {}
check("limit above 10,000: 400 invalid_paging", s == 400 and d.get("code") == "invalid_paging", (s, b[:160]))
for q in ("limit=-1", "limit=abc", "offset=-1"):
    s, h, b = req("GET", f"/v1/policy/geographies?level=county&{q}")
    check(f"{q}: 400 invalid_paging", s == 400 and (js(b) or {}).get("code") == "invalid_paging", (s, b[:160]))
s, h, b = req("GET", "/v1/policy/geographies?level=county&limit=0")
d = js(b) or {}
check("limit=0: 200 with the route's default limit (50)", s == 200 and d.get("limit") == 50 and d.get("count") == 50, (s, {k: v for k, v in d.items() if k != "items"}))
s, h, b = req("GET", "/v1/nope")
check("/v1/nope: JSON 404", s == 404 and js(b) is not None, (s, b[:120]))
s, h, b = req("GET", "/no-such-page")
check("/no-such-page: HTML 404 page", s == 404 and b"<html" in b[:400].lower() + b, (s, hget(h, "content-type")))
s, h, b = req("GET", "/es/no-such-page")
check("/es/no-such-page: 404, not a served page", s == 404, s)
s, h, b = req("GET", "/es/static/styles.css")
check("/es/static/... is not served as a page", s == 404, s)

# --- HEAD, CORS, redirects, root files, static
for p in ("/", "/about", "/v1/policy/sources", "/static/styles.css", "/health"):
    s, h, b = req("HEAD", p)
    check(f"HEAD {p} = 200", s == 200, s)
s, h, b = req("GET", "/v1/policy/sources", headers={"Origin": "https://example.org"})
check("CORS * on read API", hget(h, "access-control-allow-origin") == "*", hget(h, "access-control-allow-origin"))
for src, dst in (("/explorer", "/"), ("/es/explorer", "/es/"), ("/composites", "/composite")):
    s, h, b = req("GET", src)
    check(f"{src} redirects 301 to {dst}", s == 301 and (hget(h, "location") or "").split("?")[0] == dst, (s, hget(h, "location")))
for p in ("/llms.txt", "/robots.txt", "/sitemap.xml", "/favicon.ico", "/privacy", "/accessibility", "/data", "/es/composite", "/es/data"):
    s, h, b = req("GET", p)
    check(f"GET {p} = 200", s == 200, s)
for p in ("/static/", "/static/lib/", "/static/composites/", "/static/crosswalks/"):
    s, h, b = req("GET", p)
    check(f"no folder listing at {p}", s == 404, s)
s, h, b = req("GET", "/static/styles.css")
etag, lm = hget(h, "etag"), hget(h, "last-modified")
check("static file has a cache validator", bool(etag or lm), (etag, lm))
if etag:
    s2, h2, b2 = req("GET", "/static/styles.css", headers={"If-None-Match": etag})
    check("static file revalidates with 304", s2 == 304, s2)
s, h, b = req("GET", "/static/tracts.geojson")
check("map boundary file is served", s == 200 and len(b) > 100000, (s, len(b)))

# --- Spanish head rewrite
s, h, b = req("GET", "/es/about")
t = b.decode(errors="replace")
check("/es/about: html lang=es", 'lang="es"' in t[:600], t[:200])
check("/es/about: canonical is the /es/ URL", 'rel="canonical" href="https://policydatainfrastructure.com/es/about"' in t, "")
s, h, b2 = req("GET", "/about")
t2 = b2.decode(errors="replace")
import re  # noqa: E402

ti = re.search(r"<title>(.*?)</title>", t, re.S)
ti2 = re.search(r"<title>(.*?)</title>", t2, re.S)
check("/es/about: Spanish title differs from English", bool(ti and ti2 and ti.group(1) != ti2.group(1)), (ti and ti.group(1), ti2 and ti2.group(1)))

# --- security headers
def csp_directives(h):
    out = {}
    for part in (hget(h, "content-security-policy") or "").split(";"):
        bits = part.strip().split()
        if bits:
            out[bits[0]] = bits[1:]
    return out


s, h, b = req("GET", "/")
cd = csp_directives(h)
scr = cd.get("script-src", [])
check("CSP home: script-src has 'self'", "'self'" in scr, scr)
check("CSP home: script-src has at least one 'sha256-' source", any(x.startswith("'sha256-") for x in scr), scr)
check("CSP home: script-src has no 'unsafe-inline'", bool(scr) and "'unsafe-inline'" not in scr, scr)
want = {"default-src": ["'self'"], "style-src": ["'self'", "'unsafe-inline'"], "img-src": ["'self'", "data:", "blob:"],
        "connect-src": ["'self'", "https://cloudflareinsights.com"], "object-src": ["'none'"], "base-uri": ["'self'"],
        "form-action": ["'self'"], "frame-ancestors": ["'none'"]}
missing = {k: v for k, v in want.items() if cd.get(k) != v}
check("CSP home: the other directives are unchanged", not missing, missing or cd)
s, h, b = req("GET", "/privacy")
scr = csp_directives(h).get("script-src", [])
check("CSP /privacy: script-src has no 'unsafe-eval'", bool(scr) and "'unsafe-eval'" not in scr, scr)

# --- wave-2 behaviour (docs/API.md)
ZERO = "00000000-0000-0000-0000-000000000000"
s, h, b = req("GET", f"/v1/policy/generate/narrative/{ZERO}")
check("narrative for an unknown analysis: 404 not_found with the documented message", s == 404 and (js(b) or {}).get("code") == "not_found" and (js(b) or {}).get("error") == "No analysis has that id.", (s, b[:160]))
s, h, b = req("GET", "/v1/policy/geographies/99999")
check("/geographies/99999: unknown geoid is 404 not_found with the documented message", s == 404 and (js(b) or {}).get("code") == "not_found" and (js(b) or {}).get("error") == "No geography has that GEOID.", (s, b[:160]))
for sub in ("children", "indicators", "ranks", "factors", "lisa-profile"):
    s, h, b = req("GET", f"/v1/policy/geographies/99999/{sub}")
    check(f"/geographies/99999/{sub}: unknown geoid is 404 not_found", s == 404 and (js(b) or {}).get("code") == "not_found" and (js(b) or {}).get("error") == "No geography has that GEOID.", (s, b[:160]))
    s, h, b = req("GET", f"/v1/policy/geographies/55025/{sub}")
    check(f"/geographies/55025/{sub}: a known geoid is 200", s == 200, (s, b[:160]))
s, h, b = req("GET", f"/v1/policy/analyses/{ZERO}/scores")
check("scores for an unknown analysis: 404 not_found with the documented message", s == 404 and (js(b) or {}).get("code") == "not_found" and (js(b) or {}).get("error") == "No analysis has that id.", (s, b[:160]))
s, h, b = req("GET", "/v1/policy/analyses")
rows = (js(b) or {}).get("analyses") or []
check("analyses: every row has a parameters object", bool(rows) and all(isinstance(r.get("parameters"), dict) for r in rows),
      [r.get("id") for r in rows if not isinstance(r.get("parameters"), dict)][:3] or "no rows")
row = rows[0] if rows else {}
s, h, b = req("GET", f"/v1/policy/analyses/{row.get('id', ZERO)}")
detail = js(b) or {}
check("analyses/:id: parameters is an object and equals the list row's", s == 200 and isinstance(detail.get("parameters"), dict) and detail.get("parameters") == row.get("parameters"), (s, row.get("parameters"), detail.get("parameters")))
check("analyses/:id: no computed_at field (docs/API.md lists none)", "computed_at" not in detail, list(detail.keys()))
s, h, b = req("GET", "/v1/policy/analyses")
check("analyses: ETag with Cache-Control no-cache", bool(hget(h, "etag")) and hget(h, "cache-control") == "no-cache", (hget(h, "etag"), hget(h, "cache-control")))
s, h, b = req("GET", "/v1/policy/geographies/55025/ranks")
check("ranks: no ETag and no Cache-Control (not in the docs' ETag table)", s == 200 and not hget(h, "etag") and not hget(h, "cache-control"), (hget(h, "etag"), hget(h, "cache-control")))
s, h, b = req("GET", "/v1/policy/variables")
vtag = hget(h, "etag")
check("variables: carries an ETag", bool(vtag), vtag)
s2, h2, b2 = req("GET", "/v1/policy/variables", headers={"If-None-Match": vtag or '"none"'})
check("variables: 304 with no body for a matching If-None-Match", bool(vtag) and s2 == 304 and not b2, (s2, len(b2)))
s, h, b = req("GET", "/v1/policy/geographies/55001950202")
check("a retired tract answers retired: true", (js(b) or {}).get("retired") is True, (s, b[:200]))

# --- this wave: variables fields, trailing-slash and page statuses (GET and HEAD only)
RANGE_OF = {"percent": "0-100", "%": "0-100", "percent_share": "0-1", "percentile": "0-1", "flag": "0/1",
            "count": "unbounded", "dollars": "unbounded", "$": "unbounded", "rate_per_100k": "unbounded"}
s, h, b = req("GET", "/v1/policy/variables")
vs = (js(b) or {}).get("variables") or []
check("variables: every row has variable_id equal to id", bool(vs) and all(v.get("variable_id") == v.get("id") for v in vs),
      [v.get("id") for v in vs if v.get("variable_id") != v.get("id")][:3] or "no rows")
bad = [(v.get("id"), v.get("unit"), v.get("value_range")) for v in vs if v.get("value_range") != RANGE_OF.get(v.get("unit"))]
check("variables: value_range matches the unit table (absent for per_1000_households, ratio, index)", bool(vs) and not bad, bad[:3])
s, h, b = req("HEAD", "/about/")
check("HEAD /about/ = 301", s == 301, s)
s, h, b = req("HEAD", "/v1/policy/sources/")
check("HEAD /v1/policy/sources/ = 301", s == 301, s)
s, h, b = req("GET", "/es/about/")
check("/es/about/ redirects 301 to /es/about", s == 301 and (hget(h, "location") or "").split("?")[0] == "/es/about", (s, hget(h, "location")))
s, h, b = req("GET", "/county?geoid=99999")
check("/county?geoid=99999: 404", s == 404, s)
s, h, b = req("GET", "/county?geoid=55025000100")
check("/county?geoid=<tract of a known county>: 200 with a robots noindex meta",
      s == 200 and re.search(rb'<meta name="robots" content="noindex"', b) is not None, s)
s, h, b = req("GET", "/county?geoid=55")
check("/county?geoid=55: 200", s == 200, s)
s, h, b = req("GET", "/narrative?geoid=99999")
check("/narrative?geoid=99999: 404", s == 404, s)
s, h, b = req("GET", "/narrative?geoid=abc")
check("/narrative?geoid=abc (malformed): 404", s == 404, s)
for g in ("55", "55025000100", "550250001001"):
    s, h, b = req("GET", f"/narrative?geoid={g}")
    check(f"/narrative?geoid={g} ({len(g)} digits): 200", s == 200, s)

# --- POST checks: local only
if POST_OK:
    cs = js(req("GET", "/v1/policy/geographies?level=county&limit=100")[2]) or {}
    geoids = [x["geoid"] for x in (cs.get("items") or [])]
    vs2 = [v["id"] if "id" in v else v.get("variable_id") for v in vs if "county" in (v.get("levels_with_data") or [])][:3]
    if len(geoids) >= 72 and len(vs2) >= 2:
        s, h, b = req("POST", "/v1/policy/composite", {"geoids": geoids, "variable_ids": vs2})
        d = js(b) or {}
        check("composite: 72 counties accepted", s == 200 and len(d.get("scores") or []) == 72, (s, b[:200]))
        s, h, b = req("POST", "/v1/policy/composite", {"geoids": geoids[:1], "variable_ids": vs2})
        check("composite: one geography refused (too_few_geographies)", s == 400 and (js(b) or {}).get("code") == "too_few_geographies", (s, b[:200]))
        s, h, b = req("POST", "/v1/policy/composite", {"geoids": [geoids[0]] * 5, "variable_ids": vs2})
        check("composite: duplicates do not count as geographies", s == 400 and (js(b) or {}).get("code") == "too_few_geographies", (s, b[:200]))
        s, h, b = req("POST", "/v1/policy/composite", {"geoids": [f"55{n:03d}000100" for n in range(1, 140)], "variable_ids": vs2})
        check("composite: more than 100 geographies refused", s == 400 and (js(b) or {}).get("code") == "too_many_geographies", (s, b[:200]))
        s, h, b = req("POST", "/v1/policy/composite", {"geoids": geoids[:5], "variable_ids": [f"v{n}" for n in range(30)]})
        check("composite: more than 25 variables refused", s == 400 and (js(b) or {}).get("code") in ("too_many_variables", "invalid_request"), (s, b[:200]))
        s, h, b = req("POST", "/v1/policy/composite", {"geoids": geoids[:60], "variable_ids": ["x" * 2000 + str(n) for n in range(25)]})
        check("composite: made-up variable ids refused with a small reply", s == 400 and (js(b) or {}).get("code") == "invalid_request" and len(b) < 1000, (s, len(b), b[:160]))
        s, h, b = req("POST", "/v1/policy/composite", {"geoids": geoids[:5], "variable_ids": vs2, "weights": {"not_a_variable": 1}})
        check("composite: unknown weight key refused", s == 400 and (js(b) or {}).get("code") == "unknown_weight_variable", (s, b[:200]))
    else:
        check("composite: could not build a test request", False, (len(geoids), vs2))
    # this wave: values stay inside the range their variable declares
    for level in ("county", "tract"):
        for rng in ("0-100", "0-1"):
            ids = [v["id"] for v in vs if v.get("value_range") == rng and level in (v.get("levels_with_data") or [])]
            outside = []
            n_vals = 0
            for i in range(0, len(ids), 100):
                s, h, b = req("POST", "/v1/policy/query", {"level": level, "limit": 10000, "variable_ids": ids[i:i + 100]})
                for it in (js(b) or {}).get("items") or []:
                    for ind in it.get("indicators") or []:
                        val = ind.get("value")
                        if val is None:
                            continue
                        n_vals += 1
                        lo, hi = (0, 100) if rng == "0-100" else (0, 1)
                        if val < lo - 1e-9 or val > hi + 1e-9:
                            outside.append((it.get("geoid"), ind.get("variable_id"), val))
            check(f"values at {level} level stay inside {rng} ({len(ids)} variables, {n_vals} values)", bool(ids) and n_vals > 0 and not outside, outside[:3] or (len(ids), n_vals))
    s, h, b = req("POST", "/v1/policy/query", {"level": "county", "limit": 1, "variable_ids": [f"made_up_{n}" for n in range(101)]})
    check("query: 101 distinct variable ids refused (too_many_variables)", s == 400 and (js(b) or {}).get("code") == "too_many_variables", (s, b[:160]))
    one = next((v["id"] for v in vs if "county" in (v.get("levels_with_data") or [])), None)
    s1, h1, b1 = req("POST", "/v1/policy/query", {"level": "county", "limit": 3, "variable_ids": [one]})
    s2, h2, b2 = req("POST", "/v1/policy/query", {"level": "county", "limit": 3, "variable_ids": [one] * 150})
    check("query: an id repeated 150 times (over the 100 cap) answers as once", s1 == 200 and s2 == 200 and b1 == b2, (s1, s2, len(b1), len(b2)))
    s, h, b = req("POST", "/v1/policy/generate/deliverable", {"geoid": "abc"})
    check("generate/deliverable: a malformed geoid is 400 invalid_request", s == 400 and (js(b) or {}).get("code") == "invalid_request", (s, b[:160]))
    s, h, b = req("POST", "/v1/policy/pipeline/run", {})
    check("pipeline/run without source: 400 invalid_request", s == 400 and (js(b) or {}).get("code") == "invalid_request", (s, b[:160]))
    s, h, b = req("POST", "/v1/policy/pipeline/run", {"source": "acs"})
    check("pipeline/run with source: 501 not_implemented", s == 501 and (js(b) or {}).get("code") == "not_implemented", (s, b[:160]))
    big = b'{"geoids": ["' + b"x" * 300000 + b'"]}'
    s, h, b = req("POST", "/v1/policy/composite", big)
    check("POST body over 262,144 bytes: 413 request_too_large", s == 413 and (js(b) or {}).get("code") == "request_too_large", (s, b[:160]))
    s, h, b = req("POST", "/v1/chat", {"message": "hi", "session_id": "t", "system_prompt": "x" * 70000})
    check("chat: prompt over 65,536 characters: 413 prompt_too_large", s == 413 and (js(b) or {}).get("code") == "prompt_too_large", (s, b[:160]))
    s, h, b = req("POST", "/v1/chat", {"message": "hi", "session_id": "t", "system_prompt": "short", "model": "evil/model", "provider": "x", "stream": True, "max_tokens": 999999})
    body = b.decode(errors="replace")
    check("chat: no internal error text in the reply", not any(t in body for t in INTERNAL), body[:200])
else:
    print("skip POST checks (not a loopback base, or --no-post)")

print(f"\n{len(fails)} failed" if fails else "\nAPI-CONTRACT-OK")
sys.exit(1 if fails else 0)
