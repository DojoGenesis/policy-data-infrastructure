# CHANGELOG — policy-data-infrastructure

> Format: `## YYYY-MM-DD` sections, newest first. Update after every work session.
> Include row counts for data loads and root causes for fixes.

## 2026-12-10 — improvement wave 4

Not deployed when this entry was written: production runs the commit that
`/health` reports.

`site:` The per-county descriptions (`/county?geoid=` and `/es/county?geoid=`, also in
og:description and twitter:description) are 160 characters or fewer in both languages for every
county, with the widest population figure (they were 165 to 174 in English and 193 to 202 in
Spanish): the county, then
poverty, income, housing cost burden, health and food access, each with its rank among the 72
counties, then the population. The 404 page carries `og:locale` `en_US` with `es_US` as the
alternate; a Spanish 404 gets `es_US`.

`frontend:` With enlarged text (up to 200%):
- the home page's insight cards: from 105% text, a row too long for its card wraps onto a second
  line instead of cutting the county name with an ellipsis;
- the home page's county grid takes fewer columns when a card would be narrower than the longest
  county name word, so 'Condado' and 'Trempealeau' are no longer broken without a hyphen;
- the compare scoreboard's columns are never narrower than its longest word plus the stat's
  padding on screens 320 px and wider, which removes the breaks without a hyphen just below its
  large-text threshold. With a browser minimum font size of 20 px it shows one column on screens
  up to 394 px instead of pushing the page sideways; on wider screens a stat word can still break
  there (TODO). Where one column is about as narrow as the longest stat word (200% text on screens
  up to 298 px, 175% up to 271 px), stat words of 10 or more letters may hyphenate at a syllable,
  never within 4 letters of either end, even where they would fit;
- the composite page's filter bar wraps instead of pushing the direction select past the screen;
- the composite and accessibility page titles hyphenate only with enlarged text, and only with
  limits on where a word may break.

The county page's indicator dashboard scrolls in a named, focusable region ("Indicator dashboard",
"Panel de indicadores"). At the default text size nothing changes at 320 to 1440 px, in Chrome or
WebKit, English or Spanish, light or dark.

`docs:` Comments in `tokens.css` and two Go files no longer carry internal ticket ids.

## 2026-12-02 — improvement wave 3

Branch `improve/pip-281-wave3`. Not deployed when this entry was written: production runs the
commit that `/health` reports.

`http:` A county page answers 404 for a malformed geoid or one outside Wisconsin's county table
(a tract geoid is checked by its county part, and the state code 55 opens the state view). A
brief page answers 404 for a malformed geoid or a five-digit geoid that is not a Wisconsin county.
`/es/` paths with a trailing slash redirect like the English ones, and a HEAD request to a
trailing-slash path gets 301 like GET (it got 307).

`api:` The variables catalog adds `variable_id` (equal to `id`) and `value_range`. `POST /query`
and `POST /compare` drop repeated variable ids and vintages and refuse more than 100 variable ids
or 20 vintages. `/generate/deliverable` escapes the caller's title in the brief's `<title>` and
answers 400 for a malformed geoid. A brief with one profile uses the singular ("profiles 1
neighborhood") and no longer calls the place one of the neighborhoods selected from itself; briefs
show no empty tier badge and caption the indicator table.

`site:` `/narrative?geoid=` for a county that has a stored county brief (other counties keep the
generic head) and `/compare?geoid1=&geoid2=` for two different counties get their own title,
canonical address, `og:url` and hreflang links from the server; the description stays the page's
own. Before scripts run, the county page has one h1 (the others sit in inert templates), and it
already holds the county name. Spanish pages other than the 404 carry `og:locale` `es_US` with
`en_US` as the alternate. Every page head other than the 404's has og:title, og:description,
og:type, og:url and og:image, and every title is 20 to 60 characters. Spanish descriptions are 160
characters or less, except on the per-county pages, whose server template gives 175 or more
(Dane's is 195). On Spanish pages the footer's Madison Equity Data link now points to the Spanish
site (`lang-toggle.js` sets it). `og-card.html` (the source of the share image) leaves the
embedded frontend and lives in `scripts/`. `llms.txt` and the web manifest list only what exists,
with 192 and 512 px icons. The data page has one Dataset JSON-LD block: its name, description,
coverage and license come from the page's own text, and its distribution points at the
geographies API.

`frontend:` The county search on the home, compare and composite pages lists nothing for
punctuation-only queries, and on Spanish pages a half-typed English county name matches. The
composite share link carries the weights (`w=`) and opens on the result, and a catalog failure
shows the HTTP status or a translated sentence instead of raw browser text, without the "no
variables match your filter" line. (A narrower chart grid that fit six sensitivity charts in one
row at 1280 px was reverted: their text fell to about 8 px.) The compare page reserves the results
area while it loads. Tables on the county, compare, evidence, about, data and map pages have
captions. The county page's key-measures and composite-contribution tables and the three evidence
detail tables scroll in named, focusable regions; the county indicator dashboard's scroller is
still unnamed. The map has an accessible name and description and moves focus into the tract
panel and back. The evidence page shows one result
count at a time; the candidates banner shows as soon as the race metadata loads, with real source
links. The featured-county card puts its button under the stats, and the Spanish county grid has
even rows from 701 to 1100 px. With enlarged text (up to 200%), the home page, compare pickers and
scoreboard, candidates titles and chips, map legend, chat suggestion chips and county figures wrap
inside the page instead of pushing it sideways. At the default text size no page hyphenates a word
at 320 to 1280 px, in Chrome or WebKit, English or Spanish, as after wave 2. Inline
scripts with an ignored `defer` became plain scripts. The service worker cache is version 4.

`docs:` `smoke-test.sh` honours its documented flag, sends no unguarded POST and checks a real
floor for the variables count; `deploy/OPERATIONS.md` no longer calls it read-only. CI checks
gofmt, `go mod tidy -diff` and shellcheck and runs the race detector on `pkg/gateway` and
`cmd/pdi`. Locally, `make fmt-check` (also run by `make lint`) and a pre-commit hook cover gofmt
only; the hook rewrites files. `lychee.toml` sets up
a manual external-link check that does not gate CI. `docs/API.md` explains the `/sources` counts,
`variable_id` and `value_range`, and this wave's status changes, and `scripts/pdi-api-check.py`
checks them. New tests cover list totals under filters, upper-case analysis ids, the request cap
before the prompt cap and `sources_with_data`, and `cmd/pdi/frontend_html_test.go` checks three
markup rules on every embedded page (no inline script with `defer` or `async`, no `<style>` inside
`<main>`, no `<a>` without an href). `golang.org/x/net` is v0.62.0, and every Go file is gofmt
clean.

## 2026-12-01 — improvement wave 2

Branch `improve/pip-269-wave2`. Not deployed when this entry was written: production runs the
commit that `/health` reports.

`http:` Each page gets its own Content-Security-Policy: inline scripts are allowed by their
sha256, scripts have no `'unsafe-inline'`, and `'unsafe-eval'` stays only on pages that use Alpine
(`pkg/gateway/site.go`). `Cross-Origin-Opener-Policy` is sent. Read-only `/v1/policy` GETs carry an
ETag and answer 304; catalog routes add `Cache-Control: public, max-age=300` and the analyses
routes `no-cache`. Every GET and HEAD answer of the API carries `Access-Control-Allow-Origin: *`.
A panic under the ETag wrapper reaches the client as 500.

`api:` `GET /analyses` rows and `GET /analyses/:id` carry `parameters` as an object. Geography
answers mark retired tracts (`retired`, `retired_at`). Unknown geography ids answer 404 on the
indicators, ranks, factors and LISA-profile routes; unknown analyses answer 404 on scores and on
the narrative. `county_fips` is honoured on `/geographies` and `POST /query`; bad booleans and
paging are refused with 400.

`site:` `/county?geoid=` and `/es/county?geoid=` get their own title, description, canonical and
hreflang from the server, and `sitemap.xml` is generated at start with the 72 county pages in both
languages (170 URLs).

`frontend:` County and compare tables sort from the keyboard and become cards on phones; values
show at headline precision with source and year; both pages have Download CSV and Copy citation,
and the compare page's CSV, citation and title always describe the comparison shown. The map opens
on a county from `?geoid=` and starts loading its geometry earlier. Evidence cards open from the
keyboard, show Spanish key findings on Spanish URLs (`evidence_cards.es.json`, 70 cards, figures
equal to the English), and keep the unit with each value. Spanish pages use "Condado de X", one
number format and sentence-case headings, and no longer paint their first block in English. The
first block of each page enters with CSS only; the phone header collapses before first paint. The
six About videos are re-encoded to 720p with poster images.

`docs:` `docs/API.md` is an API reference checked against the server by
`scripts/pdi-api-check.py` (91 read-only checks). `scripts/pdi-smoke.js` loads every page in a
real browser in English and Spanish. `deploy/pdi-deploy.sh` is a staged deploy with a health gate
and a rollback stage; `deploy/pdi.service` defaults to loopback; `deploy/OPERATIONS.md` describes
the supported setup. CI gains a job that runs the database tests against a PostGIS service.

## 2026-11-30 — audit fix set, whole change (deployed 2026-11-30)

Branch `fix/pip-267-audit` (38ff034), deployed 2026-11-30. This entry summarises every
part; the next entry down gives the data, docs and deploy detail.

`store:` Migrations now go through a `schema_migrations` ledger (`pkg/store/migrate.go`),
serialised by an advisory lock, so `pdi serve` stays safe to start on its own and `pdi migrate up`
reports what it applied or adopted. Databases migrated before the ledger existed are adopted, not
re-run. There are 23 up-migrations. New `021_seed_state` records the hash of each embedded seed
file; the evidence-card seeder replaces the whole table when the embedded
`evidence_cards.json` changes (before, any existing row stopped it, so corrected wording never
reached the database). New `022_lisa_relabel_from_quadrant` recomputes stored LISA cluster labels
from the stored quadrant code. Paging is validated in the store (`ErrInvalidPaging`); evidence
cards have a count query; the county LISA profile describes one analysis and counts distinct tracts.
`go.mod` moves to Go 1.26 with toolchain go1.26.11 and newer pgx, x/net, x/crypto, x/sys, x/text,
x/sync and quic-go.

`http:` One error shape on every API error, `{"error": "...", "code": "..."}`, with no database or
internal text in a reply (`pkg/gateway/errors.go`). HEAD works wherever GET does. JSON POST bodies
are capped at 256 KiB (413 `request_too_large`), and `limit` and `offset` are validated (400
`invalid_paging`). Composite requests need 2 to 100 geographies and 2 to 25 variables. Responses
carry a Content-Security-Policy, Permissions-Policy and nosniff. List endpoints return a real
`total` beside `count`; unknown `population`, `lat` and `lon` are left out instead of 0;
`/sources` reports each source's status from the database and `/variables` the levels that hold
data. Percentile columns store a percentile, not the raw score. Chat: the server pins provider,
model, `max_tokens` and `stream:false`, caps the prompt and ignores any other client field, and
the natural-language lane is mounted only when an operator switches it on and gives it a daily
budget. The client address is taken from `X-Forwarded-For` through loopback only, and
`CF-Connecting-IP` is honoured only when the hop is a Cloudflare range. `PDI_ENV=production`
refuses the built-in development database string, and `PDI_HOST` sets the bind address. Runs left
"running" by a stopped process are failed after an hour. Video captions are computed from the
database (no hard-coded state averages or invented scores).

`pages:` One page table serves every route and its `/es/` twin (Spanish title, description,
canonical and hreflang links); unknown paths get a real 404 page; `/explorer` and `/composites`
redirect permanently; `/llms.txt`, `/robots.txt`, `/sitemap.xml` and `/favicon.ico` are served;
static files carry an ETag and a cache policy, and `Last-Modified` when the build date is baked in.
New shared `nav.js`, the language switch follows the URL, the old explorer files are removed, and
`og-card.png`, `apple-touch-icon.png` and `counties.geojson` are added. Page wording was revised in the same change, with English and Spanish together.

`legal:` New pages `/privacy`, `/accessibility` and `/data` (sources, license, how to cite,
corrections), each in English and Spanish, and the shared footer links to them.

`ops:` See the deploy-file paragraph below. In this round the migrate step in
`deploy/OPERATIONS.md` no longer puts the environment file on a command line (the old form wrote
every production secret to the auth log and to `ps`): it loads the file inside the target process
through `systemd-run -p EnvironmentFile=`, with a root-only shell fallback that drops to the
service user. The documented build and the Dockerfile now bake the build date. The unit runs as
`User=pdi`, and the example Caddyfile matches Caddy 2.6.2 (no `trusted_proxies`, no
`client_ip_headers`) and keeps the `www` redirect to the apex.

`data:` The Zohran Mamdani policy file's `status_source_url` now points at the Al Jazeera report
of the January 1, 2026 swearing-in (the same article `crosswalks/candidates_meta.json` cites)
instead of the general mayor's-office page.

Not run when this was written: `systemd-analyze`, `caddy validate`, `docker build`.

## 2026-11-30 — detail: data, docs and deploy files (deployed 2026-11-30)

Branch `fix/pip-267-audit`, deployed 2026-11-30. This entry covers the data, documentation, CI and deploy-file
part of the fix set; the store, HTTP and page changes are recorded by their own tracks.

`fix:` **The /map page was blank on the live site.** `cmd/pdi/frontend/tracts.geojson`
and `counties.geojson` were ignored by the `*.geojson` rule in `.gitignore` and never
committed, so every build except the one on the author's machine lacked them.
`.gitignore` now excepts exactly those two paths. New `cmd/pdi/frontend_assets_test.go`
walks the embedded frontend and fails if any `/static/...` path used by an HTML, JS or
CSS file is missing, or if either boundary file is. Proven both ways: with `tracts.geojson`
moved away it fails and names the file; restored, it passes. New `.dockerignore` keeps
`.env`, virtual environments and local binaries out of the image build.

`data:` **The two boundary files carried the old wrong housing cost burden.** Recomputed
from the Census API (ACS 2020-2024 5-year, tables B25106, B25070, B25091) with the repo's
own code (`ingest/lib/cost_burden.py`). Control first: every other property in both files
equals the API value (0 mismatches over 1,542 tracts and 72 counties). Then only
`pct_cost_burdened` and `pct_severely_cost_burdened` were replaced; property names,
features and geometry are unchanged. Dane County 31.3 (was 44.6), Milwaukee County 35.3
(was 52.8), Wisconsin 26.4. Tract 55025003200 54.8 (was 96.0, which equalled its renter
share). 3,036 tract values and 143 county values changed; 18 tracts have no burden value
(the Census gives none), as before.

`fix:` **LISA cluster labels were mis-mapped in the Python generator.** `analysis/spatial_lisa.py`
read esda's quadrant codes as 1 HH, 2 LL, 3 HL, 4 LH. esda documents `Moran_Local.q` as
1 HH, 2 LH, 3 LL, 4 HL (esda 2.9.0 source, `moran.py`); a small run on a lattice with known
quadrants returned the same codes. The mapping is corrected and still writes the raw
`quadrant` code. Only the generator changed here; stored rows are recomputed from the
stored code by a database migration that belongs to the store track.

`fix:` **Evidence cards named two counties but quoted one county's number.** Wording only:
every field name, every number and all 70 `policy_id` values are unchanged (checked by
script: 2,473 numeric values identical; the only digits removed from any sentence are the
"$20" in two minimum-wage sentences). Each sentence now names the measure, quotes the
first-ranked county's own value where it quotes one, calls the average "the average
across Wisconsin's counties (unweighted)" instead of "statewide mean", drops the "ACS ACS"
doubling and the CDC no-healthcare-access phrase (its values were null), and says when a
measure is only a stand-in for the policy's subject. The generator
(`analysis/evidence_cards.py`) has the same wording. The file was repaired in place, not
regenerated, because the generator's input tables are not in the repository. The cards
still share only 38 distinct sentences.

`fix:` **References.** `research/references.csv` and its embedded copy (identical): working
SKATER link; the ICE entry now has its DOI (Krieger et al. 2016); the OMB standard links to
the Federal Register notice (89 FR 22182) instead of a blog. Four key findings that went
beyond their sources were reworded after reading the abstracts (rows 4, 11, 18, 20); row 18's
year is 2012, not 2013.

`fix:` **llms.txt and site-manifest.json described another project** (a data-viz template
with example.com links). Both now describe PDI: Wisconsin only, the real routes, the API base,
the license and the company.

`data:` **Policy files.** Both CSVs gain `jurisdiction`, `status`, `status_date` and
`status_source_url` columns after the existing twelve (the loaders accept extra columns;
row counts 70 and 15 and all ids unchanged). Francesca Hong: lost the August 11, 2026
Democratic primary. Zohran Mamdani: New York City, took office January 1, 2026. The 15
Mamdani rows' `geographic_scope` changes from `statewide` to `citywide`, because the page
printed `statewide` for New York City positions. No page reads the new columns yet.

`fix:` **CDC PLACES ingest.** `ingest/fetch_cdc_places.py` said its dataset was the 2023
release; it now holds the 2025 release. CDC keeps the current release at the same dataset id
and moves older ones to new ids, so there is no release-specific id to pin to yet. The script
now reads the dataset's published name first and stops unless it says "2025 release". The
stored key stays `CDC-PLACES-2023`; the comment now says it is a storage key and that people
see "CDC PLACES, 2025 release (2023 survey data)".

`ops:` **Deploy files.** `deploy/pdi.service` gains sandboxing, a memory limit and a start
limit so a crash loop stops. New `deploy/backup-native.sh` with a service and a daily timer
for the native PostgreSQL install (verified dump, atomic rename, pruning, optional offsite
hook); the old `backup.sh` is marked Docker-only. New `deploy/Caddyfile.example` serves the
site hostnames only to Cloudflare's published ranges (fetched 2026-11-30). New
`deploy/OPERATIONS.md`: confirming a deploy from `/health`, rollback, monitoring, logs,
restore, locking the origin, and the two traps from this audit. `Dockerfile` uses
`golang:1.26-alpine`, a non-root user and a health check; `docker-compose.yml` has no
default database password and publishes Postgres and the app on 127.0.0.1;
`deploy/seed.sh` has no default host. Not run: `systemd-analyze`, `caddy validate`, a real
`pg_dump` (the backup script's logic was exercised with stand-in `pg_dump` and
`pg_restore`), `docker build`.

`ci:` New workflow `.github/workflows/govulncheck.yml` (pinned `govulncheck` v1.9.0; on push,
pull request and weekly) and `.github/dependabot.yml` (Go modules and GitHub Actions,
weekly). On the working tree with the dependency changes from the store track, govulncheck
reports no reachable vulnerabilities.

`docs:` **Public repository clean-up.** Removed the production server address, SSH key
names, personal home-directory paths, development database login strings and grant amounts
from `CLAUDE.md`, `STATUS.md`, `TODO.md`, this file, `handoffs/`, the agent handoff folders and
`research/`. They remain in git history. `docs/CNAME` is deleted and the two GitHub Pages
documents carry an archive note. `README.md`, `STATUS.md`, `TODO.md` and `CLAUDE.md` were
brought in line with commands run on 2026-11-30 (Wisconsin only, TresPies LLC, Go 1.26, the
fixed Makefile note removed).

## 2026-09-30 — housing cost burden read the wrong B25106 cells

`fix:` **`pct_cost_burdened` was low-income burdened owners plus every renter household.**
B25106 is split by income bracket; the code treated `_006/_010/_024/_028` as "owner
burdened / owner severe / renter burdened / renter severe". Their real labels (verified
against the 2023 and 2024 metadata endpoints) are owner <$20K 30%+, owner $20-35K 30%+,
**the renter-occupied total**, and renter <$20K 30%+. So the indicator tracked renter share
(Dane tract 32: 96.0% "burdened" = 96.0% renter-occupied), and "severe" was two unrelated
bracket cells — B25106 has no 50% cut at all.

- New `ingest/lib/cost_burden.py`: the one place the cells are named, each pinned to its
  official label. 30%+ = all ten "30 percent or more" cells; denominator = households with a
  computed ratio (B25106_001 minus _023/_045/_046). Severe (50%+) now from B25070_010 +
  B25091_011/_022 over their computed totals. Cross-check: B25106's 30%+ count equals
  B25070+B25091's exactly, same denominator, for WI/Dane/Milwaukee/Florence (2023 and 2024).
- `analysis/fetch_wi_counties.py`, `fetch_wi_tracts.py` use it. Re-run at ACS 2024: only the two
  burden columns changed (72/72 counties, 1,521/1,542 tracts; nulls unchanged at 18).
  Dane 44.6 -> 31.3, Milwaukee 52.8 -> 35.3, Florence 16.5 -> 20.3; statewide 26.4.
- `pkg/datasource/acs.go`, `ingest/fetch_acs.py`: renter slots 1-5 were `_024.._040` (slot 1 =
  renter total, $75K+ cell missing); now `_028.._044`. `TestACSCostBurdenCells` pins them.
- `ingest/tests/test_cost_burden.py`: label mapping offline + against the live metadata API.
- Atlas bundle: severe indicator now cites `B25070+B25091`.
- Deployed to production: binary `v0.1.0-173-g3ddac10` (the previous build was kept for
  rollback). Homepage cost-burden card verified live (Milwaukee 35.3%).
- `data:` **Prod ACS re-ingest** with the fixed adapter (`pdi fetch --sources acs-5yr`): WI counties at ACS-2024-5yr (1,368 rows) and ACS-2023-5yr (1,368 rows), and
  WI tracts at ACS-2024-5yr, county by county (29,298 rows, 72/72 counties, 0 failures). All
  32,034 ACS rows rewritten in place, none added or lost; tract MOEs 29,242 (unchanged); the 2023
  county rows gained MOEs. Indicator metadata now names each income bracket. Checked via the API:
  Dane `renter_cost_burden_30pct_1` 107,847 -> 14,263; tracts 1 / 14.05 / 24.02 sum to 428 / 750 /
  412 burdened households, matching data.census.gov. A CSV backup of every pre-change ACS row was
  taken first (session-local, not in the repo).
- Removed the orphan prod variables `cost_burdened` and `severely_cost_burdened` from
  `indicator_meta` (no producer in this repo or its history; zero indicator rows, checked inside
  the deleting transaction).
- `docs/index.html` (April report): the FH-HSG-001/003 cards recomputed at ACS 2019-2023
  (Milwaukee 35.2, Dane 30.2, county mean 23.5). Pages builds it, but the custom domain routes to
  the Go app, so that copy is not publicly served.

## 2026-08-09 (cont.) — chat answers data questions from the dataset

The chat page now tries the deterministic grounded engine BEFORE the
Gateway prose lane. The Intent is built client-side from the vocabulary
`/v1/policy/chat/schema` publishes and POSTed to `/chat/query`, which
executes it against the live database and returns a cited answer whose
every figure came out of a query — no model, no spend, no Gateway round
trip, and it keeps answering when the Gateway does not. (The 502 that
prompted this was a Gateway request severed by a deploy; "which county
has the highest poverty rate" never needed that lane.)

Matching is conservative by design — unrecognised shapes fall through to
prose, because a confidently wrong Intent answers a question nobody
asked. **"best" and "worst" are deliberately unmapped**: direction orders
the VALUE, not its goodness (the highest poverty rate is the worst
place), a distinction pkg/grounding/intent.go keeps out of the schema on
purpose.

Verified in the page and on prod: rank (Menominee 21.7%), rank+limit
(top 5 uninsured — Clark 22.5%), lookup (Dane 10.6%), compare (Dane vs
Milwaukee, +6.6%), threshold (above 15 → 4 counties), distinctive-token
match ("highest obesity" → cdc_obesity), aggregate (median household
income). Both declines correct: the policies question and "best county"
route to the Gateway.

Schema now publishes `planner_configured` so the NL grounded lane is
only attempted where a planner exists. On a server with none, set
`OPENROUTER_API_KEY` (or `OLLAMA_BASE_URL`) in the service's environment and
natural-language data questions start being grounded too, with no code
change. The structured lane above needs no model at all.

Also fixed: `_emitAnswer` emits one chunk with no timers. Simulated
typing is theatre for an answer already in hand, and background tabs
clamp setTimeout to ~1/second, so a 33-chunk "stream" took 33 seconds
unfocused — observed during verification and briefly mistaken for a
truncation bug.

## 2026-08-09 — the chat 502, settled: a deploy was killing live requests

Operator reported a chat 502 whose body was a Cloudflare HTML error page.
The chat backend was never at fault. Caddy's log holds exactly ONE 502 for
the night and it is that request:

    23:29:41  POST /v1/chat  (18,749-byte body, referer
              /chat?q=Which policies target the highest-burden counties?)
    23:30:17  systemd: Stopping pdi.service   <- the composite/correlation deploy
    23:30:17  caddy: EOF, duration 36.07s, status 502

PDI itself answered /v1/chat 200 twice that same hour (17.19s and 11.92s)
and the chat gateway returns 200 — so the failure was mine, not the
lane's. **Root cause (`f58b4d8`): the graceful shutdown was cosmetic.**
ListenAndServe returns http.ErrServerClosed the instant Shutdown begins,
so the fire-and-forget drain goroutine never mattered: runServe returned,
main exited, and the process was gone **0.2 seconds** after SIGTERM with a
request mid-response — client truncated at 865,208 of 1,874,791 bytes
(curl exit 18). The 10s window in the source never existed at runtime.

Fixed by waiting on the drain and sizing it to measured work (chat runs
12-36s) — 45s, inside the unit's 90s TimeoutStopSec. An idle server still
exits at once, so ordinary deploys stay fast. Same probe after: process
lives 45.2s. **Verified on production through a live `systemctl restart`:
client received the full 1,874,791 bytes, exit 0, journal reads "drain
complete; no requests were interrupted."**

Because Shutdown closes the listener first, a long drain widens the window
where NEW connections are refused, so the edge got the complement:
`lb_try_duration 10s` / `lb_try_interval 500ms` on both PDI reverse_proxy
blocks (Caddyfile backed up, validated, reloaded — not restarted). Dial
retries bridge the restart gap and cannot replay a streaming request,
which is exactly why the server-side drain had to be the real fix.

## 2026-08-08 (late) — one PLACES set, one label, county factor profiles live

### PLACES alignment (`10cb81f`, migration 020)
Local and prod had drifted to different measure subsets (local BINGE-not-
PHLTH, prod the inverse) with different vintage labels ('CDC-PLACES-2023'
vs bare '2022') — same release, two load-day histories. Canonical set is
now the 9-measure union under the cdc_* vocabulary and one label; the
loader's cdc_places_* id scheme (a third vocabulary in waiting) and the
bogus SMOKING measureid (silently fetched zero rows) are gone. Both
environments verified 13,725 rows at CDC-PLACES-2023; spot check
identical to the decimal (tract 55025000100 cdc_binge = 21.3 both).

### County Factor Profiles (`10cb81f`, ADR-015 Proposed)
factor_rollup run type: population-weighted rollups of tract factor
scores, CI + coverage in loadings_json, withheld under threshold,
'-popw' vintage suffix, one live generation enforced, re-established by
the launch warm. Forced model v2 en route: the v1 feature set's 1-mile
low-access share exists only for FARA's urban universe — complete-case
cost 290 tracts and withheld Dane at 79.2% coverage. v2 drops the
structurally-holed feature (1,525 tracts scored, was 1,235) and bumps
the vintage BECAUSE the rollup cache key carries it — an unbumped model
revision would cache-hit forever. Dane publishes: cardiovascular-
metabolic −1.26 (p0 — healthiest county statewide), mental-health &
health-access −0.28 (p21), identical numbers on prod. Warm on prod:
2 current, 9 queued, 0 skipped — the binge rollup no longer skips.

## 2026-08-08 (night) — the county explorer tells the truth

Operator directive: validate and fix the explorer page — dashboard wiring,
segregation/reliability, a clearer factor chart, spatial cache at launch.
Every defect audited in the rendered page against live data before any fix
(commits `9253b79` + `44f5aa8`).

### Indicator Dashboard (`9253b79`)
- State Rank was literally `return 50` — every row rendered 50%. New
  `GET /geographies/:geoid/ranks` computes percent_rank over same-level
  peers in one window query; absent ranks render "—", never a number.
- Reliability badges were "—" everywhere while the data sat in both
  tables: QueryIndicators' latest-view branch still hardcoded cv=NULL /
  reliability='' from before migration 014 gave the view those columns.
  Plus read-time derivation for MOE-only rows (all Python loads), from
  pkg/stats' one tested CV formula.
- "±-555,555,555" in the MOE column: Census annotation sentinels stored
  raw by the Go adapter — parseValue now drops the whole family;
  migration 018 repairs stored rows AND the cv/reliability that had been
  derived FROM sentinels (a LOW badge with no margin = garbage laundered
  into a badge); display keeps a belt.
- The header's source list was hand-written fiction (named EPA EJScreen:
  zero rows; omitted CDC SVI). Now derived from what actually loaded.

### Segregation + reliability panel (`44f5aa8`)
New `dissimilarity` run type (Massey & Denton D per county over tracts,
paired-bootstrap CI, <3-tract counties withheld). The panel's loader had
read analyses[0] and guessed pairs by score order — both pairs rendered
the same D; it now matches strictly on details.group_pair across all
dissimilarity analyses. Verified: Dane B-W 0.503 / H-W 0.373, in line
with published Madison-metro values. Reliability Distribution chart
lights up from the now-real badges (16 High / 13 Unknown for Dane).

### Factor Profile (`44f5aa8`)
Vertical diverging z-score columns (shared zero line, |z| capped at 3,
score above / percentile below each column). The permanent empty state
had a root cause: factor_analysis_db.py's feature lists named ids that
never existed (usda_lila, usda_snap_authorized, cdc_phlth) — the source
intersection was always empty. Rewired to the live vocabulary (USDA
counts as shares of FARA's own population); EFA yields two interpretable
factors — health-access deprivation, cardiovascular-metabolic — and
2,470 tract scores are loaded. County-level factor scores stay
deliberately absent (averaging tract factors is the D6 sin); the empty
state says so. Migration 018 also deleted prod's 144 naive county factor
rows — the deleted SQL script's persisted output, still serving.

### Launch-time analyses warm (`44f5aa8`)
WarmAnalysesCache at serve boot: both dissimilarity pairs + tract_rollups
for the 8 CDC PLACES variables resolve vintages fresh and enqueue on
cache miss. Advanced data → new key → recompute; unchanged → hit, free.
PDI_WARM_CACHE=off disables. LISA stays Python-only (TODO; Monday).

Gates: build/vet/test 11/11 ✓ · layout-check pending at write time (see
STATUS) · zero console errors on the county page · verified in the
rendered page: real varied ranks, badges with margins, distinct D pairs,
vertical factor columns at exact heights (z=2.75 → 91.6% of half-track).

## 2026-08-08 (evening) — the crosswalk, USDA, and the agent grounded in the live DB

Continuing the original vision (operator directive): more data, real
research, and the chat agent given access to all of it. Commits
`08e7e0a` + `b1ebd17`, deployed to production the same evening.

### 2010→2020 tract crosswalk — ADR-014 OQ6 resolved (`08e7e0a`)
Operator chose the crosswalk over county-only or identifier-matching.
`ingest/build_tract_crosswalk.py` derives population-weighted tract
weights from the Census t10t20 block relationship file (291,335 WI
intersections) + 2010 block populations (dec/sf1, 253,096 blocks).
Gates all pass: exact 1,409→1,542 coverage, weights sum to 1 at machine
epsilon, population conserved to the person — 5,686,986, the official
2010 WI count, reproduced from raw blocks. Artifact committed at
`data/crosswalks/wi_tract2010_tract2020.csv` (2,157 pairs) with
provenance sidecar. NHGIS's refined TDW files turned out to sit behind
an IPUMS login (the asset host serves an HTML shell with HTTP 200 for
every unauthenticated path — caught by content-checking, the CDC-SVI
trap's sibling); an IPUMS account joins Monday's signup list and swaps
weights in place.

### USDA FARA loaded at last — through the crosswalk (`08e7e0a`)
`fetch_usda_food.py` rewritten: aliases pinned one-source-per-target to
exact FARA 2019 columns (the old table let counts and shares race for
the same output), counts allocate across the crosswalk, designation
flags become population shares with metadata that says so, county rows
computed boundary-stable. FARA's literal "NULL" strings now register as
null — the audit had reported 0% on lapop10, an 85%-sparse-by-design
rural measure. **Loaded local + production: 6,438 rows × both levels, every
count conserved exactly; usda_food_population reconciles to 5,686,986
through two independent paths.**

### The agent grounded in the live database (`b1ebd17`)
`grounding.LoadFromStore` builds the engine's Dataset from the store:
every indicator with data, county + tract, per-indicator vintages,
per-source citations, 5-minute-TTL snapshot behind an atomic engine
swap. Two engine fixes riding along: citations carry the indicator's
own vintage (four sources, four vintages — one dataset-wide claim would
be fiction), and 0–1-scale measures render as decimals (0.87 previously
displayed as "1"). `pdi serve` now mounts `/v1/policy/chat{,/query,/schema}`
— the grounded engine's first appearance on the API at all; it was
CLI-only, frozen at the 11-indicator atlas bundle. Verified on prod:
45-indicator vocabulary, and `usda_food_desert` lookup answers
Menominee County 0.68 with a full FARA citation.

### Also
Monday 2026-08-11 2pm session queued (handoff
`2026-08-08_crime-sensitive-data-gathering` + calendar event): FBI
api.data.gov key, FCC BDC token, IPUMS account, then the sensitive-data
source ruling (cannabis arrests etc.) under pre-ratified guardrails.
FCC broadband switched to the BDC API lane pending that token. Known
prod quirks, unchanged: PLACES vintage label `2022` vs local
`CDC-PLACES-2023`; the 127 superseded 2010 tracts on prod are not yet
marked retired (migration 013's marker was never backfilled), so prod
tract counts read 1,669.

## 2026-08-08 — ADR-014 lands: cross-level data, honest aggregation, queued runs

Handoff `2026-08-02_pdi-aggregation-and-runs` executed end to end (commits
`ed4e7c4`..`cb69697` + docs). The composite headline: **the cross-domain,
cross-level analysis ADR-014 opened by calling structurally impossible now
runs through the API** — obesity (CDC PLACES) × poverty (ACS) over 1,524
tracts returns ρ=0.503, CI [0.459, 0.546], in seconds, with both vintages
recorded.

### The three shipped naive aggregations are gone (D6) — `ed4e7c4`
`QueryFactorScores` no longer invents county values from an unweighted
tract AVG with no minimum-N (a 1-of-40-tracts county produced a "county"
value from n=1); counties return empty until a weighted rollup writes real
rows. `scripts/aggregate_factor_scores_county.sql` deleted — same formula,
upserted. `fetch_epa_ejscreen.py` was documented population-weighted while
computing a plain mean; it now weights for real and REFUSES to aggregate
without a population column rather than approximating (D2).

### analyze CLI: silent defaults made loud — `a9f1af0`
`--type ols` requires an explicit `--outcome` (the outcome was whichever
variable_id sorted first alphabetically — adding an earlier-sorting
indicator silently changed the regression target). `composite --weights`
must cover every variable in scope; unlisted variables were silently
weighted 0 (explicit 0 remains a deliberate exclusion).

### Analysis identity = the D9 cache key — `1795587` (migration 015)
`analyses` gains `uq_analyses_cache_key` UNIQUE (type, scope_geoid,
scope_level, vintage, parameters) NULLS NOT DISTINCT, after deduping
(newest wins; the production twins — identical composite rows 11.6s apart
— become impossible). `PutAnalysis` upserts on the key and returns the
SAME id for an identical re-run; new `FindAnalysisByKey` gives cache-hit
lookups without a write.

### POST /v1/policy/analyses — queued runs behind budget + optional auth — `77bf5c9` (migration 016)
D3/D10/D11: `analysis_runs` is a DB-backed queue (FOR UPDATE SKIP LOCKED),
drained by an in-process runner. Admission: RunBudget (global daily cap,
per-client sub-cap, CF-Connecting-IP identity, queue-depth bound; env
PDI_RUN_GLOBAL_DAILY / PDI_RUN_CLIENT_DAILY / PDI_RUN_QUEUE_DEPTH) plus an
optional bearer token (PDI_RUN_TOKEN; empty = open-with-a-ceiling). The
handler is cache-first — an identical prior analysis returns 200
cached:true and costs nobody budget — and resolves an omitted vintage to a
CONCRETE one at enqueue, so "latest" never enters the cache key. Run
types: tract_rollup, spearman, isolation_index, blinder_oaxaca,
interaction_ols, bootstrap_mean — the five finished, previously
zero-caller statistics are now reachable (D11). pkg/stats gains
BootstrapPairs (index-paired resampling) and rollup.go (the D7 class
rules + coverage-thresholded, CI-carrying rollup; percentile ranks and
medians never aggregate).

### CDC SVI ingest carries the denominator — `d3f882d` (migration 017)
`fetch_cdc_svi.py` now loads `svi_total_population` (E_TOTPOP, with
M_TOTPOP as margin_of_error) beside the five themes. **Loaded: 1,528 WI
tracts, 0% null, full MOE, state total 5.88M.** This is the same-
2022-vintage denominator that unblocks weighted CDC PLACES rollups
(ADR-014 F3). Migration 017 seeds the Wisconsin state geography row —
state-scoped runs violated the scope_geoid FK because only county+tract
rows ever existed (caught by the first live state-scope POST; mocks cross
no FKs).

Verified live: Dane obesity rollup 33.12 weighted, CI [32.66, 33.60],
123/125 tracts; statewide 71/72 counties published with CIs, Iron County
withheld `coverage_below_threshold`; `cdc_svi_overall` rollup withheld
everywhere `percentile_ranks_never_average` (D2 refusing, not
approximating); obesity×SVI ρ=0.565 CI [0.527, 0.598] n=1,523.

### ACS tract data in the canonical vocabulary — `cb69697`
`fetch_acs.py` rewritten per D4/D5: emits exactly the Go adapter's 19
variable IDs (raw estimates, no derived percents), fetches every MOE
companion, writes the `ACS-2024-5yr` vintage string, refuses to run if the
canonical registry is missing, and gates on a per-variable null audit.
Statewide = 2 Census calls for all 1,542 tracts. **Loaded: 29,298 rows
(19 × 1,542), MOE on 29,242/29,242 non-null values, nulls ≤1.3%
(median income/rates only — the suppression pattern, as expected).**
`lib/db.py` no longer coerces vintage to int — that crash-or-mint-a-
bare-year behavior is how cross-level vintage mismatches were born.

Database after this session: **52,394 indicator rows** (was 21,568) —
ACS county 1,368 + ACS tract 29,298 + CDC PLACES 12,200 + CDC SVI county
360 + CDC SVI tract 9,168. `indicators_latest` refreshed to 52,394.

Gates: `go build` ✅ `go vet` ✅ `go test -short` 11/11 packages ✅ (400+
tests incl. 8 new run-endpoint, 6 new rollup/bootstrap, 3 new CLI tests).

**Not done, deliberately:** USDA tract vintage (ADR-014 OQ6), FCC source
choice, FBI NIBRS key — operator decisions, unchanged. LISA is still
Python-only/off-DB. composite_index/correlation are not yet routed
through the run API (CLI-only).

### Deployed to production same day (operator-authorized)
Binary `v0.1.0-152-gb0ea467` shipped (scp → sha256 verify → backup →
stop → install → `migrate up` → start; /health + /readyz 200, public
origin 200). Migrations 015-017 applied: production's duplicate
analyses pair deduped (18→17, 0 dup groups), cache index + run queue
live, state row already present (017 no-op'd as designed). Data loaded
into production from a separate machine: SVI tract 9,168 rows
incl. the denominator, canonical ACS tract 29,298 rows, view refreshed
— **prod DB 29,577 → 60,403 indicators**. Prod smoke
matches local: Dane obesity rollup 33.12 CI [32.63, 33.57] 123/125;
obesity×poverty ρ=0.503 CI [0.461, 0.545] n=1,524; cached re-POST hits.
Noted: prod PLACES vintage label is `2022` vs local `CDC-PLACES-2023`
(same release, different label era) — align at the next reconciliation.

## 2026-07-31 — the reseed, and the four defects that made it impossible

The local Postgres was recreated empty on 2026-07-30 (schema, no data). Reseeding it
was supposed to be a chore; it turned out that `pdi fetch` **could not populate a
freshly-migrated database at all**, and had not been able to for some time. Four
independent defects, each committed separately.

### Vintage pinned: ACS 2020-2024 5-Year
The empty database made ADR-014's open question 2 free — there was no county data to
preserve, so the "more work and more correct" option cost nothing. Pinned to 2024 for
county, tract and boundaries alike, operator-ratified. Note that no two tools agree on
a default: `cmd/pdi fetch --year` is 2023, `ingest/Makefile` is 2024. Pass it explicitly.

### Nothing registered indicator_meta
`indicators.variable_id` references `indicator_meta`, which references
`indicator_sources`. Migrations 009-011 hand-wrote meta for three sources that have
never loaded a row; the four sources that actually carry data had no registration path
anywhere in the repo. A fetch against a fresh database died on a foreign-key violation
that reads as a broken fetcher. Added `Store.RegisterSource`, deriving both rows from
the adapter's own `Schema()` so a new adapter registers itself.

### PutIndicators could not write reliability
The staging table declares `reliability TEXT`; the column is the `reliability_level`
enum, and Postgres will not implicitly cast. Only writes leaving the field empty ever
succeeded — which is exactly what the store tests do, so 15 integration tests at 77.5%
coverage were silent about it.

### indicators_latest never exposed cv/reliability
Migration 003 defined the view; 007 added the columns and never rebuilt it. Every read
path that does not pin a vintage has been blind to the uncertainty columns since.
Migration 014 rebuilds it — this was the stated blocker under ADR-014 D8.

### A source that loads nothing reported "ok"
`--sources cdc-places --year 2024` printed `cdc-places  0  936ms  ok`. CDC PLACES
publishes 2023 and 2022 for Wisconsin, not 2024; the year filter matched nothing.
Second instance of the class (fcc-broadband was the first, 572c342), so it was fixed at
the reporting layer to cover every adapter rather than one. Same fetch at `--year 2023`
loaded 12,200 rows.

### Loaded
| Source | Level | Rows | Notes |
|---|---|---|---|
| acs-5yr | county | 1,368 | 19 vars × 72 counties, 100% non-null, **1,368/1,368 with MOE** |
| cdc-places | tract | 12,200 | 8 vars × 1,525 tracts, CDC-PLACES-2023 |
| cdc-svi | county | 360 | 5 themes × 72 |
| cdc-svi | tract | 7,640 | 5 themes × 1,528 |
| **usda-food** | — | **0** | blocked, see below |

Geographies: 1,614 (72 counties + 1,542 tracts) from TIGERweb `tigerWMS_ACS2024` —
matches the CLAUDE.md benchmarks exactly. `indicators_latest` refreshed to 21,568 rows.

### USDA blocked on a tract-vintage mismatch
USDA FARA 2019 is keyed to **2010** census tracts; the platform is on **2020**. Measured
against TIGERweb: WI has 1,409 tracts at 2010 vs 1,542 at 2020, and 127 (9.0%) of the
2010 GEOIDs have no 2020 counterpart — they fail the FK outright, which is how this was
found. The other 91% match by identifier only; a tract that kept its code through a
boundary revision would load silently and wrongly. Recorded as ADR-014 open question 6,
awaiting an operator decision.

### Also
- Python ingest never read the repo's `.env`. Three files each carried their own
  `PDI_DATABASE_URL` default pointing at port **5432** — which on this machine is a
  different project's Postgres. A loader pointed there does not fail; it writes
  Wisconsin tracts into somebody else's database and reports success. `.env` is now
  applied once at `ingest/lib` package import, and `get_conn()` refuses a target with
  no `geographies` table. The same gap left `CENSUS_API_KEY` empty, which surfaces as a
  JSON parse error rather than an auth error (the Census API 302s keyless requests to
  an HTML page).
- `/v1/policy/sources` now serves `sources_with_data` (3) beside `sources_loaded` (6)
  and `total` (9). The `/explorer` hero badge, which reads "data sources" next to a map
  of real county data, was rendering 9.
- USDA adapter renamed `usda-foodaccess` → `usda-food`, the only identifier disagreeing
  with the seed file, ADR-014 and the handoff. Cosmetic until `RegisterSource` started
  deriving `indicator_sources` from the adapter — then it would have created a second
  row for a source that already had one.

Gates: `go build` ✅ `go vet` ✅ `go test -short` 11/11 ✅ ·
`node scripts/layout-check.mjs` 88/88 across 11 page-states ✅

## 2026-07-29 — two blank pages, the narrative title, and two stale doc claims

Frontend usability pass toward the operator's 4/10 → 8/10 target (PIP-116). Everything below was measured from rendered pixels in headless Chromium across 10 pages × 2 themes × 3 viewports, not inferred from CSS — per `pdi-verify-per-page-not-shared-layer`, this repo's page-scoped `<style>` blocks make shared-layer reasoning produce inverted conclusions.

### P0 — `/evidence` and `/candidates` rendered as blank pages
Both showed nothing below the header. 70 of 71 `.reveal` elements sat at `opacity: 0` **permanently, even after a full scroll** — the content was in the DOM (~19,875 chars of text on /evidence), just invisible. Two independent causes:

- **The reveal observer never saw Alpine's nodes.** `motion.js`'s `reveals()` runs `querySelectorAll` once and observes only what exists at that moment. Both pages called it a single time at boot; Alpine then rendered the ~70 cards via `x-for` *afterward*, so those nodes were never observed and never got `.in`. Proof: `TPMotion.revealAll('.reveal')` took /candidates from 70 hidden to 0. Fixed by re-calling `reveals()` in a `$nextTick` after load — the pattern already precedented at `compare.html:2518` and `county.html:2224`, which the 2026-07-28 boot-time wiring never extended to dynamically-rendered content.
- **One JS error per page.** `candidates.html:576` referenced `idx` inside an `x-for` that only declared `pol`. `evidence.html:712` dereferenced `card.top_need_counties[0].geoid`, where exactly **1 of 70** cards has that array empty — a single card poisoned the whole page. The sibling `x-show` gates *visibility* only; Alpine still evaluates `:href` on hidden elements. `index.html:690` already documents this exact trap in a comment — the lesson was learned there and never propagated.

Verified: 0 hidden reveals, 0 pageerrors, known cards at opacity 1, on both pages in normal **and** reduced-motion modes.

### Reveal stagger compounded to 5.5 seconds
`--d` feeds motion.css's `transition-delay: calc(var(--d,0) * 1ms)` at an 80ms step. On flat lists using raw `idx * 80`, the 70th card's fade-in did not *begin* until 5.52s after it was marked `.in` — visually identical to the blanking bug, and the reason an initial measurement still showed 60 hidden after a forced reveal. Capped to `idx % 12` on `evidence.html` (grid) and `idx % 8` on `composites.html:915` (single-column stack that reaches 72 rows at county scope — latent, not yet reported). `candidates.html` left at raw `idx`: its index resets per equity dimension and is already bounded.

### P0 — every API-generated narrative read "Five Mornings in "
Root cause was **not** the template engine, as TODO recorded. `pkg/gateway/handlers.go` built `narrative.GenerateRequest` without ever setting `ScopeName`, so `defaultTitle()` concatenated an empty string. The CLI path sets it correctly — which is why this reproduced only through the API. Fixed with `resolveScopeName()`: GEOID → `store.GetGeography`, falling back to the analysis record's `ScopeGEOID`, then to the raw GEOID (traceable, unlike a blank), then to a generic label. Wired into **both** `handleGenerateNarrative` and `handleServeNarrative` — the latter had the identical bug and was not in the original report. `Engine.Generate` now also normalizes a blank `ScopeName`, covering every `{{.ScopeName}}` interpolation rather than the title alone. 5 regression tests added, each verified to fail against the pre-fix code.

### Landing page had no `<h1>`
`/` was the only page of ten without one — the hero was a `<p class="hero-statement">` and the first heading was an `<h2>`. No document-title landmark for screen readers, heading outline starting at h2, SEO penalty on the primary entry point. Promoted to `<h1>`; the `.hero-statement` class already set both `font-size` and full margin control and outranks the shared element selectors, so rendering is unchanged — verified pixel-identical (36px/600, 783×92 box, gradient `em` intact) in both themes.

### `/county` overflowed 118px on mobile — cause was an invisible table, not the nav
At 375px `scrollWidth` was 493 against a 375 `clientWidth`. The obvious suspects — nav anchors sitting past the right edge — were a red herring: `.site-nav` is a deliberate scroll rail (`overflow-x:auto; min-width:0`), so its children's `getBoundingClientRect()` legitimately extends past the viewport without contributing to document overflow. Walking the DOM for the ancestor whose *own* `scrollWidth > clientWidth` found `<section id="layer-3">`, and inside it the Layer 3 accessible data table (`<table class="visually-hidden">`) rendering at **477px instead of 1px**. Root cause is a CSS table quirk: `.visually-hidden` sets `width:1px`, but a `<table>` under default `table-layout:auto` computes its used width from column min-content and ignores the smaller explicit width. Being `position:absolute` inside a `position:relative` section, the oversized box still counted toward scrollable overflow while painting nothing. Fixed with `table.visually-hidden { table-layout: fixed }`, scoped to all three such tables on the page (Layers 1, 3, 4 share the latent defect; only Layer 3's was wide enough to overflow today). `display` untouched, so the implicit ARIA table/row/cell roles survive for screen readers.

### `.layer-indicator` contrast — worse in light theme than the audit reported
Dark theme li-3 (4.1:1) and li-5 (3.12:1) failed AA as expected. Light theme was reported clean by the initial sweep and was in fact **worse**: li-1 1.2:1, li-2 2.71:1, li-3 3.85:1, li-4 2.2:1 — four failures, saturated hues that read fine on the near-black ground and nearly vanish on cream. All six failing cells fixed via hue-preserving `color-mix()` (toward white on dark, toward black or `--tp-teal-deep` on light), gated behind the same `@supports (color-mix())` pattern the file already uses so non-supporting engines keep the original rule rather than an invalid declaration. Now measured 5.05–13.11:1 across all 5 indicators × 2 themes × 3 viewports.

**Why the sweep missed it — a measurement bug worth recording.** The audit's contrast probe parsed only `rgb()`/`rgba()`. Chromium computes `color-mix()` to **`color(srgb r g b)` with 0–1 floats**, which the regex silently skipped rather than flagged — so every element already using `color-mix()` was invisible to the audit and counted as "no failure." Any future contrast tooling in this repo must handle both notations; a parse failure must be reported, never treated as a pass.

### Two STATUS.md / TODO.md claims were stale — corrected
- "**Theme toggle renders nowhere** … ADR-013 §3C is NOT satisfied" — false. Measured present and *rendering* on **10/10** pages.
- "language toggle half-migrated: `lang-toggle.js` on index only, 10 stale `es/` twins remain" — false. Loaded on 10/10 pages, and the `es/` directory no longer exists.

Both originals were reasoned from the shared script layer instead of measured per page. Runtime i18n gaps are real and remain open (Alpine `x-text` bypasses the swap layer entirely).

### Tooling
Added a local dev proxy (scratchpad, not committed): serves `cmd/pdi/frontend/` from disk so edits are live, forwards `/v1/*` to the live API. Lets the frontend run against real data without a local PostGIS, for a development machine whose local database is empty.

## 2026-07-28 (later) — stack capabilities, accessibility, light mode, chat drawer removed

### P0 — `.reveal` content was invisible for 2 seconds on every page load
`motion.css` declares `html.js:not(.no-motion) .reveal { opacity: 0 }`. The head snippet sets `.js` on every page, but **`motion.js` was loaded by zero pages**, and only it adds the `.in` class that reverses the rule. The 2000ms `__tpMotionFailsafe` timer was the sole thing making content appear. 26 elements across 6 pages (about 9, composites 7, index 5, evidence 2, candidates 2, narrative 1) blanked then snapped in. `motion.js` now loads on all 10 pages and initialises `TPMotion.reveals('.reveal')`, which clears the failsafe on execute.

### Dead stack capability activated
76KB of vendored casa-datos modules were embedded in the binary and referenced by nothing. `motion.js` (10/10 pages) and `charts.js` (4 pages) are now wired. `parametric.js`, `choropleth.js`, `bilingual-data.js` remain unused — `choropleth.js` deliberately: its `fitToViewBox()` is a linear scale-and-translate, **not a projection**, so it is not a drop-in for the Leaflet map's real GeoJSON.

### Backend capability surfaced
- `GET /v1/policy/geographies/:geoid/lisa-profile` worked and was never called. Now drives County Profile Layer 4 — ADR-011 §2B's "High-High clusters in [X] tracts" reads from `clusters[cluster=="HH"].count` (Dane: 81 of 738).
- Videos went from 3 embedded to all 6, placed contextually per ADR-011 §3B. `about.html` had 7 "Coming soon" placeholders and zero videos.
- Compare's statewide context became visual: standardized distribution strips, one panel per indicator, all 72 counties on a shared axis oriented so better is always right. Neutral-direction indicators excluded, never given an implied verdict.

### Accessibility — measured, not stylistic
- **`--subtle` (#6e6e80) failed WCAG AA as text**: 3.96:1 on `--bg`, 3.76:1 on `--surface` (AA-normal needs 4.5:1). It was used as a text colour **80 times across 9 files**. All swapped to `--quiet` (7.11:1 / 6.77:1 base; 5.74:1 / 5.46:1 enhanced). Non-text uses (backgrounds, borders, the `NS` polygon fill) deliberately preserved.
- **LISA map tiers were indistinguishable under colour blindness.** HH ember vs HL red measured dE **4.2** under deuteranopia — effectively identical — on the two most decision-relevant tiers, where a tract's only encoder is its fill until clicked. Swapped to HH=red (`--tp-cat-5`), HL=sun (`--tp-cat-1`): dE **29.0** deuteranopia, **34.4** protanopia, ΔL* **32.2** (survives greyscale). Warm=disadvantage / cool=advantage semantics preserved; HH now carries red, matching the standard LISA convention. Cool pair (LL/LH) was already fine at 43.7 and untouched.
- **Category tab colours collided with verdict colours.** `cat-health` rendered `--tp-cat-4` (emerald) and `cat-food` `--tp-cat-5` (red) on the same page where those tokens mean better/worse, and `cat-environment` used cyan, County B's identity. Resolved by separating *channel* (verdicts own text+bar-fill; categories own tab-fill+border) and drawing category hues only from the five non-verdict hues. `evidence.html` had a third, independent mapping — now unified.

### Light theme completed (ADR-013 §3C)
Token and shared layers already supported light; page-scoped `<style>` blocks were dark-only.
- `#fcd34d` measured **1.35:1** and `#c4b5fd` **1.72:1** on the cream ground — effectively invisible. Replaced with tokens that flip.
- `fix:` `.thread`'s `mix-blend-mode: multiply` was ungated. On an engine without `color-mix()`, forcing light theme yields the *dark* palette plus multiply — every spectrum stop landed at **1.01–1.04:1**. Not washed out; gone. Now inside the gate.
- `fix:` `var(--plane-raised, #f0f4ff)` — `--plane-raised` is defined **nowhere**, so the hardcoded light-blue fallback fired in *both* themes.
- `fix:` tract stroke was `rgba(255,255,255,0.06)` — white on cream, so tract boundaries vanished in light mode. Now theme-aware via `--tract-stroke`.
- `fix:` `select` chevron was a hardcoded dark-tuned hex at **2.45:1** on light, under the 3:1 floor for the only affordance signalling "dropdown".
- `narrative.html`'s `#fff`/`#000` confirmed inside `@media print` — correct, left alone.

### Chat drawer removed (operator decision)
Rationale: low expected adoption. `chat-drawer.js`/`.css` removed from all 10 pages and both assets deleted (24KB that would otherwise ship in the binary). It self-mounted to `document.body` with no pathname check, so `/chat` was rendering a floating drawer over a full chat page — removing it fixes that too. **`/chat` stays** as a destination with its own UI (`lib/api.js`, `lib/domain.js`, `lib/chat.js`, `lib/deeplink.js`), keeps its nav link, and the backend (`/v1/chat`, `pkg/grounding`, Gateway proxy) is untouched and still tested. ADR-011 carries a supersede block naming exactly what not to rebuild; ADR-005/006 got delivery-surface notes and remain valid.

### Hygiene
Two agent scratch files (`__preview_dist.html`, `_h_parsecheck.html`) were caught inside `cmd/pdi/frontend/`. `//go:embed all:frontend` reads the filesystem, not git, and the `all:` prefix includes underscore-prefixed names — both would have shipped in the binary despite never being committed. Directory verified at 36 entries.

### Gates
`go build` ✅ · `go vet` ✅ · `go test -short` 10/10 ✅ · all 10 pages: lang+theme toggle, footer, 9-link nav, 0 drawer refs, 0 `--subtle` text, `data-en`==`data-es`, `<div>` balanced ✅

## 2026-07-28

### Frontend rebuild — ADR-013 visual layer deployed (4 parallel tracks, PIP-115)

**Root cause found:** the frontend problem was not missing features. Waves 1–4 shipped the ADR-011/012 *structure* (chat drawer, deep links, PWA, videos, Leaflet — all present and working), but the ADR-013 *visual layer* was never ported from casa-datos. `tokens.css` was already byte-identical to casa-datos; only `styles.css` lagged (49,160 → 59,068 bytes).

- **`.thread` was used 19× in markup with zero style rules** — every section divider rendered as nothing. Now the full Rainbow spectrum ribbon (`--band-spectrum`), 1px, per ADR-013 §1D.
- **`.site-footer` was used 6× with zero style rules** — footers rendered as unstyled raw text. Now styled; contrast verified 5.76:1 dark / 6.25:1 light (AA).
- **Inline `<style>` blocks were defeating the shared stylesheet.** Page-level `<style>` loads *after* `/static/styles.css`, and 7 pages redefined `.thread` as the faded single-colour line ADR-013 §1D exists to replace. All stale inline `.thread`/`.site-footer` rules removed; markup preserved. Zero stale faded-thread rules remain in the built binary.
- `fix:` `.skeleton`'s `background` shorthand was clobbering `.card`'s `--edge` layer — cards silently lost their spectral edge *during loading*, exactly when ADR-013 §3B says atmosphere should hold. `.skeleton-card`/`.skeleton-row` now carry spectral edge + amber pulse, with a reduced-motion variant.
- `fix:` `@supports not (clip-path: inset())` fallback — without `clip-path`, `.section-band`'s 100vmax spread shadow was never trimmed and flooded the whole page.
- `feat:` light-theme `mix-blend-mode: multiply` on `.thread` — raw Rainbow hues wash out on cream.

### Chrome unification across 8 EN pages
- Footers added to `narrative`, `chat`, `map` (were absent); all 10 pages now carry one.
- Headers normalized byte-identical across 8 pages (differing only by `aria-current`); nav hrefs verified against the real route table in `cmd/pdi/serve.go` — Composites is served at `/composite` (singular).
- `theme-toggle.js` now loaded on all 8 pages. **Known incomplete — see TODO:** the script self-mounts only beside `[data-agent-lang-pair]`, which only `lang-toggle.js` creates, and only `index.html` loads that. The toggle button therefore still renders nowhere; ADR-013 §3C is not yet satisfied.
- `section-band` applied to all 9 sections of `about.html`. Deliberately **not** applied to `evidence`/`composites`/`narrative`/`chat`/`map` — those pages contain zero `<section>` elements (div-based Alpine conditional states), and ADR-011 §1A classifies Map/Chat/Composites as the **Interact** archetype, explicitly distinct from the section-band rhythm.
- Removed a dead `.chat-toggle` button from `index.html`'s header (verified zero click handlers; `chat-drawer.js` self-mounts its own toggle).
- **Corrected a false alarm:** `narrative.html`'s reported "4 headers" was a substring-grep artifact matching `.site-header-inner`, a print-media CSS selector, and a JS comment. Only one real `<header>` exists. No fix needed.

### County profile — composite builder promoted (ADR-011 §2B Act 3, ADR-012 §3)
- `<details class="composite-panel">` → a first-class section with an accessible button toggle (`aria-expanded`/`aria-controls`), open by default. `<details>`/`<summary>` count now 0.
- Deep-link `?composite=open` behaviour preserved, reimplemented via `$watch` instead of a DOM `toggle` listener (removes a `$nextTick` race).
- Alpine bindings 165 → 167, none lost.
- Assessment: the three-act narrative structure (ADR-011 §2B) **was already built** — ACT 1/2/3 headers, ICE-conditioned defining sentence, per-layer context prose, and both Act 3 CTAs already matched the ADR. The only real gap was Layer 5 being collapsed, which this fixes.

### Compare — statewide context replaces raw deltas
- Every gap is now positioned against all 72 WI counties rather than only the other county: statewide rank + percentile, standardized gap (`(v_A − v_B) / SD_state`, matching `pkg/stats.ZScore`), direction-aware verdict, materiality test, and an ADR-011 §2C scoreboard ("better off on 9 of 13 directional indicators").
- Polarity taken verbatim from the API's `direction` field; emerald/red per ADR-013 §2A. Across 51 variables: 33 `lower_is_better`, 4 `higher_is_better`, 12 `neutral`, 2 empty — the 14 undirected are rendered context-only, never coloured.
- Materiality uses the Census difference formula `√(MOE_A² + MOE_B²)` at 90% confidence where MOEs are published, otherwise a distributional band plus an assumption-free counties-between count.
- `fix:` **16 of 19 indicators are `unit: "count"`**, so raw comparison measured county *size*, not policy outcome. Counts are now normalized per-10k residents for rank/gap. This surfaced a genuine contradiction: 2 indicators (`owner_cost_burden_30pct_4`, `renter_cost_burden_30pct_4`) reverse which county is better off between raw-count and per-capita bases. Resolved with one canonical verdict; raw Δ columns left uncoloured on normalized rows.
- Reliability dots now populate from real `margin_of_error` (previously always null).
- Enabled by one `POST /v1/policy/query` returning all 72 counties in a single 225KB request. No Go changes.
- Alpine bindings 83 → 125, none lost.

### Repo hygiene
- `chore:` deleted the repo-root `/frontend/` orphan fork (27 tracked files). `cmd/pdi/serve.go:24`'s `//go:embed all:frontend` resolves relative to `cmd/pdi/`, so the root copy was never served; it had diverged 5 commits and was a trap for agents editing the wrong tree.

### Gates
`go build ./...` ✅ · `go vet ./...` ✅ · `go test ./... -short` 10/10 packages ✅ · HTML tag balance even across all 10 pages ✅ · JS syntax clean ✅ · new assets confirmed embedded in the built binary ✅

## 2026-07-27

### Wave 1: Frontend Reconciliation + Deploy
- Reconciled dual frontend directories (`frontend/` and `cmd/pdi/frontend/`) — 9 HTML files synced
  - index.html: merged root's rich county explorer (324 lines) with cmd's motion failsafe + theme detection → 332 lines
  - county.html: copied root's full dashboard (1,292 lines) → cmd (was 334-line skeleton)
  - about.html, compare.html, map.html, narrative.html: cmd versions were richer → kept + synced back to root
  - candidates.html, composites.html, evidence.html: identical
- Verified static assets in cmd/pdi/frontend/: tracts.geojson (1,542 features, 1.8MB), counties.geojson (72 features, 120KB), evidence_cards.json (70 cards, 166KB), composites/nari_v2.json
- Cross-compiled Linux binary (40MB), deployed to production, the service restarted
- All 11 pages serving: index, county, compare, evidence, candidates, map, narrative, about, composite, chat, es/*
- Production health confirmed: 6 LISA analyses (1,524 scores each), 70 evidence cards, 42 variables, Francesca Hong policies seeded
- API endpoints verified: geographies, indicators (Dane County $88,108 median income), analyses, variables, policies, sources

### Wave 2: Three New Data Sources (dispatch: deleg_3fe9e1c5)
- **CDC SVI** (Social Vulnerability Index): 5 variables (overall + 4 theme scores), county + tract level
  - `ingest/fetch_cdc_svi.py`, `pkg/datasource/cdc_svi.go`, `cdc_svi_test.go`
- **FBI NIBRS** (Crime Data): 2 variables (violent_crime_rate, property_crime_rate), county level
  - `ingest/fetch_fbi_nibrs.py`, `pkg/datasource/fbi_nibrs.go`, `fbi_nibrs_test.go`
  - Requires FBI_CDE_API_KEY (documented in --dry-run output)
- **FCC Broadband** (Form 477): 2 variables (broadband_access_pct, multiple_providers_pct), county + tract level
  - `ingest/fetch_fcc_broadband.py`, `pkg/datasource/fcc_broadband.go`, `fcc_broadband_test.go`
- 15 new files total, 9 new indicator variables, 3 migrations (009-011)
- Registrations in fetch.go + pipeline.go, seed_sources.sql updated
- All gates: go build ✅, go vet ✅, go test ./... -short (10/10 pass) ✅
- Post-dispatch fixes: FCC registration added to pipeline.go, fbi-nibrs added to seed_sources.sql, migrations renumbered sequentially

### Data Source Count
- Pre-Wave 2: 13 datasource adapters, 42 variables
- Post-Wave 2: 16 datasource adapters, 51 variables
- Sources: ACS, TIGER, CDC PLACES, EPA EJScreen, HRSA, GTFS, WI DPI, HUD CHAS, HMDA, EPA TRI, HUD PIT, USDA Food, BLS LAUS, **CDC SVI**, **FBI NIBRS**, **FCC Broadband**

### Statewide tract resolution — ACS 2024 (PIP-91)
- Raised the ACS default vintage 2023 → 2024 across the ACS-facing scripts
  (`analysis/fetch_wi_counties.py`, `ingest/fetch_acs.py`, `ingest/fetch_acs_b19001.py`,
  `ingest/Makefile`). ACS 2020-2024 5-Year was released 2025-12-11.
  - Deliberately NOT changed: `ingest/load_to_postgres.py`'s per-file vintage defaults.
    Those describe the vintage of already-generated atlas JSON files (2023 data), not a
    fetch target — bumping them would mislabel existing data.
  - Also unchanged: `fetch_wi_dpi.py`, `fetch_bls_laus.py`, `fetch_epa_ejscreen.py`.
    Different sources on different release cadences; bumping their defaults without
    verifying availability would just create broken defaults.
- New `analysis/fetch_wi_tracts.py` — statewide tract-level ACS fetch, two resolution
  modes (`statewide`, `county-drill`) plus `--compare` to diff them. Loaded 1,542 WI
  tracts, 11 indicators, ~1.2% null (normal small-tract suppression).
- New `analysis/fetch_tract_boundaries.py` — vintage-matched boundary GeoJSON.
  1,542 tract + 72 county features.
- New `analysis/build_atlas_bundle.py` — validated join + quantile class breaks.
  Join is a hard gate: any GEOID on one side and not the other exits non-zero.
- New `ingest/lib/tigerweb.py` — TIGERweb REST client (stdlib only).

### Fixes — three live bugs found while building the above
- **The Census API now requires a key.** A keyless request 302s to
  `/data/missing_key.html` (`X-DataWebAPI-KeyError: 1`); urllib follows it and the caller
  gets a JSONDecodeError with no hint of the cause. Added `lib/census.require_api_key()`
  and a landed-URL check in `fetch_acs_table()`. The repo's "45 req/min without key" note
  was stale — keyless now means zero.
- **`ingest/fetch_tiger.py` was entirely broken.** It downloaded from
  `https://www2.census.gov/geo/tiger/GENZ{year}/json/` — that directory returns HTTP 404
  (verified for 2024; the Census publishes these as shapefiles now, and this repo has no
  shapefile reader). Repointed at TIGERweb, which serves GeoJSON directly and is
  vintage-parameterized. Added `normalize_props()` because TIGERweb names attributes
  differently (`STATE`/`AREALAND`) than `lib/db.bulk_load_geographies()` reads
  (`STATEFP`/`ALAND`) — without it the load "succeeds" while writing NULL state_fips.
  Also deferred the `lib.db` import past the `--dry-run` return, so a dry run no longer
  requires psycopg to be installed.
- **`lib/census._geo_clause()` rejected statewide tract queries.** It raised unless a
  county was supplied, but `for=tract:*&in=state:55` works and returns all 1,542 tracts
  in one call — the restriction was inherited from an older API vintage and cost 72x the
  requests. Relaxed for `tract`; `block_group` still requires a county (unverified).

### Data health note
- Verified WI tract count is **1,542** (ACS 2024 API and TIGERweb `tigerWMS_ACS2024`
  agree exactly). `STATUS.md` said 1,652 and `CLAUDE.md` said ~1,929 — both corrected.

## 2026-04-15

### Datasource Adapter Expansion (9 new adapters)
- Added 9 new Go DataSource adapters: HRSA, GTFS, WI DPI, HUD CHAS, HMDA, EPA TRI, HUD PIT, USDA Food, BLS LAUS — `8957bd8`, `dcec5db`
  - Total adapter count: 13 (ACS, TIGER, CDC PLACES, EPA EJScreen + 9 new)
  - 170 test functions across 10 test files, 67.4% coverage on datasource package
  - 11,210 lines of Go across 16 adapter source files

### Post-Build Audit Fix Pass — `15cc5f9`, `68c86ac`
- Fixed 3 critical bugs found in audit:
  - BLS LAUS: prefix `LAUST` → `LAUCN` (county not state series); fill zeros 9 → 8
  - GTFS: geocoderResponse struct matched address endpoint, not coordinates endpoint
  - HUD PIT: default URL pointed to HTML page, not CSV; added Content-Type guard
- Fixed 2 medium bugs:
  - WI DPI: race label matching ("Black" → `strings.Contains("black or african american")`)
  - WI DPI: race-stratified variables never emitted; now emit as nil (data gap visible)
- Fixed HMDA minority classification: "2 or more minority races" was excluded from minority denial rate
- Fixed EPA TRI carcinogen semantics: renamed `epa_tri_carcinogen_releases` → `epa_tri_carcinogen_facility_count`
  - Root cause: tri_facility endpoint only provides CARCINOGEN=YES/NO flag, not per-chemical lbs
  - Prior approach summed all releases from flagged facilities (wrong units)
- Normalized variable ID prefixes across 4 adapters (21 variables total):
  - `bls_*` → `bls_laus_*` (4 vars), `dpi_*` → `wi_dpi_*` (7 vars)
  - `hud_*` → `hud_chas_*` (5 vars), `usda_*` → `usda_food_*` (4 vars, `usda_food_desert` already correct)
- Fixed USDA Food GEOID padding: `%011s` + byte loop → `ParseInt` + `%011d`
- Added TIGER registration to pipeline.go (was in fetch.go only)
- Updated sources.toml WI DPI variable names

### Scheduled Pipeline Verification
- All Apr 14 handoff targets confirmed complete — no new data loads required:
  - BLS LAUS: 72/72 WI counties, 0% null on unemployment_rate (rate limit cleared)
  - WI DPI attendance: 449 district rows, 0% null on chronic_absence_rate
  - Evidence cards: 70 cards generated (target was 50+; confirmed via `evidence_cards.json`)
  - Production PostGIS geographies: 72 counties + 1,652 tracts loaded
  - Production PostGIS indicators: 1,368 ACS, 12,200 CDC PLACES, 8,009 USDA (all above floor)
  - Chat gateway: running since 2026-04-14, `/v1/models` and `/chat` both return 200
- Added `.wrangler/` to `.gitignore`
- Removed completed P1 BLS re-fetch item from TODO.md

## 2026-04-14

### BLS LAUS Fix
- Fixed series ID format: 8 fill zeros, not 7 — root cause of all-null data since Apr 14 — `1976e97`
  - LAUS county series IDs are 20 chars; script produced 19-char IDs
  - BLS accepted requests but returned empty data for non-existent series (silent drop)
  - Fixed registered batch size from 500 to 50 (actual BLS v2 limit)
  - 72/72 WI counties now return data: unemployment rate [2.1%, 5.8%], 0% null

### Factor Analysis
- New `analysis/factor_analysis.py`: EFA on 1,265 WI tracts with 12 features — `7739423`
  - 2 factors, 66.5% variance explained, KMO=0.833
  - Factor 1: Mental Health / Economic Deprivation (38.4%) — poverty, MHLTH, ICE, ACCESS2
  - Factor 2: Cardiovascular / Metabolic (28.1%) — BPHIGH, DIABETES, PHLTH, OBESITY
  - Outputs: factor_loadings.csv, factor_scores.csv (1,265 tracts)

### ACS B19001 ICE Ingest
- New `ingest/fetch_acs_b19001.py`: true ICE from cross-tabulated income-by-race data — `ba16b27`
  - 1,542 WI tracts, 1,524 with ICE scores (98.8%), range [-0.65, +0.82]
  - Replaces poverty×race approximation with Krieger 2016 methodology
- `analyze.go`: prefers true B19001 ICE scores when available, falls back to approximation

### Narrative Chain Fix
- Fixed 4 NARI→ICE rendering bugs blocking document generation — `d732c2b`
  - `selector.go`: now populates `p.ICE` field (was only setting deprecated NARI fields)
  - `engine.go`: "NARI Percentile" → "Equity Index Percentile", prose references ICE
  - 3 templates (`five_mornings`, `equity_profile`, `comparison_brief`): all user-facing NARI text replaced
  - Root cause: statistical refactor replaced NARI with ICE in pipeline but never updated narrative layer

### Health Audit & Infrastructure
- First comprehensive health audit completed — overall grade B-
- Rescued 6 research files from stale `policy-data-infrastructure/` clone
- Deleted stale clone — canonical directory is `policy-data-infra/`
- Created CLAUDE.md (300 lines, rewritten for Sonnet agents)
- Created TODO.md + CHANGELOG.md
- Added `.github/workflows/ci.yml` — go build + go vet + go test on push/PR

### P0 Fixes (all 7 resolved)
- `.gitignore`: added root `.venv/` and `analysis/output/` — `4b17097`
- Untracked 8 committed analysis output artifacts — `9fada5c`
- Makefile: ldflags PKG → `internal/version` (was `cmd/pdi`, silently broken) — `9fada5c`
- `go.mod`: version corrected via `go mod tidy` — `9fada5c`
- Pipeline: replaced deprecated NARI composite with ICE metric (Krieger et al. 2016) — `9fada5c`
- `analyze.go`: Percentile now uses `stats.PercentileRank()` instead of raw score — `9fada5c`
- `analyze.go`: removed `-1.0` sentinel, uses proper `*float64` nil — `9fada5c`

### P1 Fixes (8 of 9 resolved, 1 deferred)
- Gateway XSS: escape geography names with `html.EscapeString` — `f67d4dc`
- Gateway: log `LoadEmbeddedTemplates` errors instead of silent discard — `f67d4dc`
- Gateway: `errors.Is(err, pgx.ErrNoRows)` replaces string matching — `f67d4dc`
- Python `census.py`: `_clean_sentinel` handles float-string sentinel — `f67d4dc`
- `sources.toml`: cdc-places `api_key_env` → `CDC_PLACES_APP_TOKEN` — `9fada5c`
- `schemas/geography.schema.json`: county_fips 3-digit, `geo_level` → `level` — `9fada5c`
- Store: deleted dead `export.go`/`import.go`, promoted `PutIndicatorsBatch` to interface — `f67d4dc`
- **DEFERRED**: BLS LAUS re-run (rate limit, wait for UTC midnight reset)

### P2 Fixes (all 9 resolved)
- Gateway tests: 23 httptest handler tests (coverage: 0% → 23 tests) — `fc3a3e9`
- HTMLCraft tests: 41 tests across 6 groups (coverage: 0% → 41 tests) — `fc3a3e9`
- CI workflow: `.github/workflows/ci.yml` (build + vet + test) — `f67d4dc`
- Dead code: removed `buildURL()`, `buildStateURL()` from acs.go — `f67d4dc`
- Dead code: removed `geoLevelDisplay()` from query.go — `f67d4dc`
- CDC PLACES: 650ms rate limiting between paginated requests — `f67d4dc`
- README: marked 8 unimplemented sources as (planned), fixed Go version — `f67d4dc`
- `PutIndicatorsBatch` promoted to Store interface — `f67d4dc`

### P3 Fixes (2 of 5 resolved)
- Narrative: 12 magic numbers extracted to named consts with cited sources — `fc3a3e9`
- Narrative tests: 16 new tests (17 → 33 total) with table-driven + boundary — `fc3a3e9`

### New Features (from parallel orchestrator)
- `pkg/stats/features.go`: ICEIncomeRace + CoefficientOfVariation + ReliabilityLevel
- `pkg/stats/features_test.go`: test coverage for new stat functions
- `pkg/store/migrations/007`: cv, reliability columns + factor_scores + validated_features tables
- `pkg/narrative/slot.go`: FactorScores, FactorPercentiles, ICE, Reliability fields
- `pkg/narrative/template.go`: factor-based template helpers (factorLabel, factorColor, etc.)

### Session Stats
- 9 Sonnet agents dispatched across 2 waves (3+3+3)
- Total test count: 17 → 97 (+80 new tests across 3 packages)
- TODO items closed: 25 of 29 P0-P2 items (86%)
- Seed planted: Orchestrator Blindspot — stash don't revert parallel session work

### Data Pipeline
- Expanded evidence cards to 70 (all 70 policies, 0 skipped) — `32f5032`
- Added WI DPI attendance fetcher (449 districts, chronic_absence_rate 0% null)
- Fixed BLS LAUS script (startyear/endyear params) — data still null due to daily rate limit
- Production PostGIS state: 72 counties + 1,652 tracts + 1,368 ACS + 12,200 CDC PLACES + 8,009 USDA = 22,949 indicator rows

## 2026-04-13

### Gateway & Narrative
- Wired narrative engine to gateway routes — `4edeebd`
- Fixed ACS FetchCounty: split detail/subject tables + SafeFloat string sentinel — `e205c08`

### Code Quality
- Deep code audit found 10 bugs across stats, pipeline, store — `3961a2d`
- Audit-driven sweep: 9 findings across 8 files — `b421cff`
- Fixed PostGIS-optional store + working analyze + narrative pipeline — `fc7dee6`

## 2026-04-12

### Analysis
- Multi-source evidence cards: CDC PLACES + USDA food access — `b110cb5`
- Fixed 5 data source fetchers, added WI output CSVs — `f3a1d61`
- Multi-source data ingest, idempotent migrations, county-level ACS fetch — `9b8ec01`

### Documentation
- Added README with architecture, data sources, API, and usage guide — `92311a9`

## 2026-04-11

### Infrastructure
- Phases 5+6: production deployment, national-scale fetch, CDC PLACES, EPA EJScreen — `8db0054`

## 2026-04-10

### Core Development
- v0.1 proof of concept: policy-to-evidence pipeline for Wisconsin — `f4b6ee7`
- Phases 3+4: pipeline engine, narrative generator, HTMLCraft bridge, gateway API, CLI wiring — `82d716a`

## 2026-04-09

### Foundation
- Policy record schema + Francesca Hong 2026 gubernatorial positions — `a724099`
- Phase 2 data ingest: Census API client, Python scripts, Store CRUD — `89a437d`
- Phase 1 foundation: pkg/geo, pkg/stats, pkg/store, CLI, PostGIS schema — `7680cfa`

---

## Update Conventions
- Update this file after every work session
- Use conventional commit categories: feat, fix, chore, docs, data
- Include commit hashes for traceability
- Include row counts and data state for pipeline changes
- For fixes: include the root cause, not just the symptom
- Agent sessions: append to the current date section or create a new one
