# STATUS — policy-data-infrastructure

> Rewritten 2026-11-30 from commands run that day (counts and states below were checked, not copied from the older file).
> Earlier status entries live on in CHANGELOG.md. This repository is public: no server addresses, key names, passwords or grant details here.

## Snapshot

| Item | Value |
|------|-------|
| Public instance | Wisconsin only: **72 counties, 1,542 census tracts** (`GET /v1/policy/geographies?level=county` and `?level=tract`, field `total`, checked 2026-11-30) |
| Owner | TresPies LLC (project; Apache-2.0 license) |
| Site and API | `https://policydatainfrastructure.com` and `https://api.policydatainfrastructure.com`: one Go binary on one host, behind Caddy and Cloudflare |
| Production build | Production runs the commit that /health reports (deploy/OPERATIONS.md section 1). The audit fix set (38ff034) was deployed on 2026-11-30, improvement wave 2 (980886e) on 2026-12-01 and improvement wave 3 (ca1540d) on 2026-12-03. |
| `main` | Holds the audit fix set and waves 2 and 3 (wave 3 merged 2026-12-03). `git describe --tags --always` names the current build |
| This branch | Improvement wave 4, not deployed when written. What it changes: CHANGELOG, entry dated 2026-12-10 |
| Go | 1.26 (`go.mod`). Counts: `git ls-files '*.go' \| grep -vc _test.go` (non-test files), `git ls-files '*_test.go' \| wc -l` (test files) |
| Python | 38 tracked scripts under `ingest/` and `analysis/`; Python 3.11+ |
| Migrations | `ls pkg/store/migrations/*.up.sql \| wc -l` (`pkg/store/migrations/`). Applied ones are recorded in a ledger table; `pdi serve` applies pending ones at startup, `pdi migrate up` does it by hand (`pdi migrate down` is not implemented) |
| Source adapters | 16 (`pkg/datasource/`, not counting the registry, FIPS and national helpers) |
| Evidence cards | 70, one per Francesca Hong policy position (`cmd/pdi/frontend/evidence_cards.json`) |
| Policy positions | 85 rows in `data/policies/`: 70 Francesca Hong (Wisconsin governor, 2026) and 15 Zohran Mamdani (New York City, out of state) |
| Stored analyses | `GET /v1/policy/analyses` lists them. Any with an old vintage label should be re-run or retired: see `deploy/OPERATIONS.md` section 9 |
| Variables | The live `/v1/policy/variables` lists them with their source. Source ids seen on 2026-11-30: `acs-5yr`, `usda-food`, `cdc-places`, `cdc-svi`, `fbi-nibrs`, `fcc-broadband` |

How many sources have data is reported by `GET /v1/policy/sources` (`sources_with_data`); do not copy a number from this file.

## Pages (on `main`)

Routes served from the embedded frontend, extensionless: `/` (explorer home), `/county`, `/compare`, `/evidence`, `/candidates`, `/map`, `/narrative`, `/about`, `/composite`, `/chat`, `/privacy`, `/accessibility`, `/data`, plus `/es/<page>` Spanish twins. `.html` paths 404.

The `/map` page needs its two boundary files in the embedded frontend. They are tracked in git, and a test fails if any file a page refers to is missing from the embedded frontend. `/explorer` answers 301 to `/`.

## Data

- Census figures are ACS 2020-2024 5-year estimates, vintage string `ACS-2024-5yr`.
- Housing cost burden after the 2026-09-30 correction: see CHANGELOG. The embedded map boundary files carried the old wrong values and were recomputed on this branch (CHANGELOG, 2026-11-30).
- CDC PLACES values are the 2025 release (mostly 2023 survey data), stored under the key `CDC-PLACES-2023`. The label people see is "CDC PLACES, 2025 release (2023 survey data)".
- EPA EJScreen was taken down by the EPA on 2025-02-05 and is not a live source.
- Spatial cluster labels: quadrant 1 = HH, 2 = LH, 3 = LL, 4 = HL. The Python generator used a wrong mapping until the 2026-11-30 audit fix set; stored labels are recomputed from the stored quadrant code by a migration.

## Known gaps

- What is deployed and from which branch: see the Production build row above.
- The natural-language chat lane needs a planner configured by the operator (TODO.md); without one, free-form data questions go to the general model.
- The evidence cards' source tables for the generator (`analysis/output/*.csv`) are not in the repository, so the cards could not be regenerated; their wording was repaired in place and no number changed (CHANGELOG).
- Check that the backup timer (`deploy/backup-native.sh` and its timer) is installed and that an offsite target is set.
- Check origin lock-down, uptime monitoring and alerts against `deploy/OPERATIONS.md` sections 4 and 7.

## Owner-only steps

Check that GitHub Pages is off and the custom domain removed (repository settings); check that the unit files and the Caddyfile are installed and the origin accepts only Cloudflare; check that the production database password is not the development default; enable Dependabot alerts and branch protection; review migration changes before a deploy; decide on the stored April 2026 analyses.
