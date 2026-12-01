# STATUS — policy-data-infrastructure

> Rewritten 2026-11-30 from commands run that day (counts and states below were checked, not copied from the older file).
> Earlier status entries live on in CHANGELOG.md. This repository is public: no server addresses, key names, passwords or grant details here.

## Snapshot

| Item | Value |
|------|-------|
| Public instance | Wisconsin only: **72 counties, 1,542 census tracts** (`GET /v1/policy/geographies?level=county` and `?level=tract`, field `total`, checked 2026-11-30) |
| Owner | TresPies LLC (project; Apache-2.0 license) |
| Site and API | `https://policydatainfrastructure.com` and `https://api.policydatainfrastructure.com`: one Go binary on one host, behind Caddy and Cloudflare |
| Production build | `v0.1.0-173-g3ddac10`, deployed 2026-09-30 (CHANGELOG). The live `/health` answers `{"status":"ok"}` with no version field, which is consistent with that build: the version handler landed after it |
| `main` | `v0.1.0-181-ge94048e` (`git describe`), eight commits ahead of production. Not deployed |
| This fix set | Branch `fix/pip-267-audit`. **Not deployed.** What it changes: CHANGELOG, entry dated 2026-11-30 |
| Go | 1.26 (`go.mod`); 89 non-test Go files, 44 test files (`git ls-files`) |
| Python | 38 tracked scripts under `ingest/` and `analysis/`; Python 3.11+ |
| Migrations | 20 on `main` (`pkg/store/migrations/`). Applied ones are recorded in a ledger table; `pdi serve` applies pending ones at startup, `pdi migrate up` / `down` do it by hand |
| Source adapters | 16 (`pkg/datasource/`, not counting the registry, FIPS and national helpers) |
| Evidence cards | 70, one per Francesca Hong policy position (`cmd/pdi/frontend/evidence_cards.json`) |
| Policy positions | 85 rows in `data/policies/`: 70 Francesca Hong (Wisconsin governor, 2026) and 15 Zohran Mamdani (New York City, out of state) |
| Stored analyses | 38 on the live API (2026-11-30). Some are from April 2026 with old vintage labels: see `deploy/OPERATIONS.md` section 9 |
| Variables | The live `/v1/policy/variables` lists them with their source. Source ids seen on 2026-11-30: `acs-5yr`, `usda-food`, `cdc-places`, `cdc-svi`, `fbi-nibrs`, `fcc-broadband` |

How many sources have data is reported by `GET /v1/policy/sources` (`sources_with_data`); do not copy a number from this file.

## Pages (on `main`)

Routes served from the embedded frontend, extensionless: `/` (explorer home), `/county`, `/compare`, `/evidence`, `/candidates`, `/map`, `/explorer`, `/narrative`, `/about`, `/composite`, `/chat`, plus `/es/<page>` Spanish twins. `.html` paths 404.

The live site's `/map` loaded blank because its two boundary files were never in git. They are tracked on this branch, and a test fails if any file a page refers to is missing from the embedded frontend.

## Data

- Census figures are ACS 2020-2024 5-year estimates, vintage string `ACS-2024-5yr`.
- Housing cost burden after the 2026-09-30 correction: see CHANGELOG. The embedded map boundary files carried the old wrong values and were recomputed on this branch (CHANGELOG, 2026-11-30).
- CDC PLACES values are the 2025 release (mostly 2023 survey data), stored under the key `CDC-PLACES-2023`. The label people see is "CDC PLACES, 2025 release (2023 survey data)".
- EPA EJScreen was taken down by the EPA on 2025-02-05 and is not a live source.
- Spatial cluster labels: quadrant 1 = HH, 2 = LH, 3 = LL, 4 = HL. The Python generator used a wrong mapping until this fix set; stored labels are recomputed from the stored quadrant code by a migration (not deployed).

## Known gaps

- Production is behind `main` and behind this branch. Nothing here changes the live site until a rebuild and release.
- The chat planner is not configured on production, so free-form data questions fall back to the general model (TODO.md).
- The evidence cards' source tables for the generator (`analysis/output/*.csv`) are not in the repository, so the cards could not be regenerated; their wording was repaired in place and no number changed (CHANGELOG).
- The backup of the production database is defined here (`deploy/backup-native.sh` and timer) but is not installed until the operator does it, and there is no offsite copy yet.
- Origin lock-down, uptime monitoring and alerts are described in `deploy/OPERATIONS.md` and need the operator.

## Owner-only steps

Switch off GitHub Pages and remove the custom domain (repository settings); install the unit files and the Caddyfile and restrict the origin to Cloudflare; rotate the production database password; enable Dependabot alerts and branch protection; deploy after the migration changes are reviewed; decide on the stored April 2026 analyses.
