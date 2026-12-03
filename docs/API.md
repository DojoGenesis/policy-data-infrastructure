# Policy Data Infrastructure API reference

This is the reference for the HTTP API that `pdi serve` provides. The routes are registered in `pkg/gateway/plugin.go` (`RegisterRoutes`), `pkg/gateway/chat.go` and `cmd/pdi/serve.go`. A script checks every behaviour marked **(checked)** against a running server: `python3 scripts/pdi-api-check.py <base URL> --no-post`.

All paths below that start with `/geographies`, `/variables`, `/sources`, `/analyses`, `/policies`, `/evidence-cards`, `/query`, `/compare`, `/composite`, `/aggregate`, `/generate`, `/pipeline` and `/videos` sit under the prefix `/v1/policy`. `/health`, `/readyz` and `/v1/chat` sit as written.

## Conventions

### Errors

Every error is JSON in one shape, with a plain message and a code. Internal text (database messages, file paths, stack traces) goes to the server log, never into a reply.

```json
{"error": "No geography has that GEOID.", "code": "not_found"}
```

| Code | Status | Meaning |
|---|---|---|
| `invalid_request` | 400 | A parameter or body field is missing, malformed or out of range (also a boolean flag that is not a boolean). |
| `invalid_paging` | 400 | `limit` is negative, not a number or over 10000, or `offset` is negative. |
| `invalid_id` | 400 | An id that must be a UUID is not one. |
| `not_found` | 404 | No such geography, analysis, policy, variable, video or template. |
| `request_too_large` | 413 | A JSON body is over 262,144 bytes (256 KiB), or a chat question is too long. |
| `prompt_too_large` | 413 | A `/v1/chat` prompt is over 65,536 characters. |
| `origin_not_allowed` | 403 | A POST came from an origin that is not allowed (see CORS). |
| `authentication_required` | 401 | A route that needs a bearer token got none or a wrong one. |
| `not_implemented` | 501 | The route exists but the feature is not built (the pipeline routes). |
| `service_unavailable` | 503 | A dependency is missing: the database for `/readyz`, or the chat credential for `/v1/chat`. |
| `budget_exhausted` | 429 | A daily spending or run budget is used up. |
| `internal_error` | 500 | An unexpected failure. The reply says nothing more. |

`POST /query` and `POST /compare` count each distinct id in `variable_ids` once (a repeated id changes nothing) and refuse more than 100 distinct ids with 400 `too_many_variables`, and more than 20 distinct entries in `vintage` with 400 `invalid_request`. `POST /generate/deliverable` answers a `geoid` that is not a well formed GEOID with 400 `invalid_request` (it was 404). A `HEAD` request to a path with a trailing slash gets 301 to the path without it, as `GET` does (it was 307); other methods are unchanged.

Composite requests add their own 400 codes: `too_few_geographies`, `too_many_geographies`, `too_few_variables`, `too_many_variables`, `unknown_weight_variable`. An unknown route under `/v1/` is a JSON 404; an unknown page is the HTML 404 page.

### CORS

`GET` and `HEAD` are open to any origin (`Access-Control-Allow-Origin: *`) **(checked)**. A `POST` is accepted only from the site's own origins, from `http://localhost` and `http://127.0.0.1` on any port, and from the comma-separated list in the `CORS_ORIGINS` environment variable. Any other origin gets 403 `origin_not_allowed`.

### Paging

List routes accept `limit` and `offset`. A `limit` of 0, or none, means the route's default (table below); otherwise `limit` must be 1 to 10000. A negative, non-numeric or over-10000 `limit`, or a negative `offset`, is 400 `invalid_paging` **(checked)**.

| Route | Default `limit` |
|---|---|
| `/geographies` | 50 |
| `/geographies/:geoid/children` | 200 |
| `/policies` | 100 |
| `/evidence-cards` | 50 |
| `/query` (POST body) | 50 |
| `/analyses`, `/variables`, `/sources` | none: they return the whole list. `limit` and `offset` are still validated, so a bad value is 400, but a valid one does not shorten the list. |

Lists that page report both numbers: `total` is every row that matches the filters, `count` is the number of rows in this response. A client that loops while `offset < total` sees every row. Lists that do not page return the same figure in both.

Parameter names the server does not know are ignored.

### Caching

The routes in the table below carry a strong `ETag`, and a request with a matching `If-None-Match` gets 304 with no body **(checked on `/variables`)**.

| Routes | `Cache-Control` |
|---|---|
| `/variables`, `/sources`, `/policies`, `/policies/:id`, `/evidence-cards`, `/geographies`, `/geographies/:geoid`, `/geographies/:geoid/children`, `/geographies/:geoid/indicators` | `public, max-age=300` |
| `/analyses`, `/analyses/:id`, `/analyses/:id/scores` | `no-cache` (revalidate every time) |

Catalog data can be up to five minutes old in a browser or a shared cache. Every other route carries no `ETag` and no `Cache-Control`: among them `/geographies/:geoid/ranks`, `/factors` and `/lisa-profile`, `/analyses/runs/:id`, the narrative HTML, videos, `/chat/schema`, `/health` and `/readyz`, as do errors and `POST` answers **(checked on `/ranks`)**. Event streams (`/pipeline/events`) carry no `ETag` and send `Cache-Control: no-cache`.

### Geography ids

GEOIDs are strings of digits, never numbers: 2 digits for a state (`55`), 5 for a county (`55025`), 11 for a census tract (`55025000100`), 12 for a block group. A GEOID that is well formed but not in the database is 404 `not_found` with the message `No geography has that GEOID.` on `/geographies/:geoid` and on its `/children`, `/indicators`, `/ranks`, `/factors` and `/lisa-profile` routes **(checked)**. A known GEOID that has no data on one of those routes is 200 with an empty list. On the page `/narrative?geoid=` (not an API route) a GEOID that is malformed, or has 5 digits and is not a county in the table, is the HTML 404 page; 2, 11 and 12 digit GEOIDs are 200.

### Units

An indicator's `unit` is one of these. The site's labels for them are in `cmd/pdi/frontend/lib/var-labels.js` (`UNITS`).

| `unit` | Meaning | `value_range` |
|---|---|---|
| `percent` | percent (a number from 0 to 100) | `0-100` |
| `percent_share` | share of the population | `0-1` |
| `dollars` | dollars | `unbounded` |
| `count` | count | `unbounded` |
| `percentile` | percentile among Wisconsin counties (0 to 1) | `0-1` |
| `rate_per_100k` | rate per 100,000 people | `unbounded` |
| `per_1000_households` | per 1,000 households | |
| `flag` | yes or no | `0/1` |
| `ratio` | ratio | |
| `index` | index | |
| `%` | percent (older rows) | `0-100` |
| `$` | dollars (older rows) | `unbounded` |

`value_range` is what `GET /variables` reports for a unit with a known scale; a blank cell means the route omits the field for that unit, because no range is claimed (a rate per 1,000 households is not capped at 1,000).

`direction` is `higher_is_better`, `lower_is_better` or empty.

## Service routes

### GET /health

Liveness. Always 200 while the process runs. Does not touch the database.

```json
{"status": "ok", "version": "v0.1.0-182-g38ff034", "commit": "38ff034"}
```

A binary built without the version flags answers `"version": "dev"` and `"commit": "unknown"`. After a deploy, compare `commit` with the commit you meant to ship. No `ETag`.

### GET /readyz

Readiness. 200 `{"status": "ready"}` when the database answers within three seconds, otherwise 503 `service_unavailable`. No `ETag`.

### POST /v1/chat

A proxy to the chat service. The server fixes the provider, the model and the token limit itself and ignores any other client field.

| Body field | Type | Notes |
|---|---|---|
| `message` | string | required |
| `session_id` | string | optional |
| `system_prompt` | string | optional, at most 65,536 characters (413 `prompt_too_large`) |

Answers 503 `service_unavailable` when no chat credential is configured, 429 `budget_exhausted` when the daily budget is used up, and a streamed reply otherwise. The question length and the per-visitor limit are enforced on the server.

## Geographies

### GET /geographies

List geographies. Retired rows (tracts replaced by a later census vintage, kept for their old data) are left out unless asked for.

| Parameter | Type | Default | Notes |
|---|---|---|---|
| `level` | string | all | `state`, `county`, `tract` or `block_group`; else 400 |
| `state_fips` | string | all | 2 digits |
| `county_fips` | string | all | exactly 3 digits (`025`); anything else is 400 `invalid_request` |
| `name` | string | all | name search |
| `parent_geoid` | string | all | the `parent_geoid` column is empty in the Wisconsin instance, so this filter matches nothing; use `/geographies/:geoid/children` |
| `include_retired` | boolean | false | a value `strconv.ParseBool` refuses is 400 `invalid_request` |
| `retired_only` | boolean | false | same rule |
| `limit`, `offset` | integer | 50, 0 | see Paging |

Response: `items` (geography objects), `total`, `count`, `limit`, `offset`. **(checked: total 72 for `level=county`, 1542 for `level=tract`)**

A geography object has `geoid`, `level`, `name`, `land_area_m2` and, when known, `parent_geoid`, `state_fips`, `county_fips`, `population`, `lat`, `lon`. Unknown `population`, `lat` and `lon` are left out, never sent as 0. A retired row also has `retired: true` and `retired_at` (a date, `YYYY-MM-DD`, UTC); current rows have neither field **(checked: tract `55001950202` answers `retired: true`)**. The reason a row was retired is not exposed.

### GET /geographies/:geoid

One geography, with its latest indicators and, when `analysis_id` is given, its scores.

| Parameter | Type | Notes |
|---|---|---|
| `vintage` | string | one or more vintages, comma separated; default is the latest of each indicator |
| `analysis_id` | UUID | adds `scores`; a malformed id is 400 `invalid_id` |

Response: the geography object plus `indicators` and `scores`. Status 404 for an unknown GEOID.

### GET /geographies/:geoid/children

Child geographies (the tracts of a county). Parameters: `limit` (default 200), `offset`. Response: `items`, `total`, `count`, `limit`, `offset`. **(checked: Dane County has 125 tracts)** 404 `not_found` for an unknown parent **(checked)**.

### GET /geographies/:geoid/indicators

Indicator values for a geography.

| Parameter | Type | Default | Notes |
|---|---|---|---|
| `variable_id` | string, repeatable | all | |
| `vintage` | string | latest | comma separated for several; turns `latest` off |
| `latest` | boolean | true | `false` returns every vintage; a value `strconv.ParseBool` refuses is 400 `invalid_request` |

Response: `geoid`, `indicators`, `total`. Each indicator has `variable_id`, `vintage`, `value` (null when missing or suppressed), and, when present, `name`, `unit`, `direction`, `margin_of_error`, `cv`, `reliability` (`high`, `medium` or `low`), `raw_value`. 404 for an unknown GEOID.

### GET /geographies/:geoid/ranks

The geography's percentile rank for each variable among peers of the same level. Response: `geoid`, `ranks` (an object keyed by variable id), `total`. 404 for an unknown GEOID.

### GET /geographies/:geoid/factors

Factor scores. Response: `geoid`, `factors` (each with `factor_name`, `factor_score`, `factor_percentile`, `loadings_json`, `analysis_vintage`), `total`. 404 for an unknown GEOID.

### GET /geographies/:geoid/lisa-profile

The spatial-cluster counts for the tracts of one county, from one analysis. Parameter: `analysis_id` (default: the most recent). Response: `geoid`, `analysis_id`, `analysis_name`, `variable_id`, `variable_name`, `total_tracts` (distinct tracts), `clusters` (each `cluster` and `count`), `analyses_available` (each `id`, `name`, `variable_id`). 404 for an unknown GEOID.

### POST /query

A geography query with optional inline indicators. Body fields: `level`, `parent_geoid`, `state_fips`, `county_fips` (exactly 3 digits, else 400), `name_search`, `limit` (default 50), `offset`, `variable_ids`, `vintage`, `include_retired`, `retired_only`. Response: as `GET /geographies`, with `indicators` on each item when `variable_ids` is given.

### POST /compare

Two geographies side by side. Body: `geoid1` and `geoid2` (required), `variable_ids` (default: all), `vintage`. Response: `geography1`, `geography2`, `differences` (each `variable_id`, `vintage`, `value1`, `value2`, `diff`, `pct_diff`). The differences come sorted by `variable_id`, then `vintage`, so two identical requests give identical bodies.

## Catalog

### GET /variables

The variable catalog. Response: `variables`, `total`, `count`. Each variable has `id`, `name`, `source_id`, `levels_with_data` (the levels that hold values) and, when present, `description`, `unit`, `direction`, `source_name`. Each variable also has `variable_id` (always equal to `id`: the name `/indicators` and `/composite` use) and, when its unit has a known scale, `value_range`: `0-100` (`percent`, `%`), `0-1` (`percent_share`, `percentile`), `0/1` (`flag`) or `unbounded` (`count`, `dollars`, `$`, `rate_per_100k`). There is no `value_range` for `per_1000_households`, `ratio` or `index` (see Units). **(checked: carries an `ETag` and answers 304)**

### GET /sources

The data sources. Response: `sources`, `total`, `count`, `sources_with_data` and the matching `sources_loaded`, `sources_loaded_ok`, `sources_with_data_ok`. What the numbers count: `total` is every source listed (each registered source with a catalogued variable, plus any retired one); `sources_loaded` is the sources with at least one catalogued variable, whether or not they hold values (it leaves out the retired one); `sources_with_data` is the sources that hold stored values, from the database's own count. For "how many sources have data", read `sources_with_data`. When `sources_loaded_ok` or `sources_with_data_ok` is `false`, that figure is a fallback because a lookup failed. Each source has `id`, `name`, `type`, `levels`, `status` (`loaded`, `not_loaded` or `retired`), `variables` (a count), `note` and, when present, `description`. Which sources hold data is answered by this route, not by the README.

### GET /policies

Policy positions. Parameters: `candidate`, `category`, `state`, `limit` (default 100), `offset`. Response: `policies`, `total`, `count`. Each policy has `id`, `candidate`, `category`, `title` and, when present, `office`, `state`, `description`, `equity_dimension`, `geographic_scope`.

### GET /policies/:id

One policy. 400 `invalid_id` for a malformed id, 404 `not_found` for an unknown one.

### GET /evidence-cards

Evidence cards. Parameters: `category`, `equity_dimension`, `policy_id`, `limit` (default 50), `offset`. Response: `cards`, `total`, `count`, `limit`, `offset`. Each card has `policy_id`, `policy_title`, `category`, `equity_dimension`, `findings`, `indicators`, `statewide_context` and, when present, `title`, `key_finding`, `data_quality`, `county_variation`, `top_need_counties`, `bottom_need_counties`.

## Analyses

### GET /analyses

Summaries of every stored analysis, newest first. Response: `analyses`, `total`, `count`. Each row has `id`, `type`, `computed_at`, `score_count` and, when present, `scope_geoid`, `scope_level`, `vintage`, plus `parameters`: always a JSON object (`{}` when there are none), the same object `GET /analyses/:id` returns **(checked)**. A single-variable run carries `variable_id` or `variable` (a string) in `parameters`; a multi-variable run carries `variables` (an array). Read `parameters.variable_id || parameters.variable`.

### GET /analyses/:id

One analysis with its computed results. Response: `id`, `type`, `scope_geoid`, `scope_level`, `parameters`, `results`, `vintage`. `parameters` is always a JSON object (`{}` when there are none). 400 `invalid_id` for a malformed id, 404 `not_found` for an unknown one.

### GET /analyses/:id/scores

Per-geography scores of one analysis. Parameter: `tier`. Response: `scores` (each `analysis_id`, `geoid`, `score`, `rank`, `percentile`, `tier`, `details`), `total`, `count`. 404 `not_found` with the message `No analysis has that id.` for an id that is a UUID but names no analysis **(checked)**.

### POST /analyses

Queue a run, or return a cached result. When the server has `PDI_RUN_TOKEN` set, the route needs `Authorization: Bearer ...` and answers 401 `authentication_required` without it. With no token set, the route is open and only the run budget limits it (429), so a server that should not accept runs from the public must set the token. Body: `type`, `scope_level`, `scope_geoid` (all required), `vintage`, `parameters`. Answers 200 with `analysis_id` and `cached: true` when an identical analysis exists, 202 with `run_id` and a `Location` header for a queued run, 422 for a run that cannot be made, 429 when the run budget is used up.

### GET /analyses/runs/:id

A queued run's state. Response: `run_id`, `type`, `status`, `error`, `analysis_id` (once done), `scope_level`, `scope_geoid`, `vintage`, `parameters`, `requested_at`, `started_at`, `finished_at`.

### POST /aggregate

One statistic over one variable. Body: `variable_id`, `level`, `function` (required; `avg`, `sum`, `min`, `max`, `stddev` or `count`), `state_fips`. 404 for an unknown variable.

### POST /composite

A composite index over a set of geographies. Body: `geoids` (2 to 100 distinct), `variable_ids` (2 to 25), `weights` (an object keyed by variable id), `method` (`geometric_mean`, the default, or `weighted_zscore`), `perturbation` (default 0.20). Response: `scores` (each `geoid`, `score`, `contributing_variables`, `missing_variables`), `sensitivity`, `method`, `variable_ids`. The refusals are the composite codes under Errors.

## Generated documents

### POST /generate/narrative

Narrative HTML for one geography. Body: `geoid` and `analysis_id` (required), `vintage`, `template`, `count` (at most 20). Returns JSON (`geoid`, `html`, `vintage`), or the HTML itself when the request has `Accept: text/html`.

### GET /generate/narrative/:analysis_id

The narrative as a standalone HTML page. Parameters: `scope` (a GEOID of 2, 5, 11 or 12 digits), `template` (`five_mornings`, `equity_profile` or `comparison_brief`; default `five_mornings`). 404 `not_found` with the message `No analysis has that id.` for a UUID that names no analysis **(checked)**, 404 for an unknown template, 400 `invalid_id` for a malformed id. No `ETag`.

### POST /generate/deliverable

A single-file HTML brief for one geography, sent as an attachment. Body: `geoid` (required), `title`, `vintage`, `template_id`, `include_map`, `include_charts`, `map_center`, `map_zoom`, `tile_layer`, `components`.

### GET /videos/:name

Caption and overlay data for one of the pre-rendered videos (`bootstrap_ci`, `ice`, `lisa_cluster_map`, `pipeline_dag`, `quantile_classification`, `zscore`). Parameter: `geoid`. Response: `video_name`, `geoid`, `county_name`, `overlay_stats`, `captions`, `fallback` (true when no GEOID was given). 404 for another name.

## Pipeline routes

### POST /pipeline/run

The body needs `source` (400 `invalid_request` without it). Otherwise answers 501 `not_implemented`.

### GET /pipeline/events

A server-sent event stream that opens, reports that the pipeline is not implemented and closes. Needs `run_id` (400 without it). No `ETag`.

## Grounded chat

`GET /chat/schema` describes what the structured query lane can answer (operations, levels, aggregates, indicators, vintage, `planner_configured`, `counts`). `POST /chat/query` answers a structured question from the database. `POST /chat` (plain-language questions) exists only when an operator switches it on and gives it a daily budget; otherwise the route is absent. These sit under `/v1/policy`.

## Security headers

Every response carries a `Content-Security-Policy`, a `Permissions-Policy` and `X-Content-Type-Options: nosniff`. A page's policy lists the hashes of that page's own inline scripts in `script-src`, computed when the server starts, and has no `'unsafe-inline'` for scripts **(checked on the home page)**. `'unsafe-eval'` appears only on a page that uses Alpine.js, so `/privacy` does not have it **(checked)**. JSON and static answers carry the fallback policy in `pkg/gateway/httpmw.go`.
