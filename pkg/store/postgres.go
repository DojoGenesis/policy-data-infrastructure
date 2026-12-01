package store

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/DojoGenesis/policy-data-infrastructure/pkg/geo"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// PostgresStore is the PostgreSQL implementation of Store backed by a pgxpool.
type PostgresStore struct {
	pool        *pgxpool.Pool
	hasPostGIS  bool          // true when PostGIS extension is installed and centroid column exists
	lastMigrate MigrateReport // what the most recent Migrate call did
}

// NewPostgresStore creates a pgxpool from connString, runs all pending
// migrations, and returns a ready-to-use *PostgresStore.
func NewPostgresStore(ctx context.Context, connString string) (*PostgresStore, error) {
	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		return nil, fmt.Errorf("store: open pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("store: ping: %w", err)
	}

	s := &PostgresStore{pool: pool}
	if err := s.Migrate(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("store: migrate: %w", err)
	}

	// Detect PostGIS: check if centroid column exists on geographies table.
	var hasCentroid bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_name = 'geographies' AND column_name = 'centroid'
		)`).Scan(&hasCentroid); err != nil {
		// Non-fatal: default to false (no spatial queries).
		hasCentroid = false
	}
	s.hasPostGIS = hasCentroid

	return s, nil
}

// Ping verifies database connectivity by executing a lightweight query.
func (s *PostgresStore) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// Close releases all connections in the pool.
func (s *PostgresStore) Close() error {
	s.pool.Close()
	return nil
}

// RefreshViews refreshes the indicators_latest materialized view concurrently
// so reads are not blocked during the refresh.
func (s *PostgresStore) RefreshViews(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, "REFRESH MATERIALIZED VIEW CONCURRENTLY indicators_latest")
	if err != nil {
		return fmt.Errorf("store: RefreshViews: %w", err)
	}
	return nil
}

// --- Geography operations ---

// PutGeographies upserts a batch of Geography records using a pgx Batch.
// Each row is upserted via ON CONFLICT (geoid) DO UPDATE. Boundary and centroid
// columns are only written when PostGIS is available; to load boundaries, use
// ogr2ogr or the TIGER loader which writes geometry directly via SQL.
func (s *PostgresStore) PutGeographies(ctx context.Context, geos []geo.Geography) error {
	if len(geos) == 0 {
		return nil
	}

	var upsertSQL string
	if s.hasPostGIS {
		upsertSQL = `
INSERT INTO geographies
    (geoid, level, parent_geoid, name, state_fips, county_fips, population, land_area_m2, boundary, centroid)
VALUES (
    $1, $2::geo_level,
    NULLIF($3, ''),
    $4,
    NULLIF($5, ''),
    NULLIF($6, ''),
    $7, $8,
    CASE WHEN $9 = '' THEN NULL ELSE ST_GeomFromGeoJSON($9) END,
    CASE WHEN $9 = '' THEN NULL ELSE ST_Centroid(ST_GeomFromGeoJSON($9)) END
)
ON CONFLICT (geoid) DO UPDATE SET
    level        = EXCLUDED.level,
    parent_geoid = EXCLUDED.parent_geoid,
    name         = EXCLUDED.name,
    state_fips   = EXCLUDED.state_fips,
    county_fips  = EXCLUDED.county_fips,
    population   = EXCLUDED.population,
    land_area_m2 = EXCLUDED.land_area_m2,
    boundary     = EXCLUDED.boundary,
    centroid     = EXCLUDED.centroid,
    updated_at   = now()`
	} else {
		upsertSQL = `
INSERT INTO geographies
    (geoid, level, parent_geoid, name, state_fips, county_fips, population, land_area_m2)
VALUES (
    $1, $2::geo_level,
    NULLIF($3, ''),
    $4,
    NULLIF($5, ''),
    NULLIF($6, ''),
    $7, $8
)
ON CONFLICT (geoid) DO UPDATE SET
    level        = EXCLUDED.level,
    parent_geoid = EXCLUDED.parent_geoid,
    name         = EXCLUDED.name,
    state_fips   = EXCLUDED.state_fips,
    county_fips  = EXCLUDED.county_fips,
    population   = EXCLUDED.population,
    land_area_m2 = EXCLUDED.land_area_m2,
    updated_at   = now()`
	}

	batch := &pgx.Batch{}
	for _, g := range geos {
		if s.hasPostGIS {
			batch.Queue(upsertSQL,
				g.GEOID,
				string(g.Level),
				g.ParentGEOID,
				g.Name,
				g.StateFIPS,
				g.CountyFIPS,
				g.Population,
				g.LandAreaM2,
				"", // boundary GeoJSON placeholder
			)
		} else {
			batch.Queue(upsertSQL,
				g.GEOID,
				string(g.Level),
				g.ParentGEOID,
				g.Name,
				g.StateFIPS,
				g.CountyFIPS,
				g.Population,
				g.LandAreaM2,
			)
		}
	}

	br := s.pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := range geos {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("store: PutGeographies[%d] geoid=%s: %w", i, geos[i].GEOID, err)
		}
	}
	return nil
}

// GetGeography retrieves a single Geography by GEOID, returning the boundary
// as a GeoJSON string in the BoundaryGeoJSON field of the returned record.
// The Lat/Lon fields are populated from the stored centroid.
//
// Retired geographies (migration 013) are NOT filtered out here. Supplying an
// exact GEOID is already an explicit request for that specific row, and hiding
// it would both 404 existing deep links and make the historical profiles that
// ADR-012 §Integration 5 depends on unreachable. Lifecycle filtering belongs
// to the listing paths (QueryGeographies / CountGeographies), where the caller
// asks an open question and expects an answer about the present.
func (s *PostgresStore) GetGeography(ctx context.Context, geoid string) (*geo.Geography, error) {
	latLonExpr := "0::float8, 0::float8"
	if s.hasPostGIS {
		latLonExpr = "COALESCE(ST_Y(centroid), 0), COALESCE(ST_X(centroid), 0)"
	}
	q := fmt.Sprintf(`
SELECT
    geoid, level, COALESCE(parent_geoid,''), name,
    COALESCE(state_fips,''), COALESCE(county_fips,''),
    %s, COALESCE(land_area_m2, 0),
    %s,
    retired_at
FROM geographies
WHERE geoid = $1`, populationExpr, latLonExpr)

	row := s.pool.QueryRow(ctx, q, geoid)

	var g geo.Geography
	var level string
	var retiredAt *time.Time // NULL for a current geography
	err := row.Scan(
		&g.GEOID, &level, &g.ParentGEOID, &g.Name,
		&g.StateFIPS, &g.CountyFIPS,
		&g.Population, &g.LandAreaM2,
		&g.Lat, &g.Lon,
		&retiredAt,
	)
	g.RetiredAt = retiredAt
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("store: GetGeography: geoid %q not found", geoid)
		}
		return nil, fmt.Errorf("store: GetGeography: %w", err)
	}
	g.Level = geo.Level(level)
	return &g, nil
}

// populationExpr is the population a geography read reports: the latest ACS
// total_population indicator when one is loaded, else the stored column, else
// 0 (which geo.Geography's omitempty tag drops from JSON as unknown). The
// stored column is an older census figure for counties and empty for every
// tract, which is why the county header and the county's own indicator table
// used to disagree. A correlated lookup on indicators_latest's unique
// (geoid, variable_id) index rather than a join, so geoWhereClause's bare
// column names stay unambiguous.
const populationExpr = `COALESCE((SELECT ROUND(il.value)::int FROM indicators_latest il
        WHERE il.geoid = geographies.geoid AND il.variable_id = 'total_population'),
        population, 0)`

// escapeLike escapes the LIKE metacharacters \, % and _ with a backslash.
func escapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}

// geoWhereClause builds the WHERE fragment and positional arguments shared by
// QueryGeographies and CountGeographies, so that a listing and its total can
// never disagree about which rows match. The returned clause is either empty
// or begins with "WHERE ".
//
// The lifecycle predicate is always present: retired geographies (migration
// 013) are filtered out unless the caller opts in, which keeps every default
// read describing the current census vintage.
func geoWhereClause(q GeoQuery) (string, []interface{}) {
	args := []interface{}{}
	idx := 1

	var where []string

	if q.Level != "" {
		where = append(where, fmt.Sprintf("level = $%d::geo_level", idx))
		args = append(args, string(q.Level))
		idx++
	}
	if q.ParentGEOID != "" {
		// parent_geoid is empty on every loaded row (the loaders never set
		// it), so a stored-parent match alone returns nothing. When the
		// column is empty the parent is derived from the GEOID prefix: a
		// state's children are its 5-digit counties, a county's are its
		// 11-digit tracts, a tract's are its 12-digit block groups. left()
		// rather than LIKE so the parent value carries no wildcards.
		where = append(where, fmt.Sprintf(
			"(parent_geoid = $%[1]d OR (COALESCE(parent_geoid, '') = '' AND left(geoid, length($%[1]d)) = $%[1]d "+
				"AND length(geoid) = CASE length($%[1]d) WHEN 2 THEN 5 WHEN 5 THEN 11 WHEN 11 THEN 12 END))", idx))
		args = append(args, q.ParentGEOID)
		idx++
	}
	if q.StateFIPS != "" {
		where = append(where, fmt.Sprintf("state_fips = $%d", idx))
		args = append(args, q.StateFIPS)
		idx++
	}
	if q.CountyFIPS != "" {
		where = append(where, fmt.Sprintf("county_fips = $%d", idx))
		args = append(args, q.CountyFIPS)
		idx++
	}
	if q.NameSearch != "" {
		// Escape LIKE metacharacters so "%" or "_" in a search matches
		// literally instead of acting as a wildcard.
		where = append(where, fmt.Sprintf(`name ILIKE '%%' || $%d || '%%' ESCAPE '\'`, idx))
		args = append(args, escapeLike(q.NameSearch))
		idx++
	}

	switch {
	case q.RetiredOnly:
		where = append(where, "retired_at IS NOT NULL")
	case q.IncludeRetired:
		// No lifecycle predicate — current and retired rows both match.
	default:
		where = append(where, "retired_at IS NULL")
	}

	if len(where) == 0 {
		return "", args
	}
	return "WHERE " + strings.Join(where, " AND "), args
}

// QueryGeographies returns geographies matching the given filter. All filter
// fields are optional; an empty GeoQuery returns every CURRENT geography up to
// Limit rows — retired geographies require q.IncludeRetired or q.RetiredOnly.
func (s *PostgresStore) QueryGeographies(ctx context.Context, q GeoQuery) ([]geo.Geography, error) {
	if err := validatePaging(q.Limit, q.Offset); err != nil {
		return nil, fmt.Errorf("store: QueryGeographies: %w", err)
	}
	whereClause, args := geoWhereClause(q)

	limit := q.Limit
	if limit == 0 {
		limit = 1000
	}
	offset := q.Offset

	// Without PostGIS (production today) there is no stored centroid, so
	// lat/lon scan as 0 and geo.Geography's omitempty tags drop them from
	// JSON: unknown, not "0,0".
	latLonExpr := "0::float8, 0::float8"
	if s.hasPostGIS {
		latLonExpr = "COALESCE(ST_Y(centroid), 0), COALESCE(ST_X(centroid), 0)"
	}
	sql := fmt.Sprintf(`
SELECT
    geoid, level, COALESCE(parent_geoid,''), name,
    COALESCE(state_fips,''), COALESCE(county_fips,''),
    %s, COALESCE(land_area_m2, 0),
    %s,
    retired_at
FROM geographies
%s
ORDER BY geoid
LIMIT %d OFFSET %d`, populationExpr, latLonExpr, whereClause, limit, offset)

	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("store: QueryGeographies: %w", err)
	}
	defer rows.Close()

	var result []geo.Geography
	for rows.Next() {
		var g geo.Geography
		var level string
		var retiredAt *time.Time
		if err := rows.Scan(
			&g.GEOID, &level, &g.ParentGEOID, &g.Name,
			&g.StateFIPS, &g.CountyFIPS,
			&g.Population, &g.LandAreaM2,
			&g.Lat, &g.Lon,
			&retiredAt,
		); err != nil {
			return nil, fmt.Errorf("store: QueryGeographies scan: %w", err)
		}
		g.Level = geo.Level(level)
		g.RetiredAt = retiredAt
		result = append(result, g)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: QueryGeographies rows: %w", err)
	}
	return result, nil
}

// CountGeographies returns how many geographies match q's filters, ignoring
// q.Limit and q.Offset. It shares geoWhereClause with QueryGeographies so the
// count always describes the same row set the listing pages through — a client
// paginating on this number will not stop early.
func (s *PostgresStore) CountGeographies(ctx context.Context, q GeoQuery) (int, error) {
	whereClause, args := geoWhereClause(q)

	sql := "SELECT COUNT(*) FROM geographies " + whereClause

	var n int
	if err := s.pool.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		return 0, fmt.Errorf("store: CountGeographies: %w", err)
	}
	return n, nil
}

// --- Indicator operations ---

// PutIndicators bulk-upserts Indicator records using a two-step COPY+INSERT
// approach: rows are COPYed into a temp table, then merged into the indicators
// table with ON CONFLICT DO UPDATE. This is the fastest path for large batches
// while still supporting upsert semantics.
func (s *PostgresStore) PutIndicators(ctx context.Context, indicators []Indicator) error {
	if len(indicators) == 0 {
		return nil
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("store: PutIndicators begin tx: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	_, err = tx.Exec(ctx, `
CREATE TEMP TABLE indicators_stage (
    geoid          TEXT,
    variable_id    TEXT,
    vintage        TEXT,
    value          DOUBLE PRECISION,
    margin_of_error DOUBLE PRECISION,
    cv             DOUBLE PRECISION,
    reliability    TEXT,
    raw_value      TEXT
) ON COMMIT DROP`)
	if err != nil {
		return fmt.Errorf("store: PutIndicators create temp table: %w", err)
	}

	rows := make([][]interface{}, 0, len(indicators))
	for _, ind := range indicators {
		rows = append(rows, []interface{}{
			ind.GEOID,
			ind.VariableID,
			ind.Vintage,
			ind.Value,
			ind.MarginOfError,
			ind.CV,
			ind.Reliability,
			ind.RawValue,
		})
	}

	_, err = tx.CopyFrom(
		ctx,
		pgx.Identifier{"indicators_stage"},
		[]string{"geoid", "variable_id", "vintage", "value", "margin_of_error", "cv", "reliability", "raw_value"},
		pgx.CopyFromRows(rows),
	)
	if err != nil {
		return fmt.Errorf("store: PutIndicators COPY: %w", err)
	}

	// reliability is an enum (reliability_level) in indicators but text in the
	// staging table, and Postgres will not implicitly cast text to an enum — so
	// this needs an explicit cast. Without it every write carrying a reliability
	// value fails; only writes that leave it empty got through, which is why the
	// existing tests never caught it. NULLIF keeps "" (Indicator.Reliability's
	// zero value) out of the enum, where it is not a valid label.
	_, err = tx.Exec(ctx, `
INSERT INTO indicators (geoid, variable_id, vintage, value, margin_of_error, cv, reliability, raw_value)
SELECT geoid, variable_id, vintage, value, margin_of_error, cv,
       NULLIF(reliability, '')::reliability_level, raw_value
FROM indicators_stage
ON CONFLICT (geoid, variable_id, vintage) DO UPDATE SET
    value           = EXCLUDED.value,
    margin_of_error = EXCLUDED.margin_of_error,
    cv              = EXCLUDED.cv,
    reliability     = EXCLUDED.reliability,
    raw_value       = EXCLUDED.raw_value,
    fetched_at      = now()`)
	if err != nil {
		return fmt.Errorf("store: PutIndicators merge: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("store: PutIndicators commit: %w", err)
	}
	return nil
}

// PutIndicatorsBatch handles large national-scale inserts by splitting indicators
// into chunks of batchSize and calling PutIndicators for each chunk. This keeps
// per-transaction memory bounded during national fetches that may produce
// hundreds of thousands of rows.
//
// batchSize <= 0 defaults to 10,000 rows per transaction.
func (s *PostgresStore) PutIndicatorsBatch(ctx context.Context, indicators []Indicator, batchSize int) error {
	if len(indicators) == 0 {
		return nil
	}
	if batchSize <= 0 {
		batchSize = 10_000
	}

	for start := 0; start < len(indicators); start += batchSize {
		end := start + batchSize
		if end > len(indicators) {
			end = len(indicators)
		}
		if err := s.PutIndicators(ctx, indicators[start:end]); err != nil {
			return fmt.Errorf("store: PutIndicatorsBatch chunk [%d:%d]: %w", start, end, err)
		}
	}
	return nil
}

// QueryIndicators returns indicators matching the given filter. When LatestOnly
// is set and no vintage filter is provided, the query reads from the
// indicators_latest materialized view which holds only the most recent vintage
// per (geoid, variable_id) pair.
func (s *PostgresStore) QueryIndicators(ctx context.Context, q IndicatorQuery) ([]Indicator, error) {
	args := []interface{}{}
	idx := 1
	var where []string

	table := "indicators"
	if q.LatestOnly && q.Vintage == "" && len(q.Vintages) == 0 {
		table = "indicators_latest"
	}

	if len(q.GEOIDs) > 0 {
		where = append(where, fmt.Sprintf("geoid = ANY($%d)", idx))
		args = append(args, q.GEOIDs)
		idx++
	}
	if len(q.VariableIDs) > 0 {
		where = append(where, fmt.Sprintf("variable_id = ANY($%d)", idx))
		args = append(args, q.VariableIDs)
		idx++
	}
	if q.Vintage != "" && len(q.Vintages) == 0 {
		q.Vintages = []string{q.Vintage}
	}
	if len(q.Vintages) > 0 {
		where = append(where, fmt.Sprintf("vintage = ANY($%d)", idx))
		args = append(args, q.Vintages)
		idx++
	}

	_ = idx // suppress unused warning after last use

	whereClause := ""
	if len(where) > 0 {
		whereClause = "WHERE " + strings.Join(where, " AND ")
	}

	rawValueExpr := "COALESCE(raw_value, '')"
	cvExpr := "cv"
	reliabilityExpr := "COALESCE(reliability::text, '')"
	if table == "indicators_latest" {
		// The view has no raw_value column; cv and reliability it HAS since
		// migration 014. This branch used to null them out too — a leftover
		// from the pre-014 view that silently stripped reliability from every
		// latest-vintage read, which is why the dashboard's badges showed "—"
		// while the data sat present in both tables (found 2026-08-08).
		rawValueExpr = "''"
	}
	sql := fmt.Sprintf(`
SELECT geoid, variable_id, vintage, value, margin_of_error, %s, %s, %s
FROM %s
%s
ORDER BY geoid, variable_id, vintage`, cvExpr, reliabilityExpr, rawValueExpr, table, whereClause)

	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("store: QueryIndicators: %w", err)
	}
	defer rows.Close()

	var result []Indicator
	for rows.Next() {
		var ind Indicator
		if err := rows.Scan(
			&ind.GEOID, &ind.VariableID, &ind.Vintage,
			&ind.Value, &ind.MarginOfError, &ind.CV, &ind.Reliability, &ind.RawValue,
		); err != nil {
			return nil, fmt.Errorf("store: QueryIndicators scan: %w", err)
		}
		result = append(result, ind)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: QueryIndicators rows: %w", err)
	}
	return result, nil
}

// Aggregate runs a statistical aggregation over a variable across all
// geographies at the given level. Supported functions: avg, sum, min, max,
// stddev, count. The query targets the indicators_latest materialized view.
//
// Retired geographies are excluded. indicators_latest resolves to the newest
// vintage each geography has, so a retired geography contributes its final
// pre-retirement value — leaving them in would silently dilute a current-vintage
// statistic with rows for places that no longer exist, and would put the
// aggregate's denominator out of step with the geography counts the API
// reports. Temporal aggregates, when needed, should opt in via a new
// AggregateQuery field rather than by removing this predicate.
func (s *PostgresStore) Aggregate(ctx context.Context, q AggregateQuery) (*AggregateResult, error) {
	allowed := map[string]bool{
		"avg": true, "sum": true, "min": true,
		"max": true, "stddev": true, "count": true,
	}
	fn := strings.ToLower(q.Function)
	if !allowed[fn] {
		return nil, fmt.Errorf("store: Aggregate: unsupported function %q", q.Function)
	}

	args := []interface{}{q.VariableID, string(q.Level)}
	var stateFIPSClause string
	if q.StateFIPS != "" {
		stateFIPSClause = "AND g.state_fips = $3"
		args = append(args, q.StateFIPS)
	}

	// stddev uses stddev_samp; count operates on non-NULL values via COUNT(value).
	var aggExpr string
	switch fn {
	case "stddev":
		aggExpr = "stddev_samp(il.value)"
	case "count":
		aggExpr = "COUNT(il.value)"
	default:
		aggExpr = fn + "(il.value)"
	}

	sql := fmt.Sprintf(`
SELECT %s, COUNT(il.value)
FROM indicators_latest il
JOIN geographies g ON g.geoid = il.geoid
WHERE il.variable_id = $1
  AND g.level = $2::geo_level
  AND g.retired_at IS NULL
  %s`, aggExpr, stateFIPSClause)

	row := s.pool.QueryRow(ctx, sql, args...)

	var aggVal *float64
	var cnt int
	if err := row.Scan(&aggVal, &cnt); err != nil {
		return nil, fmt.Errorf("store: Aggregate: %w", err)
	}

	result := &AggregateResult{Count: cnt}
	if aggVal != nil {
		result.Value = *aggVal
	}
	return result, nil
}

// --- Metadata operations ---

// QueryVariables returns all indicator_meta rows joined with their source name.
// Results are ordered by variable_id. An empty table returns an empty slice, not an error.
// CountSourcesWithData counts distinct sources holding at least one indicator
// row. It joins through indicator_meta because indicators carry a variable_id,
// not a source_id.
func (s *PostgresStore) CountSourcesWithData(ctx context.Context) (int, error) {
	const q = `
SELECT count(DISTINCT im.source_id)
FROM indicators i
JOIN indicator_meta im ON im.variable_id = i.variable_id`

	var n int
	if err := s.pool.QueryRow(ctx, q).Scan(&n); err != nil {
		return 0, fmt.Errorf("store: CountSourcesWithData: %w", err)
	}
	return n, nil
}

// RegisterSource upserts one indicator_sources row and its indicator_meta rows
// inside a single transaction, parent first.
//
// The source row is ON CONFLICT DO NOTHING: seed_sources.sql carries better
// prose than an adapter can produce, and this must not clobber it. Variable
// rows do update, because the adapter's Schema() is the authority on a
// variable's name, unit and direction.
func (s *PostgresStore) RegisterSource(ctx context.Context, src SourceMeta, vars []VariableMeta) error {
	if src.SourceID == "" {
		return fmt.Errorf("store: RegisterSource: empty source_id")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("store: RegisterSource begin tx: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	if _, err := tx.Exec(ctx, `
INSERT INTO indicator_sources (source_id, name, category, url, description)
VALUES ($1, $2, $3, NULLIF($4, ''), NULLIF($5, ''))
ON CONFLICT (source_id) DO NOTHING`,
		src.SourceID, src.Name, src.Category, src.URL, src.Description,
	); err != nil {
		return fmt.Errorf("store: RegisterSource source %q: %w", src.SourceID, err)
	}

	for _, v := range vars {
		if v.VariableID == "" {
			return fmt.Errorf("store: RegisterSource %q: variable with empty id", src.SourceID)
		}
		sourceID := v.SourceID
		if sourceID == "" {
			sourceID = src.SourceID
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO indicator_meta (variable_id, source_id, name, description, unit, direction)
VALUES ($1, $2, $3, NULLIF($4, ''), NULLIF($5, ''), NULLIF($6, ''))
ON CONFLICT (variable_id) DO UPDATE SET
    source_id   = EXCLUDED.source_id,
    name        = EXCLUDED.name,
    description = EXCLUDED.description,
    unit        = EXCLUDED.unit,
    direction   = EXCLUDED.direction`,
			v.VariableID, sourceID, v.Name, v.Description, v.Unit, v.Direction,
		); err != nil {
			return fmt.Errorf("store: RegisterSource variable %q: %w", v.VariableID, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("store: RegisterSource commit: %w", err)
	}
	return nil
}

func (s *PostgresStore) QueryVariables(ctx context.Context) ([]VariableMeta, error) {
	const q = `
SELECT im.variable_id, im.source_id, COALESCE(src.name, '') AS source_name,
       im.name, COALESCE(im.description, ''), COALESCE(im.unit, ''),
       COALESCE(im.direction, '')
FROM indicator_meta im
LEFT JOIN indicator_sources src ON src.source_id = im.source_id
ORDER BY im.variable_id`

	rows, err := s.pool.Query(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("store: QueryVariables: %w", err)
	}
	defer rows.Close()

	var result []VariableMeta
	for rows.Next() {
		var v VariableMeta
		if err := rows.Scan(
			&v.VariableID, &v.SourceID, &v.SourceName,
			&v.Name, &v.Description, &v.Unit, &v.Direction,
		); err != nil {
			return nil, fmt.Errorf("store: QueryVariables scan: %w", err)
		}
		result = append(result, v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: QueryVariables rows: %w", err)
	}
	return result, nil
}

// --- Analysis operations ---

// PutAnalysis persists an AnalysisResult and returns its UUID. Identity is
// the ADR-014 D9 cache key — (type, scope_geoid, scope_level, vintage,
// parameters) — enforced by uq_analyses_cache_key (migration 015): re-running
// an identical analysis refreshes results/computed_at on the existing row and
// returns the SAME id instead of minting a duplicate. result.ID is ignored on
// write; callers must use the returned UUID as the analysis_id in
// PutAnalysisScores. Existing scores for a refreshed analysis remain until
// the caller upserts replacements (PutAnalysisScores upserts by
// (analysis_id, geoid)).
func (s *PostgresStore) PutAnalysis(ctx context.Context, result AnalysisResult) (string, error) {
	const q = `
INSERT INTO analyses (type, scope_geoid, scope_level, parameters, results, vintage)
VALUES ($1, NULLIF($2,''), NULLIF($3,'')::geo_level, $4, $5, $6)
ON CONFLICT (type, scope_geoid, scope_level, vintage, parameters)
DO UPDATE SET results = EXCLUDED.results, computed_at = now()
RETURNING id`

	var id string
	err := s.pool.QueryRow(ctx, q,
		result.Type,
		result.ScopeGEOID,
		result.ScopeLevel,
		marshalJSONB(result.Parameters),
		marshalJSONB(result.Results),
		result.Vintage,
	).Scan(&id)
	if err != nil {
		return "", fmt.Errorf("store: PutAnalysis: %w", err)
	}
	return id, nil
}

// FindAnalysisByKey returns the analysis matching the exact ADR-014 D9 cache
// key, or nil (no error) when none exists. Empty ScopeGEOID/ScopeLevel match
// rows whose columns are NULL, mirroring how PutAnalysis stores them.
func (s *PostgresStore) FindAnalysisByKey(ctx context.Context, key AnalysisKey) (*AnalysisSummary, error) {
	const q = `
SELECT a.id, a.type,
       COALESCE(a.scope_geoid, ''), COALESCE(a.scope_level::text, ''),
       COALESCE(a.vintage, ''), a.computed_at::text,
       (SELECT COUNT(*) FROM analysis_scores sc WHERE sc.analysis_id = a.id)
FROM analyses a
WHERE a.type = $1
  AND a.scope_geoid IS NOT DISTINCT FROM NULLIF($2, '')
  AND a.scope_level IS NOT DISTINCT FROM NULLIF($3, '')::geo_level
  AND a.vintage IS NOT DISTINCT FROM $4
  AND a.parameters IS NOT DISTINCT FROM $5
LIMIT 1`

	var as AnalysisSummary
	err := s.pool.QueryRow(ctx, q,
		key.Type, key.ScopeGEOID, key.ScopeLevel, key.Vintage,
		marshalJSONB(key.Parameters),
	).Scan(&as.ID, &as.Type, &as.ScopeGEOID, &as.ScopeLevel,
		&as.Vintage, &as.ComputedAt, &as.ScoreCount)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("store: FindAnalysisByKey: %w", err)
	}
	return &as, nil
}

// GetAnalysis retrieves a single analysis by ID.
func (s *PostgresStore) GetAnalysis(ctx context.Context, id string) (*AnalysisResult, error) {
	const q = `
SELECT id, type, COALESCE(scope_geoid, ''), COALESCE(scope_level::text, ''),
       COALESCE(parameters, '{}'), COALESCE(results, '{}'), COALESCE(vintage, '')
FROM analyses WHERE id = $1`

	var r AnalysisResult
	var paramsJSON, resultsJSON []byte
	err := s.pool.QueryRow(ctx, q, id).Scan(
		&r.ID, &r.Type, &r.ScopeGEOID, &r.ScopeLevel,
		&paramsJSON, &resultsJSON, &r.Vintage,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("store: GetAnalysis: id %q not found", id)
		}
		return nil, fmt.Errorf("store: GetAnalysis: %w", err)
	}
	r.Parameters = unmarshalJSONB(paramsJSON)
	r.Results = unmarshalJSONB(resultsJSON)
	return &r, nil
}

// --- Run queue operations (ADR-014 D3) ---

// analysisRunColumns is the shared SELECT list for AnalysisRun scans.
const analysisRunColumns = `
    id::text, run_type,
    COALESCE(scope_geoid, ''), COALESCE(scope_level::text, ''),
    COALESCE(vintage, ''), COALESCE(parameters, '{}'::jsonb),
    status, COALESCE(error, ''), COALESCE(analysis_id::text, ''),
    COALESCE(client_key, ''), requested_at::text,
    COALESCE(started_at::text, ''), COALESCE(finished_at::text, '')`

func scanAnalysisRun(row pgx.Row) (*AnalysisRun, error) {
	var r AnalysisRun
	var paramsJSON []byte
	if err := row.Scan(
		&r.ID, &r.RunType, &r.ScopeGEOID, &r.ScopeLevel,
		&r.Vintage, &paramsJSON, &r.Status, &r.Error, &r.AnalysisID,
		&r.ClientKey, &r.RequestedAt, &r.StartedAt, &r.FinishedAt,
	); err != nil {
		return nil, err
	}
	r.Parameters = unmarshalJSONB(paramsJSON)
	return &r, nil
}

// CreateAnalysisRun enqueues a run (status=queued) and returns its id.
func (s *PostgresStore) CreateAnalysisRun(ctx context.Context, run AnalysisRun) (string, error) {
	const q = `
INSERT INTO analysis_runs (run_type, scope_geoid, scope_level, vintage, parameters, client_key)
VALUES ($1, NULLIF($2,''), NULLIF($3,'')::geo_level, NULLIF($4,''), COALESCE($5, '{}'::jsonb), NULLIF($6,''))
RETURNING id::text`

	var id string
	err := s.pool.QueryRow(ctx, q,
		run.RunType, run.ScopeGEOID, run.ScopeLevel, run.Vintage,
		marshalJSONB(run.Parameters), run.ClientKey,
	).Scan(&id)
	if err != nil {
		return "", fmt.Errorf("store: CreateAnalysisRun: %w", err)
	}
	return id, nil
}

// GetAnalysisRun retrieves one run by id.
func (s *PostgresStore) GetAnalysisRun(ctx context.Context, id string) (*AnalysisRun, error) {
	q := `SELECT` + analysisRunColumns + ` FROM analysis_runs WHERE id = $1`
	r, err := scanAnalysisRun(s.pool.QueryRow(ctx, q, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("store: GetAnalysisRun: id %q not found", id)
		}
		return nil, fmt.Errorf("store: GetAnalysisRun: %w", err)
	}
	return r, nil
}

// ClaimNextAnalysisRun atomically claims the oldest queued run, marking it
// running. Returns (nil, nil) when the queue is empty. FOR UPDATE SKIP LOCKED
// makes concurrent workers claim disjoint rows.
func (s *PostgresStore) ClaimNextAnalysisRun(ctx context.Context) (*AnalysisRun, error) {
	q := `
UPDATE analysis_runs SET status = 'running', started_at = now()
WHERE id = (
    SELECT id FROM analysis_runs
    WHERE status = 'queued'
    ORDER BY requested_at
    LIMIT 1
    FOR UPDATE SKIP LOCKED)
RETURNING` + analysisRunColumns

	r, err := scanAnalysisRun(s.pool.QueryRow(ctx, q))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("store: ClaimNextAnalysisRun: %w", err)
	}
	return r, nil
}

// CompleteAnalysisRun finishes a run: done when errMsg is empty, failed
// otherwise. analysisID may be empty (failed runs have no cache entry).
func (s *PostgresStore) CompleteAnalysisRun(ctx context.Context, id, analysisID, errMsg string) error {
	const q = `
UPDATE analysis_runs
SET status      = CASE WHEN $2 = '' THEN 'done' ELSE 'failed' END,
    error       = NULLIF($2, ''),
    analysis_id = NULLIF($3, '')::uuid,
    finished_at = now()
WHERE id = $1`

	tag, err := s.pool.Exec(ctx, q, id, errMsg, analysisID)
	if err != nil {
		return fmt.Errorf("store: CompleteAnalysisRun: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("store: CompleteAnalysisRun: id %q not found", id)
	}
	return nil
}

// CountActiveRuns counts queued and running rows, for queue-depth admission.
func (s *PostgresStore) CountActiveRuns(ctx context.Context) (int, error) {
	const q = `SELECT count(*) FROM analysis_runs WHERE status IN ('queued', 'running')`
	var n int
	if err := s.pool.QueryRow(ctx, q).Scan(&n); err != nil {
		return 0, fmt.Errorf("store: CountActiveRuns: %w", err)
	}
	return n, nil
}

// QueryStateRanks returns, for one geography, each variable's percentile
// rank (0–100, value-ascending) among all same-level geographies in
// indicators_latest. This replaces the dashboard's hardcoded 50% stub with
// the real statewide position, computed by the database in one window pass
// rather than by a JS reimplementation shipping every peer's value to the
// client (TODO's distribution-endpoint recommendation, narrowed to ranks).
func (s *PostgresStore) QueryStateRanks(ctx context.Context, geoid string) (map[string]float64, error) {
	const q = `
SELECT variable_id, pct FROM (
    SELECT geoid, variable_id,
           percent_rank() OVER (PARTITION BY variable_id ORDER BY value) AS pct
    FROM indicators_latest
    WHERE length(geoid) = length($1) AND value IS NOT NULL
) ranked
WHERE geoid = $1`

	rows, err := s.pool.Query(ctx, q, geoid)
	if err != nil {
		return nil, fmt.Errorf("store: QueryStateRanks: %w", err)
	}
	defer rows.Close()

	out := map[string]float64{}
	for rows.Next() {
		var v string
		var pct float64
		if err := rows.Scan(&v, &pct); err != nil {
			return nil, fmt.Errorf("store: QueryStateRanks scan: %w", err)
		}
		out[v] = pct * 100
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: QueryStateRanks rows: %w", err)
	}
	return out, nil
}

// LatestVintageForVariable resolves the newest vintage carrying data for a
// variable ("" when the variable has no rows). Used at enqueue time so an
// omitted request vintage becomes a CONCRETE vintage in the cache key —
// "latest" is resolved once, never stored (ADR-014 D9: a key without a
// pinned vintage is the stale-value failure class).
func (s *PostgresStore) LatestVintageForVariable(ctx context.Context, variableID string) (string, error) {
	const q = `SELECT COALESCE(MAX(vintage), '') FROM indicators WHERE variable_id = $1`
	var v string
	if err := s.pool.QueryRow(ctx, q, variableID).Scan(&v); err != nil {
		return "", fmt.Errorf("store: LatestVintageForVariable: %w", err)
	}
	return v, nil
}

// PutAnalysisScores bulk-upserts AnalysisScore records using a pgx Batch.
// ON CONFLICT (analysis_id, geoid) DO UPDATE refreshes all mutable columns.
func (s *PostgresStore) PutAnalysisScores(ctx context.Context, scores []AnalysisScore) error {
	if len(scores) == 0 {
		return nil
	}

	const upsertSQL = `
INSERT INTO analysis_scores (analysis_id, geoid, score, rank, percentile, tier, details)
VALUES ($1, $2, $3, $4, $5, NULLIF($6,''), $7)
ON CONFLICT (analysis_id, geoid) DO UPDATE SET
    score      = EXCLUDED.score,
    rank       = EXCLUDED.rank,
    percentile = EXCLUDED.percentile,
    tier       = EXCLUDED.tier,
    details    = EXCLUDED.details`

	batch := &pgx.Batch{}
	for _, sc := range scores {
		batch.Queue(upsertSQL,
			sc.AnalysisID,
			sc.GEOID,
			sc.Score,
			sc.Rank,
			sc.Percentile,
			sc.Tier,
			marshalJSONB(sc.Details),
		)
	}

	br := s.pool.SendBatch(ctx, batch)
	defer br.Close()

	for i, sc := range scores {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("store: PutAnalysisScores[%d] analysis_id=%s geoid=%s: %w",
				i, sc.AnalysisID, sc.GEOID, err)
		}
	}
	return nil
}

// QueryAnalysisScores returns all scores for the given analysis, optionally
// filtered to a single tier. Results are ordered by rank ascending.
func (s *PostgresStore) QueryAnalysisScores(ctx context.Context, analysisID string, tier string) ([]AnalysisScore, error) {
	args := []interface{}{analysisID}
	tierClause := ""
	if tier != "" {
		tierClause = "AND tier = $2"
		args = append(args, tier)
	}

	sql := fmt.Sprintf(`
SELECT analysis_id, geoid, score, rank, percentile, COALESCE(tier,''), details
FROM analysis_scores
WHERE analysis_id = $1
  %s
ORDER BY rank ASC`, tierClause)

	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("store: QueryAnalysisScores: %w", err)
	}
	defer rows.Close()

	var result []AnalysisScore
	for rows.Next() {
		var sc AnalysisScore
		var detailsJSON []byte
		if err := rows.Scan(
			&sc.AnalysisID, &sc.GEOID, &sc.Score, &sc.Rank, &sc.Percentile, &sc.Tier,
			&detailsJSON,
		); err != nil {
			return nil, fmt.Errorf("store: QueryAnalysisScores scan: %w", err)
		}
		sc.Details = unmarshalJSONB(detailsJSON)
		result = append(result, sc)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: QueryAnalysisScores rows: %w", err)
	}
	return result, nil
}

// --- Policy operations ---

// PutPolicies upserts a slice of PolicyRecord rows into the policies table.
// ON CONFLICT (id) DO UPDATE replaces all mutable columns so repeated CSV loads
// are idempotent.
func (s *PostgresStore) PutPolicies(ctx context.Context, policies []PolicyRecord) error {
	if len(policies) == 0 {
		return nil
	}

	const upsertSQL = `
INSERT INTO policies (id, candidate, office, state, category, title, description,
    bill_references, claims_empirical, equity_dimension, geographic_scope,
    data_sources_needed, source_url)
VALUES ($1, $2, NULLIF($3,''), NULLIF($4,''), $5, $6, NULLIF($7,''),
    NULLIF($8,''), NULLIF($9,''), NULLIF($10,''), NULLIF($11,''),
    NULLIF($12,''), NULLIF($13,''))
ON CONFLICT (id) DO UPDATE SET
    candidate          = EXCLUDED.candidate,
    office             = EXCLUDED.office,
    state              = EXCLUDED.state,
    category           = EXCLUDED.category,
    title              = EXCLUDED.title,
    description        = EXCLUDED.description,
    bill_references    = EXCLUDED.bill_references,
    claims_empirical   = EXCLUDED.claims_empirical,
    equity_dimension   = EXCLUDED.equity_dimension,
    geographic_scope   = EXCLUDED.geographic_scope,
    data_sources_needed = EXCLUDED.data_sources_needed,
    source_url         = EXCLUDED.source_url`

	batch := &pgx.Batch{}
	for _, p := range policies {
		batch.Queue(upsertSQL,
			p.ID, p.Candidate, p.Office, p.State, p.Category, p.Title, p.Description,
			p.BillReferences, p.ClaimsEmpirical, p.EquityDimension, p.GeographicScope,
			p.DataSourcesNeeded, p.SourceURL,
		)
	}

	br := s.pool.SendBatch(ctx, batch)
	defer br.Close()

	for i, p := range policies {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("store: PutPolicies[%d] id=%s: %w", i, p.ID, err)
		}
	}
	return nil
}

// QueryPolicies returns policy rows filtered by the optional fields in q.
// Results are ordered by category, id. An empty result set returns an empty
// slice, not an error.
func (s *PostgresStore) QueryPolicies(ctx context.Context, q PolicyQuery) ([]PolicyRecord, error) {
	if err := validatePaging(q.Limit, q.Offset); err != nil {
		return nil, fmt.Errorf("store: QueryPolicies: %w", err)
	}
	where, args := policyWhere(q)

	limit := q.Limit
	if limit == 0 {
		limit = 100
	}
	args = append(args, limit)
	limitClause := fmt.Sprintf("LIMIT $%d", len(args))

	args = append(args, q.Offset)
	offsetClause := fmt.Sprintf("OFFSET $%d", len(args))

	qSQL := fmt.Sprintf(`
SELECT id, candidate, COALESCE(office,''), COALESCE(state,''), category, title,
    COALESCE(description,''), COALESCE(bill_references,''), COALESCE(claims_empirical,''),
    COALESCE(equity_dimension,''), COALESCE(geographic_scope,''),
    COALESCE(data_sources_needed,''), COALESCE(source_url,'')
FROM policies
%s
ORDER BY category, id
%s %s`, where, limitClause, offsetClause)

	rows, err := s.pool.Query(ctx, qSQL, args...)
	if err != nil {
		return nil, fmt.Errorf("store: QueryPolicies: %w", err)
	}
	defer rows.Close()

	var result []PolicyRecord
	for rows.Next() {
		var p PolicyRecord
		if err := rows.Scan(
			&p.ID, &p.Candidate, &p.Office, &p.State, &p.Category, &p.Title,
			&p.Description, &p.BillReferences, &p.ClaimsEmpirical,
			&p.EquityDimension, &p.GeographicScope, &p.DataSourcesNeeded, &p.SourceURL,
		); err != nil {
			return nil, fmt.Errorf("store: QueryPolicies scan: %w", err)
		}
		result = append(result, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: QueryPolicies rows: %w", err)
	}
	return result, nil
}

// policyWhere builds the WHERE fragment shared by QueryPolicies and
// CountPolicies, so a page and its total always describe the same rows.
func policyWhere(q PolicyQuery) (string, []interface{}) {
	args := []interface{}{}
	clauses := []string{}
	if q.Candidate != "" {
		args = append(args, q.Candidate)
		clauses = append(clauses, fmt.Sprintf("candidate = $%d", len(args)))
	}
	if q.Category != "" {
		args = append(args, q.Category)
		clauses = append(clauses, fmt.Sprintf("category = $%d", len(args)))
	}
	if q.State != "" {
		args = append(args, q.State)
		clauses = append(clauses, fmt.Sprintf("state = $%d", len(args)))
	}
	if len(clauses) == 0 {
		return "", args
	}
	return "WHERE " + strings.Join(clauses, " AND "), args
}

// CountPolicies returns how many policies match q's filters, ignoring
// q.Limit and q.Offset.
func (s *PostgresStore) CountPolicies(ctx context.Context, q PolicyQuery) (int, error) {
	where, args := policyWhere(q)
	var n int
	if err := s.pool.QueryRow(ctx, "SELECT COUNT(*) FROM policies "+where, args...).Scan(&n); err != nil {
		return 0, fmt.Errorf("store: CountPolicies: %w", err)
	}
	return n, nil
}

// GetPolicy returns the policy record with the given id, or an error wrapping
// pgx.ErrNoRows when no record exists.
func (s *PostgresStore) GetPolicy(ctx context.Context, id string) (*PolicyRecord, error) {
	const q = `
SELECT id, candidate, COALESCE(office,''), COALESCE(state,''), category, title,
    COALESCE(description,''), COALESCE(bill_references,''), COALESCE(claims_empirical,''),
    COALESCE(equity_dimension,''), COALESCE(geographic_scope,''),
    COALESCE(data_sources_needed,''), COALESCE(source_url,'')
FROM policies
WHERE id = $1`

	var p PolicyRecord
	err := s.pool.QueryRow(ctx, q, id).Scan(
		&p.ID, &p.Candidate, &p.Office, &p.State, &p.Category, &p.Title,
		&p.Description, &p.BillReferences, &p.ClaimsEmpirical,
		&p.EquityDimension, &p.GeographicScope, &p.DataSourcesNeeded, &p.SourceURL,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("store: GetPolicy id=%s: %w", id, pgx.ErrNoRows)
		}
		return nil, fmt.Errorf("store: GetPolicy id=%s: %w", id, err)
	}
	return &p, nil
}

// --- Evidence card operations ---

// PutEvidenceCards bulk-upserts EvidenceCard records using a pgx Batch.
// ON CONFLICT (policy_id) DO UPDATE refreshes all columns except id so the
// same policy_id always maps to its most recent card.
func (s *PostgresStore) PutEvidenceCards(ctx context.Context, cards []EvidenceCard) error {
	if len(cards) == 0 {
		return nil
	}

	batch := &pgx.Batch{}
	queueEvidenceCardUpserts(batch, cards)

	br := s.pool.SendBatch(ctx, batch)
	defer br.Close()

	for i, card := range cards {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("store: PutEvidenceCards[%d] policy_id=%s: %w", i, card.PolicyID, err)
		}
	}
	return nil
}

// QueryEvidenceCards returns evidence cards matching the optional filters in f.
// Results are ordered by category, policy_id. An empty result set returns an
// empty slice, not an error.
func (s *PostgresStore) QueryEvidenceCards(ctx context.Context, f EvidenceCardFilter) ([]EvidenceCard, error) {
	if err := validatePaging(f.Limit, f.Offset); err != nil {
		return nil, fmt.Errorf("store: QueryEvidenceCards: %w", err)
	}
	where, args := evidenceCardWhere(f)

	limit := f.Limit
	if limit == 0 {
		limit = 50
	}
	args = append(args, limit)
	limitClause := fmt.Sprintf("LIMIT $%d", len(args))

	args = append(args, f.Offset)
	offsetClause := fmt.Sprintf("OFFSET $%d", len(args))

	qSQL := fmt.Sprintf(`
SELECT id, policy_id, policy_title, category, COALESCE(equity_dimension, ''),
    COALESCE(title, ''), COALESCE(key_finding, ''), COALESCE(data_quality, ''),
    COALESCE(findings::text, '[]'), COALESCE(indicators::text, '[]'),
    COALESCE(statewide_context::text, '{}'), COALESCE(county_variation::text, '{}'),
    COALESCE(top_need_counties::text, '[]'), COALESCE(bottom_need_counties::text, '[]')
FROM evidence_cards
%s
ORDER BY category, policy_id
%s %s`, where, limitClause, offsetClause)

	rows, err := s.pool.Query(ctx, qSQL, args...)
	if err != nil {
		return nil, fmt.Errorf("store: QueryEvidenceCards: %w", err)
	}
	defer rows.Close()

	var result []EvidenceCard
	for rows.Next() {
		var card EvidenceCard
		if err := rows.Scan(
			&card.ID, &card.PolicyID, &card.PolicyTitle, &card.Category,
			&card.EquityDimension, &card.Title, &card.KeyFinding, &card.DataQuality,
			&card.Findings, &card.Indicators, &card.StatewideContext,
			&card.CountyVariation, &card.TopNeedCounties, &card.BottomNeedCounties,
		); err != nil {
			return nil, fmt.Errorf("store: QueryEvidenceCards scan: %w", err)
		}
		result = append(result, card)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: QueryEvidenceCards rows: %w", err)
	}
	return result, nil
}

// ListAnalyses returns a summary of all analysis runs ordered by computed_at
// descending (most recent first). ScoreCount is populated via a correlated
// subquery so no JOIN fanout occurs on the result set.
func (s *PostgresStore) ListAnalyses(ctx context.Context) ([]AnalysisSummary, error) {
	const q = `
SELECT a.id, a.type,
       COALESCE(a.scope_geoid, ''), COALESCE(a.scope_level::text, ''),
       COALESCE(a.vintage, ''), a.computed_at::text,
       (SELECT COUNT(*) FROM analysis_scores sc WHERE sc.analysis_id = a.id),
       COALESCE(a.parameters, '{}'::jsonb)
FROM analyses a
ORDER BY a.computed_at DESC`

	rows, err := s.pool.Query(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("store: ListAnalyses: %w", err)
	}
	defer rows.Close()

	var result []AnalysisSummary
	for rows.Next() {
		var as AnalysisSummary
		var params []byte
		if err := rows.Scan(
			&as.ID, &as.Type,
			&as.ScopeGEOID, &as.ScopeLevel,
			&as.Vintage, &as.ComputedAt,
			&as.ScoreCount,
			&params,
		); err != nil {
			return nil, fmt.Errorf("store: ListAnalyses scan: %w", err)
		}
		as.Parameters = json.RawMessage(params)
		result = append(result, as)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: ListAnalyses rows: %w", err)
	}
	return result, nil
}

// --- Factor & validated feature operations ---

// PutFactorScores bulk-upserts FactorScore records using a pgx Batch.
// ON CONFLICT (geoid, factor_name, analysis_vintage) DO UPDATE refreshes
// all mutable columns.
func (s *PostgresStore) PutFactorScores(ctx context.Context, scores []FactorScore) error {
	if len(scores) == 0 {
		return nil
	}

	const upsertSQL = `
INSERT INTO factor_scores (geoid, factor_name, factor_score, factor_percentile, loadings_json, analysis_vintage)
VALUES ($1, $2, $3, $4, NULLIF($5, '')::jsonb, NULLIF($6, ''))
ON CONFLICT (geoid, factor_name, analysis_vintage) DO UPDATE SET
    factor_score      = EXCLUDED.factor_score,
    factor_percentile = EXCLUDED.factor_percentile,
    loadings_json     = EXCLUDED.loadings_json`

	batch := &pgx.Batch{}
	for _, fs := range scores {
		batch.Queue(upsertSQL,
			fs.GEOID,
			fs.FactorName,
			fs.FactorScore,
			fs.FactorPercentile,
			fs.LoadingsJSON,
			fs.AnalysisVintage,
		)
	}

	br := s.pool.SendBatch(ctx, batch)
	defer br.Close()

	for i, fs := range scores {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("store: PutFactorScores[%d] geoid=%s factor=%s: %w",
				i, fs.GEOID, fs.FactorName, err)
		}
	}
	return nil
}

// DeleteFactorScoresAtLevel removes factor scores at one GEOID length whose
// analysis_vintage ends with the given suffix — the factor_rollup
// executor's generation hygiene: factor names and coverage change between
// model revisions, so exactly one rollup generation may be live at a time.
func (s *PostgresStore) DeleteFactorScoresAtLevel(ctx context.Context, geoidLen int, vintageSuffix string) (int64, error) {
	const q = `
DELETE FROM factor_scores
WHERE LENGTH(geoid) = $1 AND analysis_vintage LIKE '%' || $2`

	tag, err := s.pool.Exec(ctx, q, geoidLen, vintageSuffix)
	if err != nil {
		return 0, fmt.Errorf("store: DeleteFactorScoresAtLevel: %w", err)
	}
	return tag.RowsAffected(), nil
}

// QueryFactorScoresAtLevel returns every factor score whose GEOID has the
// given length (11 = tract, 5 = county), across all geographies — the bulk
// read the factor_rollup executor aggregates from.
func (s *PostgresStore) QueryFactorScoresAtLevel(ctx context.Context, geoidLen int) ([]FactorScore, error) {
	const q = `
SELECT geoid, factor_name, factor_score, factor_percentile,
       COALESCE(loadings_json::text, ''), COALESCE(analysis_vintage, '')
FROM factor_scores
WHERE LENGTH(geoid) = $1
ORDER BY geoid, factor_name`

	rows, err := s.pool.Query(ctx, q, geoidLen)
	if err != nil {
		return nil, fmt.Errorf("store: QueryFactorScoresAtLevel: %w", err)
	}
	defer rows.Close()

	var result []FactorScore
	for rows.Next() {
		var fs FactorScore
		if err := rows.Scan(
			&fs.GEOID, &fs.FactorName, &fs.FactorScore, &fs.FactorPercentile,
			&fs.LoadingsJSON, &fs.AnalysisVintage,
		); err != nil {
			return nil, fmt.Errorf("store: QueryFactorScoresAtLevel scan: %w", err)
		}
		result = append(result, fs)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: QueryFactorScoresAtLevel rows: %w", err)
	}
	return result, nil
}

// QueryFactorScores returns all factor scores for a single geography,
// ordered by factor_name. An empty result set returns an empty slice.
//
// Exact-match only. A county GEOID with no stored county-level scores
// returns empty rather than an on-the-fly tract average: the unweighted
// fallback this method used to carry had no minimum-N check (a county with
// 1 of 40 tracts reporting produced a "county" value from n=1) and no
// defensible weighting, so per ADR-014 D2/D6 the value is absent, not
// approximated. County factor scores must be written by an explicit,
// weighted, coverage-checked aggregation (the tract_rollup analysis type).
func (s *PostgresStore) QueryFactorScores(ctx context.Context, geoid string) ([]FactorScore, error) {
	const eq = `
SELECT geoid, factor_name, factor_score, factor_percentile,
       COALESCE(loadings_json::text, ''), COALESCE(analysis_vintage, '')
FROM factor_scores
WHERE geoid = $1
ORDER BY factor_name`

	rows, err := s.pool.Query(ctx, eq, geoid)
	if err != nil {
		return nil, fmt.Errorf("store: QueryFactorScores: %w", err)
	}

	var result []FactorScore
	for rows.Next() {
		var fs FactorScore
		if err := rows.Scan(
			&fs.GEOID, &fs.FactorName, &fs.FactorScore, &fs.FactorPercentile,
			&fs.LoadingsJSON, &fs.AnalysisVintage,
		); err != nil {
			rows.Close()
			return nil, fmt.Errorf("store: QueryFactorScores scan: %w", err)
		}
		result = append(result, fs)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: QueryFactorScores rows: %w", err)
	}

	return result, nil
}

// QueryValidatedFeatures returns all validated features for a given scope
// GEOID, ordered by feature_name. An empty result set returns an empty slice.
func (s *PostgresStore) QueryValidatedFeatures(ctx context.Context, scopeGEOID string) ([]ValidatedFeature, error) {
	const q = `
SELECT geoid, feature_name, feature_value,
       COALESCE(source_citation, ''), COALESCE(analysis_vintage, '')
FROM validated_features
WHERE geoid = $1
ORDER BY feature_name`

	rows, err := s.pool.Query(ctx, q, scopeGEOID)
	if err != nil {
		return nil, fmt.Errorf("store: QueryValidatedFeatures: %w", err)
	}
	defer rows.Close()

	var result []ValidatedFeature
	for rows.Next() {
		var vf ValidatedFeature
		if err := rows.Scan(
			&vf.GEOID, &vf.FeatureName, &vf.FeatureValue,
			&vf.SourceCitation, &vf.AnalysisVintage,
		); err != nil {
			return nil, fmt.Errorf("store: QueryValidatedFeatures scan: %w", err)
		}
		result = append(result, vf)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: QueryValidatedFeatures rows: %w", err)
	}
	return result, nil
}


// QueryLISACountyProfile describes the most recent LISA analysis for a county.
// It is QueryLISACountyProfileForAnalysis with no analysis chosen.
func (s *PostgresStore) QueryLISACountyProfile(ctx context.Context, countyGEOID string) (*LISACountyProfile, error) {
	return s.QueryLISACountyProfileForAnalysis(ctx, countyGEOID, "")
}

// QueryLISACountyProfileForAnalysis summarises ONE LISA analysis for the
// tracts of a county (tracts matched by GEOID prefix).
//
// Each LISA analysis covers one variable, and several are stored side by
// side. The old query grouped every LISA analysis together, so a county's
// "census tracts" were tract-by-analysis rows (Dane County: 738 for 125
// tracts). Here exactly one analysis is counted: analysisID when given, else
// the most recent (computed_at DESC, id). TotalTracts is the number of
// distinct tracts that analysis labelled, and AnalysesAvailable lists every
// LISA analysis with at least one tract in the county, newest first.
//
// A county with no LISA rows returns an empty profile (no error). An
// analysisID that is not a LISA analysis with tracts in this county returns
// an error wrapping ErrNotFound.
func (s *PostgresStore) QueryLISACountyProfileForAnalysis(ctx context.Context, countyGEOID, analysisID string) (*LISACountyProfile, error) {
	profile := &LISACountyProfile{
		GEOID:    countyGEOID,
		Clusters: make([]LISAClusterEntry, 0),
	}

	const availQ = `
SELECT a.id::text,
       COALESCE(a.parameters->>'variable', ''),
       COALESCE(im.name, ''),
       COALESCE(a.vintage, '')
FROM analyses a
LEFT JOIN indicator_meta im ON im.variable_id = a.parameters->>'variable'
WHERE a.type = 'lisa'
  AND COALESCE(a.parameters->>'variable', '') <> ''
  AND EXISTS (
      SELECT 1 FROM analysis_scores sc
      WHERE sc.analysis_id = a.id
        AND left(sc.geoid, length($1)) = $1
        AND length(sc.geoid) = 11)
ORDER BY a.computed_at DESC, a.id`

	rows, err := s.pool.Query(ctx, availQ, countyGEOID)
	if err != nil {
		return nil, fmt.Errorf("store: QueryLISACountyProfile analyses: %w", err)
	}
	type avail struct {
		ref     LISAAnalysisRef
		varName string
	}
	var list []avail
	for rows.Next() {
		var a avail
		var vintage string
		if err := rows.Scan(&a.ref.ID, &a.ref.VariableID, &a.varName, &vintage); err != nil {
			rows.Close()
			return nil, fmt.Errorf("store: QueryLISACountyProfile analyses scan: %w", err)
		}
		if a.varName == "" {
			a.varName = lisaFallbackVariableName(a.ref.VariableID)
		}
		a.ref.Name = lisaAnalysisName(a.ref.VariableID, a.varName, vintage)
		list = append(list, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: QueryLISACountyProfile analyses rows: %w", err)
	}

	var chosen *avail
	for i := range list {
		if analysisID == "" || strings.EqualFold(list[i].ref.ID, analysisID) {
			chosen = &list[i]
			break
		}
	}
	if chosen == nil {
		if analysisID != "" {
			return nil, fmt.Errorf("store: QueryLISACountyProfile: LISA analysis %q for county %q: %w",
				analysisID, countyGEOID, ErrNotFound)
		}
		return profile, nil // no LISA data for this county
	}

	profile.AnalysisID = chosen.ref.ID
	profile.AnalysisName = chosen.ref.Name
	profile.VariableID = chosen.ref.VariableID
	profile.VariableName = chosen.varName
	if profile.VariableName == "" {
		profile.VariableName = chosen.ref.VariableID
	}
	profile.AnalysesAvailable = make([]LISAAnalysisRef, len(list))
	for i := range list {
		profile.AnalysesAvailable[i] = list[i].ref
	}

	const clusterQ = `
SELECT sc.tier, COUNT(DISTINCT sc.geoid)
FROM analysis_scores sc
WHERE sc.analysis_id = $1::uuid
  AND left(sc.geoid, length($2)) = $2
  AND length(sc.geoid) = 11
  AND sc.tier IS NOT NULL
  AND sc.tier <> ''
GROUP BY sc.tier
ORDER BY sc.tier`

	crow, err := s.pool.Query(ctx, clusterQ, chosen.ref.ID, countyGEOID)
	if err != nil {
		return nil, fmt.Errorf("store: QueryLISACountyProfile: %w", err)
	}
	defer crow.Close()
	for crow.Next() {
		var entry LISAClusterEntry
		if err := crow.Scan(&entry.Cluster, &entry.Count); err != nil {
			return nil, fmt.Errorf("store: QueryLISACountyProfile scan: %w", err)
		}
		profile.Clusters = append(profile.Clusters, entry)
		// One row per (analysis_id, geoid) — the table's primary key — so
		// per-tier distinct counts add up to the distinct tract count.
		profile.TotalTracts += entry.Count
	}
	if err := crow.Err(); err != nil {
		return nil, fmt.Errorf("store: QueryLISACountyProfile rows: %w", err)
	}
	return profile, nil
}

// lisaFallbackVariableName is the display name for a LISA variable that has
// no indicator_meta row yet, so a raw id never reaches the county page. It
// returns "" for an id it does not know (the caller then falls back to the id).
func lisaFallbackVariableName(variableID string) string {
	switch variableID {
	case "pct_poc":
		return "Share of residents who are people of color"
	case "median_hh_income":
		return "Median household income"
	case "pct_cost_burdened":
		return "Households paying 30%+ of income on housing"
	}
	return ""
}

// lisaAnalysisName is a plain display name for one LISA analysis.
func lisaAnalysisName(variableID, variableName, vintage string) string {
	name := variableName
	if name == "" {
		name = variableID
	}
	if name == "" {
		name = "unknown variable"
	}
	out := "Spatial clusters (local Moran's I): " + name
	if vintage != "" {
		out += " (" + vintage + ")"
	}
	return out
}

// RecoverStaleRuns marks analysis runs that have been 'running' since before
// now()-olderThan as failed. A run is left 'running' when the process that
// claimed it stopped first (a restart or crash); nothing else ever moves it,
// and it counts against the queue-depth limit forever. Failing rather than
// requeueing avoids a crash loop on a run that itself kills the process; the
// caller can resubmit. Call once at startup, before the runner claims work.
// Returns how many rows were changed.
func (s *PostgresStore) RecoverStaleRuns(ctx context.Context, olderThan time.Duration) (int64, error) {
	if olderThan < 0 {
		olderThan = 0
	}
	const q = `
UPDATE analysis_runs
SET status      = 'failed',
    error       = 'interrupted: server restarted before the run finished',
    finished_at = now()
WHERE status = 'running'
  AND (started_at IS NULL OR started_at < now() - make_interval(secs => $1))`
	tag, err := s.pool.Exec(ctx, q, olderThan.Seconds())
	if err != nil {
		return 0, fmt.Errorf("store: RecoverStaleRuns: %w", err)
	}
	return tag.RowsAffected(), nil
}
