package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"log"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
)

// migrationLockKey is the pg_advisory_lock key that serialises Migrate across
// processes (two replicas booting at once, or `pdi migrate up` next to a
// running `pdi serve`). Any constant works; it only has to be the same in
// every binary.
const migrationLockKey int64 = 0x7064695f6d696772 // "pdi_migr"

// legacyMaxVersion is the newest migration that shipped before the ledger
// existed. Databases migrated by an older binary have run 001..020 on every
// boot with no record; see adoptionChecks.
const legacyMaxVersion = "020"

// migrationFile is one embedded *.up.sql file.
type migrationFile struct {
	Version  string // "021"
	Name     string // "021_seed_state.up.sql"
	SQL      string
	Checksum string
}

// loadMigrationFiles returns the embedded *.up.sql files sorted by name.
// Only *.up.sql files are migrations: the embed glob also matches
// seed_sources.sql and the *.down.sql files, which the ledger never tracks.
func loadMigrationFiles() ([]migrationFile, error) {
	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		return nil, fmt.Errorf("store: read migrations dir: %w", err)
	}
	var files []migrationFile
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".up.sql") {
			continue
		}
		data, err := migrationsFS.ReadFile("migrations/" + e.Name())
		if err != nil {
			return nil, fmt.Errorf("store: read migration %s: %w", e.Name(), err)
		}
		version, _, ok := strings.Cut(e.Name(), "_")
		if !ok || version == "" {
			return nil, fmt.Errorf("store: migration %s has no NNN_ version prefix", e.Name())
		}
		files = append(files, migrationFile{
			Version:  version,
			Name:     e.Name(),
			SQL:      strings.TrimSpace(string(data)),
			Checksum: migrationChecksum(data),
		})
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })
	for i := 1; i < len(files); i++ {
		if files[i].Version == files[i-1].Version {
			return nil, fmt.Errorf("store: migrations %s and %s share version %s",
				files[i-1].Name, files[i].Name, files[i].Version)
		}
	}
	return files, nil
}

// migrationChecksum hashes a migration's text with line endings unified and
// surrounding whitespace trimmed, so a checkout with CRLF endings does not
// look like an edited migration.
func migrationChecksum(data []byte) string {
	norm := strings.TrimSpace(strings.ReplaceAll(string(data), "\r\n", "\n"))
	sum := sha256.Sum256([]byte(norm))
	return hex.EncodeToString(sum[:])
}

// adoptionChecks maps each legacy migration version to a query that is true
// when the database already shows that migration's effect. They are consulted
// only on the FIRST ledger run against a database an older binary migrated
// (ledger empty, geographies table present). A file whose check holds is
// recorded as 'adopted' without running; a file whose check fails (or errors)
// runs once, exactly as every boot used to run it, and is recorded 'applied'.
//
// The data-repair migrations (018-020) leave no schema footprint, so their
// checks are their post-conditions: no row they would change still exists.
// That keeps the first ledger boot on production from re-running three
// REFRESH MATERIALIZED VIEW statements and the view rebuild in 014.
var adoptionChecks = map[string]string{
	"001": `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm')`,
	"002": `SELECT to_regclass('public.geographies') IS NOT NULL
	           AND EXISTS (SELECT 1 FROM pg_type WHERE typname = 'geo_level')`,
	"003": `SELECT to_regclass('public.indicators') IS NOT NULL
	           AND to_regclass('public.indicator_meta') IS NOT NULL
	           AND to_regclass('public.indicator_sources') IS NOT NULL`,
	"004": `SELECT to_regclass('public.analyses') IS NOT NULL
	           AND to_regclass('public.analysis_scores') IS NOT NULL`,
	"005": `SELECT to_regclass('public.narrative_templates') IS NOT NULL
	           AND to_regclass('public.generated_narratives') IS NOT NULL`,
	"006": `SELECT to_regclass('public.snapshots') IS NOT NULL`,
	"007": `SELECT EXISTS (SELECT 1 FROM information_schema.columns
	           WHERE table_schema = 'public' AND table_name = 'indicators' AND column_name = 'reliability')`,
	"008": `SELECT to_regclass('public.policies') IS NOT NULL`,
	"009": `SELECT EXISTS (SELECT 1 FROM indicator_sources WHERE source_id = 'cdc-svi')`,
	"010": `SELECT EXISTS (SELECT 1 FROM indicator_sources WHERE source_id = 'fbi-nibrs')`,
	"011": `SELECT EXISTS (SELECT 1 FROM indicator_sources WHERE source_id = 'fcc-broadband')`,
	"012": `SELECT to_regclass('public.evidence_cards') IS NOT NULL`,
	"013": `SELECT EXISTS (SELECT 1 FROM information_schema.columns
	           WHERE table_schema = 'public' AND table_name = 'geographies' AND column_name = 'retired_at')`,
	// information_schema.columns does not list materialized-view columns.
	"014": `SELECT EXISTS (SELECT 1 FROM pg_attribute
	           WHERE attrelid = to_regclass('public.indicators_latest')
	             AND attname = 'reliability' AND NOT attisdropped)`,
	"015": `SELECT to_regclass('public.uq_analyses_cache_key') IS NOT NULL`,
	"016": `SELECT to_regclass('public.analysis_runs') IS NOT NULL`,
	"017": `SELECT EXISTS (SELECT 1 FROM geographies WHERE geoid = '55')`,
	"018": `SELECT NOT EXISTS (SELECT 1 FROM indicators WHERE margin_of_error <= -111111111)
	           AND NOT EXISTS (SELECT 1 FROM indicators WHERE cv > 10)
	           AND NOT EXISTS (SELECT 1 FROM factor_scores
	                           WHERE LENGTH(geoid) = 5 AND analysis_vintage = '2023-efa-v1')`,
	"019": `SELECT NOT EXISTS (SELECT 1 FROM indicators WHERE variable_id IN (
	           'usda_lila', 'usda_population', 'usda_poverty_rate', 'usda_snap_authorized',
	           'usda_urban_flag', 'usda_low_access_1mi', 'usda_low_access_10mi'))`,
	"020": `SELECT NOT EXISTS (SELECT 1 FROM indicators WHERE vintage = '2022' AND variable_id IN (
	           'cdc_access2', 'cdc_binge', 'cdc_bphigh', 'cdc_casthma', 'cdc_csmoking',
	           'cdc_diabetes', 'cdc_mhlth', 'cdc_obesity', 'cdc_phlth'))`,
}

// Migrate applies every embedded *.up.sql migration that the schema_migrations
// ledger does not yet record, each in its own transaction together with its
// ledger row, so each file runs once per database.
//
// It holds a session-level advisory lock on ONE dedicated connection for the
// whole run, so two processes never migrate at once and the lock and unlock
// happen on the same session. lock_timeout and statement_timeout make a
// blocked boot fail loudly instead of hanging.
//
// First adoption: a database migrated by an older binary has run 001..020 on
// every boot but has no ledger. When the ledger is empty and the geographies
// table exists, each legacy file is checked against adoptionChecks and
// recorded as adopted when its effect is already present (all adopted rows go
// in one transaction, so a crash leaves either none or all of them). Files
// whose check fails then run once through the normal path. A fresh, empty
// database runs every file.
func (s *PostgresStore) Migrate(ctx context.Context) error {
	rep, err := s.migrate(ctx)
	s.lastMigrate = rep
	return err
}

// LastMigrateReport returns what the most recent Migrate call on this store
// did (NewPostgresStore runs one). `pdi migrate up` prints it.
func (s *PostgresStore) LastMigrateReport() MigrateReport {
	return s.lastMigrate
}

func (s *PostgresStore) migrate(ctx context.Context) (MigrateReport, error) {
	var rep MigrateReport

	files, err := loadMigrationFiles()
	if err != nil {
		return rep, err
	}

	pc, err := s.pool.Acquire(ctx)
	if err != nil {
		return rep, fmt.Errorf("store: migrate acquire conn: %w", err)
	}
	defer pc.Release()
	conn := pc.Conn()

	// Session settings on a pooled connection must be reset before it goes
	// back to the pool.
	if _, err := conn.Exec(ctx, `SET lock_timeout = '60s'; SET statement_timeout = '10min'`); err != nil {
		return rep, fmt.Errorf("store: migrate set timeouts: %w", err)
	}
	defer func() {
		_, _ = conn.Exec(context.Background(), `RESET lock_timeout; RESET statement_timeout`)
	}()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationLockKey); err != nil {
		return rep, fmt.Errorf("store: migrate advisory lock: %w", err)
	}
	defer func() {
		_, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, migrationLockKey)
	}()

	if _, err := conn.Exec(ctx, `
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    checksum   TEXT NOT NULL,
    how        TEXT NOT NULL DEFAULT 'applied' CHECK (how IN ('applied', 'adopted')),
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
)`); err != nil {
		return rep, fmt.Errorf("store: create schema_migrations: %w", err)
	}

	applied, err := readLedger(ctx, conn)
	if err != nil {
		return rep, err
	}

	if len(applied) == 0 {
		var legacy bool
		if err := conn.QueryRow(ctx,
			`SELECT to_regclass('public.geographies') IS NOT NULL`).Scan(&legacy); err != nil {
			return rep, fmt.Errorf("store: migrate detect legacy schema: %w", err)
		}
		if legacy {
			adopted, err := adoptLegacy(ctx, conn, files)
			if err != nil {
				return rep, err
			}
			rep.Adopted = adopted
			if applied, err = readLedger(ctx, conn); err != nil {
				return rep, err
			}
		}
	} else {
		rep.AlreadyApplied = len(applied)
	}

	for _, f := range files {
		if sum, ok := applied[f.Version]; ok {
			if sum != f.Checksum {
				log.Printf("store: migration %s changed after it was recorded (ledger checksum differs); not re-running it", f.Name)
			}
			continue
		}
		if err := applyMigration(ctx, conn, f); err != nil {
			return rep, err
		}
		rep.Applied = append(rep.Applied, f.Name)
	}
	return rep, nil
}

// readLedger returns version -> checksum for every recorded migration.
func readLedger(ctx context.Context, conn *pgx.Conn) (map[string]string, error) {
	rows, err := conn.Query(ctx, `SELECT version, checksum FROM schema_migrations`)
	if err != nil {
		return nil, fmt.Errorf("store: read schema_migrations: %w", err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var v, sum string
		if err := rows.Scan(&v, &sum); err != nil {
			return nil, fmt.Errorf("store: scan schema_migrations: %w", err)
		}
		out[v] = sum
	}
	return out, rows.Err()
}

// adoptLegacy records, in one transaction, every legacy migration whose
// adoption check holds. It returns the adopted file names.
func adoptLegacy(ctx context.Context, conn *pgx.Conn, files []migrationFile) ([]string, error) {
	var adopt []migrationFile
	for _, f := range files {
		if f.Version > legacyMaxVersion {
			continue
		}
		check, ok := adoptionChecks[f.Version]
		if !ok {
			continue // unknown legacy file: run it normally
		}
		var holds bool
		// A check that errors (for example a table it reads is missing)
		// counts as "not adopted": the file then runs once, as it always did.
		if err := conn.QueryRow(ctx, check).Scan(&holds); err != nil {
			continue
		}
		if holds {
			adopt = append(adopt, f)
		}
	}
	if len(adopt) == 0 {
		return nil, nil
	}

	tx, err := conn.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("store: migrate adopt begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	names := make([]string, 0, len(adopt))
	for _, f := range adopt {
		if _, err := tx.Exec(ctx, `
INSERT INTO schema_migrations (version, name, checksum, how)
VALUES ($1, $2, $3, 'adopted')
ON CONFLICT (version) DO NOTHING`, f.Version, f.Name, f.Checksum); err != nil {
			return nil, fmt.Errorf("store: migrate adopt %s: %w", f.Name, err)
		}
		names = append(names, f.Name)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("store: migrate adopt commit: %w", err)
	}
	return names, nil
}

// applyMigration runs one file and records it, atomically.
func applyMigration(ctx context.Context, conn *pgx.Conn, f migrationFile) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("store: begin tx for %s: %w", f.Name, err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	if f.SQL != "" {
		if _, err := tx.Exec(ctx, f.SQL); err != nil {
			return fmt.Errorf("store: exec migration %s: %w", f.Name, err)
		}
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO schema_migrations (version, name, checksum, how)
VALUES ($1, $2, $3, 'applied')`, f.Version, f.Name, f.Checksum); err != nil {
		return fmt.Errorf("store: record migration %s: %w", f.Name, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("store: commit migration %s: %w", f.Name, err)
	}
	return nil
}

// PendingMigrations lists embedded migration files the ledger does not
// record, without applying anything.
func (s *PostgresStore) PendingMigrations(ctx context.Context) ([]string, error) {
	files, err := loadMigrationFiles()
	if err != nil {
		return nil, err
	}
	var exists bool
	if err := s.pool.QueryRow(ctx,
		`SELECT to_regclass('public.schema_migrations') IS NOT NULL`).Scan(&exists); err != nil {
		return nil, fmt.Errorf("store: PendingMigrations: %w", err)
	}
	applied := map[string]bool{}
	if exists {
		rows, err := s.pool.Query(ctx, `SELECT version FROM schema_migrations`)
		if err != nil {
			return nil, fmt.Errorf("store: PendingMigrations: %w", err)
		}
		for rows.Next() {
			var v string
			if err := rows.Scan(&v); err != nil {
				rows.Close()
				return nil, err
			}
			applied[v] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	var pending []string
	for _, f := range files {
		if !applied[f.Version] {
			pending = append(pending, f.Name)
		}
	}
	return pending, nil
}
