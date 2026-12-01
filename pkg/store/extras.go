package store

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// This file holds capabilities added beside the Store interface without
// changing it (the interface is implemented by test doubles in other
// packages). The HTTP layer reaches them by type-asserting its store.Store to
// one of the small interfaces below; *PostgresStore implements all of them.

// ErrNotFound is returned (wrapped) when a caller names a row that does not
// exist, for example an unknown analysis id passed to
// QueryLISACountyProfileForAnalysis. Its message contains "not found" so the
// gateway's existing string-based not-found check also recognises it.
var ErrNotFound = errors.New("not found")

// ErrInvalidPaging is the sentinel every paging validation error matches with
// errors.Is. Handlers map it to HTTP 400.
var ErrInvalidPaging = errors.New("invalid paging")

// MaxStoreLimit is the largest page the store will serve in one call. Internal
// callers (analysis executors, the CLI) read up to this many rows at once; the
// public API applies its own, smaller cap in the handler.
const MaxStoreLimit = 10000

// PagingError describes one invalid limit or offset. It matches
// ErrInvalidPaging under errors.Is, and its message is plain enough to show to
// an API caller (it contains no SQL or internal detail).
type PagingError struct {
	Field string // "limit" or "offset"
	Value int
}

func (e *PagingError) Error() string {
	switch e.Field {
	case "offset":
		return fmt.Sprintf("offset must be zero or a positive integer (got %d)", e.Value)
	default:
		return fmt.Sprintf("limit must be between 1 and %d (got %d)", MaxStoreLimit, e.Value)
	}
}

// Is lets errors.Is(err, ErrInvalidPaging) match any *PagingError.
func (e *PagingError) Is(target error) bool { return target == ErrInvalidPaging }

// validatePaging checks a limit/offset pair. A zero limit means "use the
// method's default" and stays valid, as it always has been.
func validatePaging(limit, offset int) error {
	if limit < 0 || limit > MaxStoreLimit {
		return &PagingError{Field: "limit", Value: limit}
	}
	if offset < 0 {
		return &PagingError{Field: "offset", Value: offset}
	}
	return nil
}

// ListCounter returns the real number of rows a list filter matches, ignoring
// its Limit and Offset, so list endpoints can report total != page size.
type ListCounter interface {
	CountPolicies(ctx context.Context, q PolicyQuery) (int, error)
	CountEvidenceCards(ctx context.Context, f EvidenceCardFilter) (int, error)
}

// LISAProfiler describes ONE LISA analysis for a county. analysisID == ""
// selects the most recent LISA analysis. An unknown analysisID returns an
// error wrapping ErrNotFound.
type LISAProfiler interface {
	QueryLISACountyProfileForAnalysis(ctx context.Context, countyGEOID, analysisID string) (*LISACountyProfile, error)
}

// RunRecoverer fails analysis runs left in the 'running' state by a process
// that stopped before finishing them. Call it once at startup, before the
// runner starts claiming work.
type RunRecoverer interface {
	RecoverStaleRuns(ctx context.Context, olderThan time.Duration) (int64, error)
}

// EvidenceSeeder is SeedEvidenceCardsFromJSON with a report of what happened,
// so the server log can say "unchanged" instead of "seeded" on every boot.
type EvidenceSeeder interface {
	SeedEvidenceCards(ctx context.Context, jsonData []byte) (EvidenceSeedResult, error)
}

// EvidenceSeedResult reports one evidence-card seeding attempt.
type EvidenceSeedResult struct {
	// Skipped is true when the embedded file's hash equals the hash recorded
	// at the last seed, so nothing was written.
	Skipped bool
	// Hash is the sha256 (hex) of the embedded file.
	Hash string
	// Upserted is the number of cards written (every card in the file).
	Upserted int
	// Removed is the number of stored cards deleted because their policy_id
	// is no longer in the file.
	Removed int64
}

// MigrateReport records what one Migrate call did.
type MigrateReport struct {
	// Applied lists migration files executed by this call.
	Applied []string
	// Adopted lists legacy files recorded in the ledger WITHOUT being
	// executed, because the database already showed their effect (first run
	// of the ledger on a database migrated by an older binary).
	Adopted []string
	// AlreadyApplied counts files the ledger already held before this call.
	AlreadyApplied int
}

// Compile-time checks that the Postgres store implements every side interface.
var (
	_ ListCounter    = (*PostgresStore)(nil)
	_ LISAProfiler   = (*PostgresStore)(nil)
	_ RunRecoverer   = (*PostgresStore)(nil)
	_ EvidenceSeeder = (*PostgresStore)(nil)
)
