package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

// evidenceSeedName is the seed_state row that records the embedded
// evidence_cards.json hash.
const evidenceSeedName = "evidence_cards"

// evidenceSeedLockKey serialises concurrent seeders (two replicas booting).
const evidenceSeedLockKey int64 = 0x7064695f65766964 // "pdi_evid"

const evidenceCardUpsertSQL = `
INSERT INTO evidence_cards (policy_id, policy_title, category, equity_dimension, title, key_finding, data_quality, findings, indicators, statewide_context, county_variation, top_need_counties, bottom_need_counties)
VALUES ($1, $2, $3, $4, NULLIF($5, ''), NULLIF($6, ''), NULLIF($7, ''), $8::jsonb, $9::jsonb, $10::jsonb, $11::jsonb, $12::jsonb, $13::jsonb)
ON CONFLICT (policy_id) DO UPDATE SET
    policy_title        = EXCLUDED.policy_title,
    category            = EXCLUDED.category,
    equity_dimension    = EXCLUDED.equity_dimension,
    title               = EXCLUDED.title,
    key_finding         = EXCLUDED.key_finding,
    data_quality        = EXCLUDED.data_quality,
    findings            = EXCLUDED.findings,
    indicators          = EXCLUDED.indicators,
    statewide_context   = EXCLUDED.statewide_context,
    county_variation    = EXCLUDED.county_variation,
    top_need_counties   = EXCLUDED.top_need_counties,
    bottom_need_counties = EXCLUDED.bottom_need_counties`

// queueEvidenceCardUpserts queues one upsert per card (by policy_id).
func queueEvidenceCardUpserts(batch *pgx.Batch, cards []EvidenceCard) {
	for _, card := range cards {
		batch.Queue(evidenceCardUpsertSQL,
			card.PolicyID,
			card.PolicyTitle,
			card.Category,
			card.EquityDimension,
			card.Title,
			card.KeyFinding,
			card.DataQuality,
			card.Findings,
			card.Indicators,
			card.StatewideContext,
			card.CountyVariation,
			card.TopNeedCounties,
			card.BottomNeedCounties,
		)
	}
}

// evidenceCardWhere builds the WHERE fragment shared by QueryEvidenceCards
// and CountEvidenceCards.
func evidenceCardWhere(f EvidenceCardFilter) (string, []interface{}) {
	args := []interface{}{}
	clauses := []string{}
	if f.Category != "" {
		args = append(args, f.Category)
		clauses = append(clauses, fmt.Sprintf("category = $%d", len(args)))
	}
	if f.EquityDimension != "" {
		args = append(args, f.EquityDimension)
		clauses = append(clauses, fmt.Sprintf("equity_dimension = $%d", len(args)))
	}
	if f.PolicyID != "" {
		args = append(args, f.PolicyID)
		clauses = append(clauses, fmt.Sprintf("policy_id = $%d", len(args)))
	}
	if len(clauses) == 0 {
		return "", args
	}
	return "WHERE " + strings.Join(clauses, " AND "), args
}

// CountEvidenceCards returns how many evidence cards match f's filters,
// ignoring f.Limit and f.Offset.
func (s *PostgresStore) CountEvidenceCards(ctx context.Context, f EvidenceCardFilter) (int, error) {
	where, args := evidenceCardWhere(f)
	var n int
	if err := s.pool.QueryRow(ctx, "SELECT COUNT(*) FROM evidence_cards "+where, args...).Scan(&n); err != nil {
		return 0, fmt.Errorf("store: CountEvidenceCards: %w", err)
	}
	return n, nil
}

// parseEvidenceCardsJSON parses the embedded evidence_cards.json and rejects
// a file that must not replace the table: not a JSON array of objects, an
// empty array, a card with a blank policy_id, or two cards sharing one.
func parseEvidenceCardsJSON(jsonData []byte) ([]EvidenceCard, error) {
	type jsonCard struct {
		PolicyID           string          `json:"policy_id"`
		PolicyTitle        string          `json:"policy_title"`
		Category           string          `json:"category"`
		EquityDimension    string          `json:"equity_dimension"`
		KeyFinding         string          `json:"key_finding"`
		DataQuality        string          `json:"data_quality"`
		Title              string          `json:"title"`
		Findings           json.RawMessage `json:"findings"`
		Indicators         json.RawMessage `json:"indicators"`
		StatewideContext   json.RawMessage `json:"statewide_context"`
		CountyVariation    json.RawMessage `json:"county_variation"`
		TopNeedCounties    json.RawMessage `json:"top_need_counties"`
		BottomNeedCounties json.RawMessage `json:"bottom_need_counties"`
	}

	var rawCards []jsonCard
	if err := json.Unmarshal(jsonData, &rawCards); err != nil {
		return nil, fmt.Errorf("parse: %w", err)
	}
	if len(rawCards) == 0 {
		return nil, errors.New("file holds no cards; refusing to empty the table")
	}

	orDefault := func(m json.RawMessage, def string) []byte {
		if len(m) == 0 || string(m) == "null" {
			return []byte(def)
		}
		return m
	}

	seen := make(map[string]bool, len(rawCards))
	cards := make([]EvidenceCard, 0, len(rawCards))
	for i, rc := range rawCards {
		id := strings.TrimSpace(rc.PolicyID)
		if id == "" {
			return nil, fmt.Errorf("card %d has a blank policy_id", i)
		}
		if id != rc.PolicyID {
			return nil, fmt.Errorf("card %d policy_id %q has surrounding whitespace", i, rc.PolicyID)
		}
		if seen[id] {
			return nil, fmt.Errorf("policy_id %q appears more than once", id)
		}
		seen[id] = true
		cards = append(cards, EvidenceCard{
			PolicyID:           rc.PolicyID,
			PolicyTitle:        rc.PolicyTitle,
			Category:           rc.Category,
			EquityDimension:    rc.EquityDimension,
			Title:              rc.Title,
			KeyFinding:         rc.KeyFinding,
			DataQuality:        rc.DataQuality,
			Findings:           orDefault(rc.Findings, "[]"),
			Indicators:         orDefault(rc.Indicators, "[]"),
			StatewideContext:   orDefault(rc.StatewideContext, "{}"),
			CountyVariation:    orDefault(rc.CountyVariation, "{}"),
			TopNeedCounties:    orDefault(rc.TopNeedCounties, "[]"),
			BottomNeedCounties: orDefault(rc.BottomNeedCounties, "[]"),
		})
	}
	return cards, nil
}

// SeedEvidenceCardsFromJSON makes the evidence_cards table hold exactly the
// cards in jsonData (typically the //go:embed'ed evidence_cards.json). See
// SeedEvidenceCards; this form keeps the Store interface signature.
func (s *PostgresStore) SeedEvidenceCardsFromJSON(ctx context.Context, jsonData []byte) error {
	_, err := s.SeedEvidenceCards(ctx, jsonData)
	return err
}

// SeedEvidenceCards replaces the evidence_cards table's contents with the
// cards in jsonData whenever the file's sha256 differs from the hash recorded
// at the last seed (seed_state, migration 021), and does nothing when it
// matches. Before this, seeding was skipped whenever the table had any row,
// so a corrected embedded file never reached an existing database.
//
// The replacement upserts every card by policy_id (unchanged cards keep their
// SERIAL id) and deletes cards whose policy_id is gone, in one transaction
// under an advisory lock, with the new hash written in the same transaction.
// A file that fails validation (see parseEvidenceCardsJSON) leaves the table
// and the recorded hash untouched.
func (s *PostgresStore) SeedEvidenceCards(ctx context.Context, jsonData []byte) (EvidenceSeedResult, error) {
	sum := sha256.Sum256(jsonData)
	res := EvidenceSeedResult{Hash: hex.EncodeToString(sum[:])}

	recorded, err := s.recordedSeedHash(ctx, s.pool)
	if err != nil {
		return res, err
	}
	if recorded == res.Hash {
		res.Skipped = true
		return res, nil
	}

	cards, err := parseEvidenceCardsJSON(jsonData)
	if err != nil {
		return res, fmt.Errorf("store: SeedEvidenceCards: %w", err)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return res, fmt.Errorf("store: SeedEvidenceCards begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, evidenceSeedLockKey); err != nil {
		return res, fmt.Errorf("store: SeedEvidenceCards lock: %w", err)
	}
	// Another process may have seeded this exact file while we waited.
	if recorded, err = s.recordedSeedHash(ctx, tx); err != nil {
		return res, err
	}
	if recorded == res.Hash {
		res.Skipped = true
		return res, nil
	}

	batch := &pgx.Batch{}
	queueEvidenceCardUpserts(batch, cards)
	br := tx.SendBatch(ctx, batch)
	for i, card := range cards {
		if _, err := br.Exec(); err != nil {
			br.Close()
			return res, fmt.Errorf("store: SeedEvidenceCards upsert[%d] policy_id=%s: %w", i, card.PolicyID, err)
		}
	}
	if err := br.Close(); err != nil {
		return res, fmt.Errorf("store: SeedEvidenceCards batch: %w", err)
	}
	res.Upserted = len(cards)

	ids := make([]string, len(cards))
	for i, c := range cards {
		ids[i] = c.PolicyID
	}
	tag, err := tx.Exec(ctx, `DELETE FROM evidence_cards WHERE policy_id <> ALL($1::text[])`, ids)
	if err != nil {
		return res, fmt.Errorf("store: SeedEvidenceCards remove stale: %w", err)
	}
	res.Removed = tag.RowsAffected()

	if _, err := tx.Exec(ctx, `
INSERT INTO seed_state (name, content_sha256, rows, seeded_at)
VALUES ($1, $2, $3, now())
ON CONFLICT (name) DO UPDATE SET
    content_sha256 = EXCLUDED.content_sha256,
    rows           = EXCLUDED.rows,
    seeded_at      = EXCLUDED.seeded_at`, evidenceSeedName, res.Hash, len(cards)); err != nil {
		return res, fmt.Errorf("store: SeedEvidenceCards record hash: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return res, fmt.Errorf("store: SeedEvidenceCards commit: %w", err)
	}
	return res, nil
}

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// recordedSeedHash returns the evidence-card hash recorded at the last seed,
// or "" when none is recorded.
func (s *PostgresStore) recordedSeedHash(ctx context.Context, q queryRower) (string, error) {
	var h string
	err := q.QueryRow(ctx, `SELECT content_sha256 FROM seed_state WHERE name = $1`, evidenceSeedName).Scan(&h)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("store: read seed_state: %w", err)
	}
	return h, nil
}
