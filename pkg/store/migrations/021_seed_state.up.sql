-- Records the content hash of each embedded seed file at its last successful
-- seed, so a seeder can tell "unchanged since last boot" (do nothing) from
-- "the embedded file changed" (replace the table's contents). Before this,
-- SeedEvidenceCardsFromJSON skipped whenever evidence_cards had any row, so a
-- corrected evidence_cards.json never reached an existing database.
CREATE TABLE IF NOT EXISTS seed_state (
    name           TEXT PRIMARY KEY,          -- e.g. 'evidence_cards'
    content_sha256 TEXT NOT NULL,             -- hex sha256 of the embedded file
    rows           INTEGER,                   -- rows in the file at that seed
    seeded_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
