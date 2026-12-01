-- Dropping the hash only means the next boot re-seeds evidence cards from the
-- embedded file once; no seeded data is lost.
DROP TABLE IF EXISTS seed_state;
