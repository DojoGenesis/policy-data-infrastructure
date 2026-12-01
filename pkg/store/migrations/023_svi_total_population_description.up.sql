-- 023: correct one catalog description that the About page prints.
--
-- The old text said this population estimate shares "the 2022 vintage" with
-- CDC PLACES (PLACES here is the 2025 release, 2023 survey data) and carried an
-- internal decision-record id. It only rewrites the old text, so running it
-- again changes nothing, and a fresh ingest already writes the new text.
UPDATE indicator_meta
SET description = 'ACS total population estimate carried in the CDC SVI file (E_TOTPOP, with M_TOTPOP margin of error). From the CDC SVI 2022 file; used to weight tract values up to counties.'
WHERE variable_id = 'svi_total_population'
  AND description IS DISTINCT FROM 'ACS total population estimate carried in the CDC SVI file (E_TOTPOP, with M_TOTPOP margin of error). From the CDC SVI 2022 file; used to weight tract values up to counties.';
