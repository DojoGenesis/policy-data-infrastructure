-- Correct stored LISA cluster labels from the stored quadrant code.
--
-- analysis/spatial_lisa.py mapped esda's Moran_Local.q codes as
-- {1: HH, 2: LL, 3: HL, 4: LH}. esda documents q as
-- "1 HH, 2 LH, 3 LL, 4 HL" (esda 2.9.0, moran.py, Moran_Local docstring;
-- the default geoda_quads=False keeps that order), so quadrant 3 (low value,
-- low-valued neighbours) was stored as 'HL' and quadrant 2 as 'LL', and so on.
--
-- Every LISA score row carries details->>'quadrant' (the raw q code, written
-- by every version of the script), so the label is RECOMPUTED from the code
-- rather than swapped. That makes this safe to run any number of times and
-- correct whether rows written by the fixed generator land before or after
-- it: a row whose label already matches its quadrant is not touched.
--
-- Only significant rows carry a quadrant label; 'NS' (not significant at
-- p < 0.05) rows are left alone, as are rows with no quadrant code.
UPDATE analysis_scores s
SET tier = CASE s.details->>'quadrant'
               WHEN '1' THEN 'HH'
               WHEN '2' THEN 'LH'
               WHEN '3' THEN 'LL'
               WHEN '4' THEN 'HL'
           END
FROM analyses a
WHERE a.id = s.analysis_id
  AND a.type = 'lisa'
  AND s.tier IN ('HH', 'LH', 'LL', 'HL')
  AND s.details->>'quadrant' IN ('1', '2', '3', '4')
  AND s.tier IS DISTINCT FROM CASE s.details->>'quadrant'
                                 WHEN '1' THEN 'HH'
                                 WHEN '2' THEN 'LH'
                                 WHEN '3' THEN 'LL'
                                 WHEN '4' THEN 'HL'
                             END;
