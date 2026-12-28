-- UC3 acceptance: n_30d of three cells at the first live slot, recounted from the raw publications in plain SQL.
WITH latest AS (
  SELECT event_id, origin_event_ms, lat, lon, magnitude,
         row_number() OVER (PARTITION BY event_id ORDER BY version DESC) rn
  FROM catalog_publications_pq
  WHERE run_id = '${hivevar:run}' AND available_event_ms <= 1562198400000),
counted AS (
  SELECT concat(cast(cast(floor(lat * 2) / 2 AS decimal(4,1)) AS string), '_', cast(cast(floor(lon * 2) / 2 AS decimal(5,1)) AS string)) cell, count(*) n
  FROM latest
  WHERE rn = 1 AND magnitude >= 1.5 AND origin_event_ms > 1562198400000 - 2592000000 AND origin_event_ms <= 1562198400000
  GROUP BY floor(lat * 2) / 2, floor(lon * 2) / 2)
SELECT p.region_cell, p.n_30d AS pipeline, coalesce(c.n, 0) AS independent_sql, p.n_30d = coalesce(c.n, 0) AS equal
FROM region_profiles_pq p LEFT JOIN counted c ON c.cell = p.region_cell
WHERE p.run_id = '${hivevar:run}' AND p.slot_start = '2019-07-04 00:00:00'
  AND p.region_cell IN ('35.5_-118.0', '33.0_-116.5', '34.0_-117.5');
