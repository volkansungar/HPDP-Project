-- UC2: a candidate whose match was revised, with its whole lifecycle
WITH one AS (SELECT min(candidate_id) AS id FROM candidates_avro WHERE run_id='rec-live-2' AND state='REVISED' AND dt='2019-07-06')
SELECT c.state, c.catalog_event_id, c.catalog_version, from_unixtime(c.state_event_ms DIV 1000) AS state_time_utc
FROM candidates_avro c JOIN one ON c.candidate_id=one.id WHERE c.run_id='rec-live-2' ORDER BY c.state_event_ms, c.catalog_version;
-- UC2: a candidate that was UNMATCHED after 24 h and matched later by a late catalog entry
WITH one AS (SELECT min(m.candidate_id) AS id FROM candidates_avro u JOIN candidates_avro m ON u.candidate_id=m.candidate_id AND u.run_id=m.run_id
  WHERE u.run_id='rec-live-2' AND u.state='UNMATCHED' AND m.state='MATCHED' AND m.state_event_ms > u.state_event_ms)
SELECT c.state, c.catalog_event_id, c.catalog_version, from_unixtime(c.state_event_ms DIV 1000) AS state_time_utc
FROM candidates_avro c JOIN one ON c.candidate_id=one.id WHERE c.run_id='rec-live-2' ORDER BY c.state_event_ms, c.catalog_version;
-- Experiment 4: rows of the uninterrupted reference that the killed run lacks, and the reverse (all must be 0)
SELECT 'triggers' AS t, sum(if(a.k IS NULL,1,0)) AS lost, sum(if(b.k IS NULL,1,0)) AS extra, count(*) AS n FROM
 (SELECT trigger_id AS k FROM triggers_avro WHERE run_id='fault-live') a FULL OUTER JOIN (SELECT trigger_id AS k FROM triggers_pq WHERE run_id='fault-bounded') b ON a.k=b.k;
SELECT 'candidates' AS t, sum(if(a.k IS NULL,1,0)) AS lost, sum(if(b.k IS NULL,1,0)) AS extra, count(*) AS n FROM
 (SELECT concat_ws('|', candidate_id, state, cast(state_event_ms AS string), coalesce(catalog_event_id,'-')) AS k FROM candidates_avro WHERE run_id='fault-live') a FULL OUTER JOIN
 (SELECT concat_ws('|', candidate_id, state, cast(state_event_ms AS string), coalesce(catalog_event_id,'-')) AS k FROM candidates_pq WHERE run_id='fault-bounded') b ON a.k=b.k;
SELECT a.model_name AS t, count(*) AS n_live, count(DISTINCT a.k) AS distinct_live, sum(if(b.k IS NULL,1,0)) AS extra, sum(if(a.alerted,1,0)) AS alerts FROM
 (SELECT model_name, alerted, concat_ws('|', model_name, entity_id, cast(event_ms AS string)) AS k FROM predictions_avro WHERE run_id='fault-live') a LEFT JOIN
 (SELECT concat_ws('|', model_name, entity_id, cast(event_ms AS string)) AS k FROM predictions_pq WHERE run_id='fault-bounded') b ON a.k=b.k GROUP BY a.model_name;
SELECT model_name, count(*) AS n_reference FROM predictions_pq WHERE run_id='fault-bounded' GROUP BY model_name;
-- Experiment 3: v1 and v2 side by side
SELECT model_version, count(*) AS estimates, sum(if(alerted,1,0)) AS alerts, round(avg(prediction),3) AS mean_magnitude, round(avg(prediction_sigma),3) AS sigma
FROM predictions_avro WHERE model_name='eew_magnitude' AND run_id IN ('rec-live-2','v2-live') GROUP BY model_version;
-- Provenance of the models, and the delayed-label join
SELECT model_name, model_version, model_type, trained_from_run_id, train_years FROM model_registry;
SELECT year(from_unixtime(slot_event_ms DIV 1000)) AS y, label_state, count(*) AS n, round(avg(brier_term),6) AS brier, round(avg(base_brier_term),6) AS base, round(1-avg(brier_term)/avg(base_brier_term),4) AS skill
FROM forecast_evaluation WHERE run_id='uc3-history-6' GROUP BY year(from_unixtime(slot_event_ms DIV 1000)), label_state ORDER BY y, label_state;
