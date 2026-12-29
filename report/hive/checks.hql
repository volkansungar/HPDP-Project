-- Every run is registered with its settings
SELECT run_id, run_kind, code_commit, rule_version, replay_speed, reorder_lateness_ms, parallelism, job_state FROM experiment_runs ORDER BY start_time;
-- Schema change: files written before the column exists read back as NULL, v2 files carry a value
SELECT model_version, count(*) AS n, count(prediction_sigma) AS with_sigma FROM predictions_avro WHERE model_name='eew_magnitude' GROUP BY model_version;
-- Rules v1 and v2 side by side
SELECT rule_version, run_id, state, count(*) AS n FROM candidates_avro WHERE run_id IN ('rec-live-2','v2-live') GROUP BY rule_version, run_id, state;
-- Fault run: rows and distinct keys must be equal (no duplicates). COUNT(DISTINCT a, b) skips rows with a NULL, so nullable columns get a default.
SELECT 'triggers' AS t, count(*) AS n, count(DISTINCT seed_id, kind, trigger_event_ms) AS keys FROM triggers_avro WHERE run_id='fault-live'
UNION ALL SELECT 'candidates', count(*), count(DISTINCT candidate_id, state, coalesce(catalog_version, -1), coalesce(state_event_ms, -1)) FROM candidates_avro WHERE run_id='fault-live';
