-- Extra columns on contract tables; run once after contract.hql.
ALTER TABLE candidates_avro ADD COLUMNS (state_event_ms BIGINT, emitted_wall_ms BIGINT) CASCADE;
ALTER TABLE experiment_runs ADD COLUMNS (parallelism INT, job_arguments STRING, job_state STRING, job_duration_ms BIGINT, note STRING);
-- v2: files written before this column read back as NULL through the same table
ALTER TABLE predictions_avro ADD COLUMNS (prediction_sigma DOUBLE) CASCADE;
