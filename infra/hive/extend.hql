-- Extra columns on contract tables; run once after contract.hql.
ALTER TABLE candidates_avro ADD COLUMNS (state_event_ms BIGINT, emitted_wall_ms BIGINT) CASCADE;
ALTER TABLE experiment_runs ADD COLUMNS (parallelism INT, job_arguments STRING, job_state STRING, job_duration_ms BIGINT, note STRING);
