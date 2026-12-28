-- Extra columns on contract tables; run once after contract.hql.
ALTER TABLE candidates_avro ADD COLUMNS (state_event_ms BIGINT, emitted_wall_ms BIGINT) CASCADE;
