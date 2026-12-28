-- Parquet twins of the contract tables, written by bounded runs. x_ts is the TIMESTAMP of x_ms.
CREATE EXTERNAL TABLE IF NOT EXISTS triggers_pq (
  run_id STRING, trigger_id STRING, seed_id STRING, kind STRING, trigger_event_ms BIGINT, trigger_event_ts TIMESTAMP,
  peak_ratio DOUBLE, emitted_wall_ms BIGINT, emitted_wall_ts TIMESTAMP)
PARTITIONED BY (rule_version STRING, dt STRING) STORED AS PARQUET LOCATION '/seismic/bounded/triggers_avro/';
CREATE EXTERNAL TABLE IF NOT EXISTS station_health_pq (
  run_id STRING, seed_id STRING, minute_event_ms BIGINT, minute_event_ts TIMESTAMP, chunks INT, duplicates INT,
  chunks_too_late INT, gap_seconds DOUBLE, mean_delay_ms BIGINT)
PARTITIONED BY (dt STRING) STORED AS PARQUET LOCATION '/seismic/bounded/station_health_avro/';
CREATE EXTERNAL TABLE IF NOT EXISTS candidates_pq (
  run_id STRING, candidate_id STRING, state STRING, first_trigger_event_ms BIGINT, first_trigger_event_ts TIMESTAMP,
  stations ARRAY<STRING>, catalog_event_id STRING, catalog_version INT, state_event_ms BIGINT, state_event_ts TIMESTAMP,
  emitted_wall_ms BIGINT, emitted_wall_ts TIMESTAMP)
PARTITIONED BY (rule_version STRING, dt STRING) STORED AS PARQUET LOCATION '/seismic/bounded/candidates_avro/';
CREATE EXTERNAL TABLE IF NOT EXISTS predictions_pq (
  run_id STRING, entity_id STRING, features MAP<STRING,DOUBLE>, prediction DOUBLE, baseline DOUBLE, alerted BOOLEAN,
  is_warmup BOOLEAN, event_ms BIGINT, event_ts TIMESTAMP, third_chunk_arrival_wall_ms BIGINT, third_chunk_arrival_wall_ts TIMESTAMP,
  ready_wall_ms BIGINT, ready_wall_ts TIMESTAMP, emitted_wall_ms BIGINT, emitted_wall_ts TIMESTAMP, prediction_sigma DOUBLE)
PARTITIONED BY (model_name STRING, model_version STRING, dt STRING) STORED AS PARQUET LOCATION '/seismic/bounded/predictions_avro/';
CREATE EXTERNAL TABLE IF NOT EXISTS forecast_labels_pq (
  run_id STRING, region_cell STRING, slot_event_ms BIGINT, slot_event_ts TIMESTAMP, label_cutoff_event_ms BIGINT,
  label_cutoff_event_ts TIMESTAMP, label INT)
PARTITIONED BY (rule_version STRING, dt STRING) STORED AS PARQUET LOCATION '/seismic/bounded/forecast_labels/';
CREATE EXTERNAL TABLE IF NOT EXISTS catalog_publications_pq (
  run_id STRING, event_id STRING, version INT, available_event_ms BIGINT, available_event_ts TIMESTAMP, origin_event_ms BIGINT,
  origin_event_ts TIMESTAMP, lat DOUBLE, lon DOUBLE, depth_km DOUBLE, magnitude DOUBLE)
PARTITIONED BY (rule_version STRING, dt STRING) STORED AS PARQUET LOCATION '/seismic/bounded/catalog_publications/';
