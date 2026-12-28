-- Seismic Pulse output contract, Hive 4. Locations follow /seismic/<live|bounded>/<table>/.

CREATE EXTERNAL TABLE triggers_avro (
  run_id STRING,
  trigger_id STRING,
  seed_id STRING,
  kind STRING,
  trigger_event_ms BIGINT,
  peak_ratio DOUBLE,
  emitted_wall_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/seismic/live/triggers_avro/';

CREATE EXTERNAL TABLE candidates_avro (
  run_id STRING,
  candidate_id STRING,
  state STRING,
  first_trigger_event_ms BIGINT,
  stations ARRAY<STRING>,
  catalog_event_id STRING,
  catalog_version INT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/seismic/live/candidates_avro/';

CREATE EXTERNAL TABLE station_health_avro (
  run_id STRING,
  seed_id STRING,
  minute_event_ms BIGINT,
  chunks INT,
  duplicates INT,
  chunks_too_late INT,
  gap_seconds DOUBLE,
  mean_delay_ms BIGINT)
PARTITIONED BY (dt STRING)
STORED AS AVRO
LOCATION '/seismic/live/station_health_avro/';

CREATE EXTERNAL TABLE predictions_avro (
  run_id STRING,
  entity_id STRING,
  features MAP<STRING,DOUBLE>,
  prediction DOUBLE,
  baseline DOUBLE,
  alerted BOOLEAN,
  is_warmup BOOLEAN,
  event_ms BIGINT,
  third_chunk_arrival_wall_ms BIGINT,
  ready_wall_ms BIGINT,
  emitted_wall_ms BIGINT)
PARTITIONED BY (model_name STRING, model_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/seismic/live/predictions_avro/';

CREATE EXTERNAL TABLE region_profiles_pq (
  run_id STRING,
  region_cell STRING,
  slot_start TIMESTAMP,
  n_1d INT,
  n_7d INT,
  n_30d INT,
  n_m3_30d INT,
  max_mag_7d DOUBLE,
  hours_since_m3 DOUBLE,
  rate_ratio_7d DOUBLE,
  fault_km DOUBLE)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/region_profiles_pq/';

CREATE EXTERNAL TABLE experiment_runs (
  run_id STRING,
  track STRING,
  run_kind STRING,
  assets_version STRING,
  code_commit STRING,
  rule_version STRING,
  feature_version STRING,
  model_versions STRING,
  source_offsets STRING,
  replay_speed STRING,
  replay_offset_ms BIGINT,
  reorder_lateness_ms BIGINT,
  start_time TIMESTAMP,
  end_time TIMESTAMP)
STORED AS PARQUET
LOCATION '/seismic/bounded/experiment_runs/';
