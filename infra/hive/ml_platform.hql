-- The shared ML tables: a registry of model files, and one delayed-label join per model.
CREATE EXTERNAL TABLE IF NOT EXISTS model_registry (
  model_name STRING, model_version STRING, model_type STRING, feature_version STRING, trained_from_run_id STRING, train_years STRING, model_json STRING)
STORED AS PARQUET LOCATION '/seismic/bounded/model_registry/';
-- UC3: a forecast is evaluated once its label exists (14 days after the slot); without a label it is PENDING_LABEL, never 0
CREATE OR REPLACE VIEW forecast_evaluation AS
SELECT p.run_id, p.model_name, p.model_version, p.entity_id AS region_cell, p.event_ms AS slot_event_ms, p.is_warmup, p.prediction, p.baseline,
       l.label, if(l.label IS NULL, 'PENDING_LABEL', 'MATURE') AS label_state,
       pow(p.prediction - l.label, 2) AS brier_term, pow(p.baseline - l.label, 2) AS base_brier_term
FROM predictions_pq p LEFT JOIN forecast_labels_pq l
  ON l.run_id = p.run_id AND l.region_cell = p.entity_id AND l.slot_event_ms = p.event_ms
WHERE p.model_name = 'forecast_m3_7d';
