-- Experiment 5: one aggregate over 806,400 station-minutes, Avro against Parquet, five times each in turn
DROP TABLE IF EXISTS bench_avro;
CREATE EXTERNAL TABLE bench_avro (run_id STRING, seed_id STRING, minute_event_ms BIGINT, chunks INT, duplicates INT, chunks_too_late INT, gap_seconds DOUBLE, mean_delay_ms BIGINT) PARTITIONED BY (dt STRING) STORED AS AVRO LOCATION '/seismic_bench/avro/station_health_avro/';
MSCK REPAIR TABLE bench_avro;
DROP TABLE IF EXISTS bench_parquet;
CREATE EXTERNAL TABLE bench_parquet (run_id STRING, seed_id STRING, minute_event_ms BIGINT, minute_event_ts TIMESTAMP, chunks INT, duplicates INT, chunks_too_late INT, gap_seconds DOUBLE, mean_delay_ms BIGINT) PARTITIONED BY (dt STRING) STORED AS PARQUET LOCATION '/seismic_bench/parquet/station_health_avro/';
MSCK REPAIR TABLE bench_parquet;
SELECT 'avro', seed_id, round(sum(gap_seconds), 1) AS gap FROM bench_avro GROUP BY seed_id ORDER BY gap DESC LIMIT 1;
SELECT 'parquet', seed_id, round(sum(gap_seconds), 1) AS gap FROM bench_parquet GROUP BY seed_id ORDER BY gap DESC LIMIT 1;
SELECT 'avro', seed_id, round(sum(gap_seconds), 1) AS gap FROM bench_avro GROUP BY seed_id ORDER BY gap DESC LIMIT 1;
SELECT 'parquet', seed_id, round(sum(gap_seconds), 1) AS gap FROM bench_parquet GROUP BY seed_id ORDER BY gap DESC LIMIT 1;
SELECT 'avro', seed_id, round(sum(gap_seconds), 1) AS gap FROM bench_avro GROUP BY seed_id ORDER BY gap DESC LIMIT 1;
SELECT 'parquet', seed_id, round(sum(gap_seconds), 1) AS gap FROM bench_parquet GROUP BY seed_id ORDER BY gap DESC LIMIT 1;
SELECT 'avro', seed_id, round(sum(gap_seconds), 1) AS gap FROM bench_avro GROUP BY seed_id ORDER BY gap DESC LIMIT 1;
SELECT 'parquet', seed_id, round(sum(gap_seconds), 1) AS gap FROM bench_parquet GROUP BY seed_id ORDER BY gap DESC LIMIT 1;
SELECT 'avro', seed_id, round(sum(gap_seconds), 1) AS gap FROM bench_avro GROUP BY seed_id ORDER BY gap DESC LIMIT 1;
SELECT 'parquet', seed_id, round(sum(gap_seconds), 1) AS gap FROM bench_parquet GROUP BY seed_id ORDER BY gap DESC LIMIT 1;
