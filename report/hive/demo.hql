MSCK REPAIR TABLE triggers_avro; MSCK REPAIR TABLE candidates_avro; MSCK REPAIR TABLE predictions_avro;
SELECT kind, count(*) AS n FROM triggers_avro WHERE run_id='RUN_ID' GROUP BY kind;
SELECT state, count(*) AS n FROM candidates_avro WHERE run_id='RUN_ID' GROUP BY state;
SELECT from_unixtime(event_ms DIV 1000) AS event_time_utc, substr(entity_id, 1, 10) AS candidate, round(prediction, 2) AS magnitude, emitted_wall_ms - ready_wall_ms AS scoring_ms FROM predictions_avro WHERE run_id='RUN_ID' AND alerted ORDER BY event_time_utc LIMIT 12;
