SELECT model_version, count(*) AS estimates, sum(if(alerted,1,0)) AS alerts, round(avg(prediction),3) AS mean_magnitude, round(avg(prediction_sigma),3) AS sigma
FROM predictions_avro WHERE model_name='eew_magnitude' AND run_id IN ('rec-live-2','v2-live') GROUP BY model_version;
SELECT model_version, count(*) AS n, count(prediction_sigma) AS with_sigma FROM predictions_avro WHERE model_name='eew_magnitude' GROUP BY model_version;
SELECT rule_version, run_id, state, count(*) AS n FROM candidates_avro WHERE run_id IN ('rec-live-2','v2-live') GROUP BY rule_version, run_id, state;
