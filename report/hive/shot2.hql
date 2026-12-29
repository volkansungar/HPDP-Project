SELECT year(from_unixtime(slot_event_ms DIV 1000)) AS y, label_state, count(*) AS n, round(avg(brier_term),6) AS brier, round(avg(base_brier_term),6) AS base, round(1-avg(brier_term)/avg(base_brier_term),4) AS skill
FROM forecast_evaluation WHERE run_id='uc3-history-6' GROUP BY year(from_unixtime(slot_event_ms DIV 1000)), label_state ORDER BY y, label_state;
