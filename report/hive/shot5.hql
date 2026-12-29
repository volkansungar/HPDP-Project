SELECT 'triggers' AS t, sum(if(a.k IS NULL,1,0)) AS lost, sum(if(b.k IS NULL,1,0)) AS extra, count(*) AS n FROM
 (SELECT trigger_id AS k FROM triggers_avro WHERE run_id='fault-live') a FULL OUTER JOIN (SELECT trigger_id AS k FROM triggers_pq WHERE run_id='fault-bounded') b ON a.k=b.k;
SELECT 'candidates' AS t, sum(if(a.k IS NULL,1,0)) AS lost, sum(if(b.k IS NULL,1,0)) AS extra, count(*) AS n FROM
 (SELECT concat_ws('|', candidate_id, state, cast(state_event_ms AS string), coalesce(catalog_event_id,'-')) AS k FROM candidates_avro WHERE run_id='fault-live') a FULL OUTER JOIN
 (SELECT concat_ws('|', candidate_id, state, cast(state_event_ms AS string), coalesce(catalog_event_id,'-')) AS k FROM candidates_pq WHERE run_id='fault-bounded') b ON a.k=b.k;
SELECT a.model_name AS t, count(*) AS n_live, count(DISTINCT a.k) AS distinct_live, sum(if(b.k IS NULL,1,0)) AS extra, sum(if(a.alerted,1,0)) AS alerts FROM
 (SELECT model_name, alerted, concat_ws('|', model_name, entity_id, cast(event_ms AS string)) AS k FROM predictions_avro WHERE run_id='fault-live') a LEFT JOIN
 (SELECT concat_ws('|', model_name, entity_id, cast(event_ms AS string)) AS k FROM predictions_pq WHERE run_id='fault-bounded') b ON a.k=b.k GROUP BY a.model_name;
SELECT model_name, count(*) AS n_reference FROM predictions_pq WHERE run_id='fault-bounded' GROUP BY model_name;
