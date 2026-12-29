WITH one AS (SELECT min(candidate_id) AS id FROM candidates_avro WHERE run_id='rec-live-2' AND state='REVISED' AND dt='2019-07-06')
SELECT c.state, c.catalog_event_id, c.catalog_version, from_unixtime(c.state_event_ms DIV 1000) AS state_time_utc
FROM candidates_avro c JOIN one ON c.candidate_id=one.id WHERE c.run_id='rec-live-2' ORDER BY c.state_event_ms, c.catalog_version;
WITH one AS (SELECT min(m.candidate_id) AS id FROM candidates_avro u JOIN candidates_avro m ON u.candidate_id=m.candidate_id AND u.run_id=m.run_id
  WHERE u.run_id='rec-live-2' AND u.state='UNMATCHED' AND m.state='MATCHED' AND m.state_event_ms > u.state_event_ms)
SELECT c.state, c.catalog_event_id, c.catalog_version, from_unixtime(c.state_event_ms DIV 1000) AS state_time_utc
FROM candidates_avro c JOIN one ON c.candidate_id=one.id WHERE c.run_id='rec-live-2' ORDER BY c.state_event_ms, c.catalog_version;
