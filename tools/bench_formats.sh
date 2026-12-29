#!/usr/bin/env bash
# Experiment 5: the same 14 days as Avro (rec-live-2) and Parquet (rec-bounded), bytes in HDFS and one query timed 5 times.
# Copies only these two runs' trigger and health files to /seismic_bench, so other runs do not disturb the comparison.
cd "$(dirname "$0")/.."
docker exec -i seismic-namenode-1 bash -s <<'S' 2>&1 | grep -v WARN
cd /tmp/export; rm -rf /tmp/bench; mkdir -p /tmp/bench/avro /tmp/bench/parquet
for t in triggers_avro station_health_avro; do
  find live/$t -name 'rec-live-2-*' | while read f; do d=/tmp/bench/avro/${f#live/}; mkdir -p $(dirname $d); cp $f $d; done
  find bounded/$t -name 'rec-bounded-*' | while read f; do d=/tmp/bench/parquet/${f#bounded/}; mkdir -p $(dirname $d); cp $f $d; done
done
hdfs dfs -rm -r -f -skipTrash /seismic_bench >/dev/null; hdfs dfs -put /tmp/bench /seismic_bench
hdfs dfs -count /seismic_bench/*/*
S
sed 's/^ *//' report/hive/bench.hql | docker exec -i seismic-hiveserver2-1 beeline -u jdbc:hive2://localhost:10000 -n hive --outputformat=tsv2 -f /dev/stdin 2>&1 | grep -E '^(avro|parquet)|selected|Error' 
