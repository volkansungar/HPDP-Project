#!/usr/bin/env bash
# Experiment 2 live, about one minute: the same 6 July chunks with up to 5 s of random delay, processed with L = 1 s and
# L = 5 s side by side, then the counts of both runs. Needs the topic jitter5.chunks. usage: tools/late_demo.sh
cd "$(dirname "$0")/.."; PY=.venv/bin/python; ID=$(date +%H%M%S); O=build-out/late-$ID; mkdir -p logs; P=()
echo "6 July 2019, every chunk up to 5 s late. Two jobs: L = 1 s and L = 5 s ..."
for L in 1000 5000; do
  $PY tools/run.py bounded late-$ID-L$L -p 2 --note "experiment 2, live demo" -- --uc 1,2 --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z \
    --lateness-ms $L --topic jitter5.chunks > logs/late-$ID-L$L.log 2>&1 & P+=($!)
done
for p in "${P[@]}"; do wait $p || { echo "a job failed, see logs/late-$ID-*.log"; exit 1; }; done
tail -qn1 logs/late-$ID-L*.log
docker exec seismic-namenode-1 bash -c "for t in triggers_avro candidates_avro station_health_avro; do mkdir -p /tmp/late-$ID/\$t; done; cd /tmp/late-$ID
  hdfs dfs -get '/seismic/bounded/triggers_avro/*/*/late-$ID-*' triggers_avro/ & hdfs dfs -get '/seismic/bounded/candidates_avro/*/*/late-$ID-*' candidates_avro/ &
  hdfs dfs -get '/seismic/bounded/station_health_avro/*/late-$ID-*' station_health_avro/ & wait" 2>&1 | grep -v SLF4J
docker cp -q seismic-namenode-1:/tmp/late-$ID $O && docker exec seismic-namenode-1 rm -r /tmp/late-$ID
$PY tools/run_stats.py $O late-$ID-L1000 late-$ID-L5000
