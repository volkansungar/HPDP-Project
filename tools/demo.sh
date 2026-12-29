#!/usr/bin/env bash
# Live demo, about two minutes: replays 30 minutes around the M7.1 at 30x into a fresh topic, shows triggers, candidates
# and alerts arriving on Kafka, then queries the same rows in Hive. usage: tools/demo.sh [NAME]
cd "$(dirname "$0")/.."; RUN=demo-${1:-$(date +%H%M%S)}; T=$RUN.chunks; PY=.venv/bin/python; mkdir -p logs
A=2019-07-06T03:10:00Z; B=2019-07-06T03:40:00Z
K="docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --config retention.ms=-1"
$K --topic $T --partitions 12 > /dev/null 2>&1
for t in triggers candidates predictions; do $K --topic seis.$t --partitions 3 > /dev/null 2>&1; done
$PY tools/run.py live $RUN -p 2 --speed 30 --live-until $B --timeout 600 --note "live demo" -- --uc 1,2,4 --topic $T --eew-models v1 --publish true > logs/$RUN.log 2>&1 & R=$!
(cd logs; ../$PY ../tools/replay_to.py $T --stations all --start $A --end $B --speed 30 --wall-zero $(( $(date +%s%3N) + 20000 )) > $RUN-replay.log 2>&1; ../$PY ../tools/close_topic.py $T $B) &
$PY tools/watch.py $RUN 15
wait $R; tail -1 logs/$RUN.log
sed "s/RUN_ID/$RUN/g" report/hive/demo.hql | infra/hive.sh
