#!/usr/bin/env bash
# Experiment 4: tools/fault_test.sh TOPIC RUN_ID. Replays the M7.1 hour at 60x for all stations into a live job, kills the
# Flink worker about 40 s in (just after the M7.1), restarts it, then runs the same topic bounded without a failure.
cd "$(dirname "$0")/.."; T=$1; R=$2; PY=.venv/bin/python
W="2019-07-06T02:45:00Z 2019-07-06T03:45:00Z"; set -- $W
A="--uc 1,2,3,4 --topic $T --forecast-models v1 --warmup-until 2019-07-04T00:00:00Z --eew-models v1"
docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $T --partitions 12 --config retention.ms=-1 | tail -1
Z=$(( $(date +%s%3N) + 22000 ))
$PY tools/run.py live $R-live -p 4 --speed 60 --note "experiment 4, worker killed" --timeout 900 -- $A & L=$!
(cd logs; ../$PY ../tools/replay_to.py $T --stations all --start $1 --end $2 --speed 60 --wall-zero $Z > fault.log 2>&1; ../$PY ../tools/close_topic.py $T $2) & P=$!
sleep $(( (Z + 40000 - $(date +%s%3N)) / 1000 ))
docker kill seismic-taskmanager-1 > /dev/null; K=$(date +%s%3N); echo "killed at $K, event time $(date -u -d @$(( 1562381100 + (K - Z) * 60 / 1000 )) +%T)"
docker start seismic-taskmanager-1 > /dev/null
wait $P $L
$PY tools/run.py bounded $R-bounded -p 4 --note "experiment 4, uninterrupted reference" -- $A
echo "$K" > logs/$R.kill
