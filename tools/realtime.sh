#!/usr/bin/env bash
# The two --speed 1 latency windows at the same time, each scored with L = 1 s and L = 5 s (four live jobs, one slot each).
# Takes one hour. usage: tools/realtime.sh TAG
cd "$(dirname "$0")/.."; TAG=$1; PY=.venv/bin/python
Z=$(( ($(date +%s) + 150) * 1000 ))
one() {   # name start end
  local t=rt.$1.$TAG off=$(( Z - $(date -u -d "$2" +%s) * 1000 ))
  docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $t --partitions 12 --config retention.ms=-1 | tail -1
  for L in 1000 5000; do
    $PY tools/run.py live $TAG-$1-L$L -p 1 --speed 1 --replay-offset $off --live-until $3 --timeout 4500 --note "speed 1 window $1" \
      -- --uc 1,2,4 --topic $t --lateness-ms $L --eew-models v1 &
  done
  (cd logs; ../$PY ../tools/replay_to.py $t --stations all --start $2 --end $3 --speed 1 --wall-zero $Z > rt-$1.log 2>&1; ../$PY ../tools/close_topic.py $t $3) &
}
one m64 2019-07-04T17:00:00Z 2019-07-04T18:00:00Z
one m71 2019-07-06T02:45:00Z 2019-07-06T03:45:00Z
wait; echo REALTIME DONE
