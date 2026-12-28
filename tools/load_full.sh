#!/usr/bin/env bash
# Loads the canonical 14 days (all stations, no jitter) once. Refuses to append to an existing topic.
set -e
cd "$(dirname "$0")/../logs"
if docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep -qx seis.waveform.chunks; then
  echo "seis.waveform.chunks already exists; not loading twice"; exit 1
fi
P=../.venv/bin/python
$P ../tools/replay_to.py seis.waveform.chunks --stations all --start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z --speed max
$P ../tools/close_topic.py seis.waveform.chunks 2019-07-18T00:00:00Z
echo FULL LOAD DONE
