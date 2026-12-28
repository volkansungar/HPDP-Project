#!/usr/bin/env bash
# Copies /seismic from HDFS to build-out/export for the scorer and compare_runs.py.
set -e
cd "$(dirname "$0")/.."
docker exec seismic-namenode-1 bash -c 'rm -rf /tmp/export && hdfs dfs -get /seismic /tmp/export' 2>&1 | grep -v WARN || true
rm -rf build-out/export; mkdir -p build-out
docker cp -q seismic-namenode-1:/tmp/export build-out/export
