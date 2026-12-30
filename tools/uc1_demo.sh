#!/usr/bin/env bash
# UC1 alone, about 20 seconds: station triggers for the half hour around the M7.1, from the topic of an earlier demo run.
# usage: tools/uc1_demo.sh [TOPIC]
cd "$(dirname "$0")/.."; RUN=uc1-$(date +%H%M%S); PY=.venv/bin/python; mkdir -p logs build-out
echo "UC1 only: STA/LTA triggers, 6 July 2019 03:10-03:40 UTC ..."
$PY tools/run.py bounded $RUN -p 4 --note "UC1 only, live demo" -- --uc 1 --start 2019-07-06T03:10:00Z --end 2019-07-06T03:40:00Z \
  --topic "${1:-demo-114759.chunks}" > logs/$RUN.log 2>&1 || { echo "the job failed, see logs/$RUN.log"; exit 1; }
tail -n1 logs/$RUN.log
docker exec seismic-namenode-1 bash -c "hdfs dfs -cat '/seismic/bounded/triggers_avro/*/*/$RUN-*' 2>/dev/null" > build-out/$RUN.parquet
$PY - build-out/$RUN.parquet <<'P'
import sys, collections, datetime as d, pyarrow.parquet as pq
rows = sorted(pq.ParquetFile(sys.argv[1]).read().to_pylist(), key=lambda r: (r["trigger_event_ms"], r["seed_id"]))
t = lambda r: d.datetime.fromtimestamp(r["trigger_event_ms"] / 1000, d.timezone.utc).strftime("%H:%M:%S.%f")[:-3]
print("First triggers after the M7.1 origin (03:19:53):")
for r in [r for r in rows if r["kind"] == "TRIGGER_ON" and t(r) >= "03:19:53"][:12]: print(f"  {t(r)}  {r['seed_id']}")
print(dict(collections.Counter(r["kind"] for r in rows)))
P
