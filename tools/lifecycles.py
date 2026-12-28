"""Prints how often each candidate lifecycle occurs. usage: lifecycles.py EXPORT RUN_ID"""
import collections, glob, sys
import fastavro
import pyarrow.parquet as pq
ORDER = ["PRELIMINARY", "CONFIRMED", "DISCARDED", "PENDING_VALIDATION", "UNMATCHED", "MATCHED", "REVISED"]
rows = []
for f in glob.glob(f"{sys.argv[1]}/**/candidates_avro/**/*.*", recursive=True):
    if f.endswith((".avro", ".parquet")):
        rows += list(fastavro.reader(open(f, "rb"))) if f.endswith(".avro") else pq.ParquetFile(f).read().to_pylist()
rows = [r for r in rows if r["run_id"] == sys.argv[2]]
h = collections.defaultdict(list)
for r in rows:
    h[r["candidate_id"]].append(r)
print("rows by state:", dict(collections.Counter(r["state"] for r in rows)), "candidates:", len(h))
paths = collections.Counter(" > ".join(r["state"] for r in sorted(v, key=lambda r: (r["state_event_ms"], ORDER.index(r["state"])))) for v in h.values())
for p, n in paths.most_common(12):
    print(f"{n:6d}  {p}")
