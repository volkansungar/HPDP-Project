"""Compares the logical results of two runs in an export folder, ignoring wall-clock fields.

usage: compare_runs.py EXPORT RUN_A RUN_B"""
import sys, glob, os
import fastavro
import pyarrow.parquet as pq

KEYS = {"triggers_avro": "trigger_id", "station_health_avro": None}


def load(root, table, run):
    rows = {}
    n = 0
    for f in glob.glob(f"{root}/**/{table}/**/*.*", recursive=True):
        if f.endswith(".avro"):
            rs = list(fastavro.reader(open(f, "rb")))
        elif f.endswith(".parquet"):
            rs = pq.ParquetFile(f).read().to_pylist()
        else:
            continue
        for r in rs:
            if r["run_id"] != run:
                continue
            n += 1
            k = r[KEYS[table]] if KEYS[table] else (r["seed_id"], r["minute_event_ms"])
            rows[k] = {a: b for a, b in r.items() if a != "run_id" and "_wall_" not in a and not a.endswith("_ts")}
    return rows, n


root, a, b = sys.argv[1:]
bad = 0
for t in KEYS:
    (x, nx), (y, ny) = load(root, t, a), load(root, t, b)
    diff = [k for k in x.keys() & y.keys() if x[k] != y[k]]
    bad += bool(diff or x.keys() ^ y.keys() or nx != len(x) or ny != len(y) or not x)
    print(f"{t}: {a} rows={nx} keys={len(x)} | {b} rows={ny} keys={len(y)} | only_a={len(x.keys() - y.keys())} "
          f"only_b={len(y.keys() - x.keys())} different={len(diff)}")
    for k in sorted(x.keys() ^ y.keys(), key=str)[:8]:
        print("   only in", a if k in x else b, x.get(k) or y.get(k))
    for k in diff[:3]:
        print("   ", x[k], "\n   ", y[k])
print("IDENTICAL" if not bad else "DIFFERENCES FOUND")
