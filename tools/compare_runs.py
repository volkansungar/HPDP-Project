"""Compares the logical results of two runs in an export folder, ignoring wall-clock fields.

usage: compare_runs.py EXPORT RUN_A RUN_B [TABLES]"""
import sys, glob, os
import fastavro
import pyarrow.parquet as pq

KEYS = {
    "triggers_avro": lambda r: r["trigger_id"],
    "station_health_avro": lambda r: (r["seed_id"], r["minute_event_ms"]),
    # the whole lifecycle, not only the final state
    "candidates_avro": lambda r: (r["candidate_id"], r["state"], r["state_event_ms"], r["catalog_event_id"], r["catalog_version"]),
    "region_profiles_pq": lambda r: (r["region_cell"], r["slot_start"]),
    "forecast_labels": lambda r: (r["region_cell"], r["slot_event_ms"]),
    "predictions_avro": lambda r: (r["entity_id"], r["event_ms"], r["model_name"], r["model_version"]),
}


def load(root, table, run):
    rows = {}
    n = 0
    for f in glob.glob(f"{root}/**/{table}/**/{run}-*.*", recursive=True):
        if f.endswith(".avro"):
            rs = list(fastavro.reader(open(f, "rb")))
        elif f.endswith(".parquet"):
            rs = pq.ParquetFile(f).read().to_pylist()
        else:
            continue
        part = dict(x.split("=", 1) for x in f.split(os.sep) if "=" in x)
        for r in rs:
            r = {**part, **r}
            if isinstance(r.get("features"), list):
                r["features"] = dict(r["features"])   # Parquet maps come back as pairs
            r.pop("dt", None)   # history runs partition by month
            if r["run_id"] != run:
                continue
            n += 1
            k = KEYS[table](r)
            rows[k] = {a: b for a, b in r.items() if a != "run_id" and "_wall_" not in a and not a.endswith("_ts")}
    return rows, n


root, a, b = sys.argv[1:4]
if len(sys.argv) > 4:   # optional comma list of tables
    KEYS = {k: KEYS[k] for k in sys.argv[4].split(",")}
bad = 0
for t in KEYS:
    (x, nx), (y, ny) = load(root, t, a), load(root, t, b)
    diff = [k for k in x.keys() & y.keys() if x[k] != y[k]]
    bad += bool(diff or x.keys() ^ y.keys() or nx != len(x) or ny != len(y) or not x)
    print(f"{t}: {a} rows={nx} keys={len(x)} | {b} rows={ny} keys={len(y)} | only_a={len(x.keys() - y.keys())} "
          f"only_b={len(y.keys() - x.keys())} different={len(diff)}")
    for k in sorted(x.keys() ^ y.keys(), key=str)[:3]:
        print("   only in", a if k in x else b, str(x.get(k) or y.get(k))[:200])
    for k in diff[:3]:
        print("   ", x[k], "\n   ", y[k])
print("IDENTICAL" if not bad else "DIFFERENCES FOUND")
