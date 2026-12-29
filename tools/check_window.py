"""The run that starts on 2019-06-04 must give the same live slots as the run that has read all history since 2000.

prediction_sigma was added later and is always NULL for forecasts, so it is left out.
usage: check_window.py EXPORT WINDOW_RUN HISTORY_RUN"""
import glob, sys
import pyarrow as pa, pyarrow.parquet as pq, pyarrow.compute as pc
from datetime import datetime
root, w, h = sys.argv[1:]
bad = 0
for table, key, t in (("region_profiles_pq", "region_cell", "slot_start"), ("predictions_avro", "entity_id", "event_ts"), ("forecast_labels", "region_cell", "slot_event_ts")):
    def load(run):
        d = pa.concat_tables([pq.ParquetFile(f).read() for f in glob.glob(f"{root}/bounded/{table}/**/{run}-*.parquet", recursive=True)])
        d = d.filter(pc.greater_equal(d[t], pa.scalar(datetime.fromisoformat("2019-07-04T00:00:00+00:00"), d[t].type)))
        if table == "predictions_avro":   # UC4 rows of the same run have candidate ids, not cells
            d = d.filter(pc.match_substring_regex(d[key], r"^\d+\.\d_-"))
        return {(r[key], r[t]): {k: v for k, v in r.items() if k not in ("run_id", "is_warmup", "prediction_sigma") and "_wall_" not in k} for r in d.to_pylist()}, d.num_rows
    (a, na), (b, nb) = load(w), load(h)
    diff = [k for k in a.keys() & b.keys() if a[k] != b[k]]
    print(table, "rows", na, nb, "keys", len(a), len(b), "missing", len(a.keys() ^ b.keys()), "different", len(diff))
    for k in diff[:3]: print("  ", a[k], "\n  ", b[k])
    bad += bool(diff or a.keys() ^ b.keys() or na != len(a) or nb != len(b))
print("IDENTICAL" if not bad else "DIFFERENCES FOUND")
