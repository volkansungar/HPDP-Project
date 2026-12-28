"""Trigger, candidate and late-chunk counts per run, and recovery time after a kill. usage: run_stats.py EXPORT RUN... [--kill MS]"""
import collections, glob, sys
import fastavro, pyarrow.parquet as pq
kill = int(sys.argv[sys.argv.index("--kill") + 1]) if "--kill" in sys.argv else None
args = sys.argv[1:sys.argv.index("--kill")] if kill else sys.argv[1:]


def rows(table, run):
    for f in glob.glob(f"{args[0]}/**/{table}/**/{run}-*.*", recursive=True):
        yield from (fastavro.reader(open(f, "rb")) if f.endswith(".avro") else pq.ParquetFile(f).read().to_pylist())


for run in args[1:]:
    h = collections.Counter(); wall = []
    for r in rows("station_health_avro", run):
        for k in ("chunks", "duplicates", "chunks_too_late", "gap_seconds"): h[k] += r[k]
    trig = [r for r in rows("triggers_avro", run)]
    c = collections.Counter(r["state"] for r in rows("candidates_avro", run))
    print(run, "ON triggers", sum(r["kind"] == "TRIGGER_ON" for r in trig), "| candidates", c["PRELIMINARY"], "confirmed", c["CONFIRMED"], "discarded", c["DISCARDED"], "|", dict(h))
    if kill:
        w = sorted([r["emitted_wall_ms"] for t in ("triggers_avro", "candidates_avro", "predictions_avro") for r in rows(t, run)])
        after = [x for x in w if x > kill]
        print("  last output before kill", max(x for x in w if x <= kill) - kill, "ms; first new output after kill", (after[0] - kill) / 1000, "s")
