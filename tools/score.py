"""The course scorer with the same rules but faster candidate lookup (bisect instead of full scans).

Same arguments and output as scorer.py. The two quadratic loops are replaced; --verify also runs the
original loops and fails if any result differs. load() keeps only the rows of the requested run while
reading: the original first builds a dict for every row of every run, which needed over 7 GB. Each output
file is written by one job, so a file whose first row belongs to another run is skipped."""
import bisect
import glob
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "course-assets-v1", "scorer"))
import scorer as s  # noqa: E402

VERIFY = "--verify" in sys.argv
if VERIFY:
    sys.argv.remove("--verify")
slow_matches, slow_uc1 = s.official_matches, s.uc1


def load(export, table, run_id):
    import fastavro
    import pyarrow.parquet as papq
    base = os.path.join(export, "**", table, "**")
    rows = []

    def keep(parts, records):
        """Adds the rows of this run; returns False if the first row belongs to another run."""
        for i, r in enumerate(records):
            if run_id is None or r.get("run_id", parts.get("run_id")) == run_id:
                rows.append({**parts, **r})
            elif i == 0:
                return False
        return True

    for f in glob.glob(os.path.join(base, "*.avro"), recursive=True):
        with open(f, "rb") as fh:
            keep(s._parts(f), fastavro.reader(fh))
    for f in glob.glob(os.path.join(base, "*.parquet"), recursive=True):
        with papq.ParquetFile(f) as pf:
            for batch in pf.iter_batches(2_000):
                if not keep(s._parts(f), batch.to_pylist()):
                    break
    return rows


def official_matches(cands, catalog, sta):
    evs = sorted(catalog.values(), key=lambda e: e["origin_ms"])
    origins = [e["origin_ms"] for e in evs]
    pairs = []
    for c in cands.values():
        if c["state"] == "DISCARDED" or not c["stations"]:
            continue
        p = sta.get(c["stations"][0])
        if not p:
            continue
        t = c["first_trigger_event_ms"]
        for e in evs[bisect.bisect_left(origins, t - 30_000):bisect.bisect_right(origins, t)]:
            d = s.distance_km(p[0], p[1], e["lat"], e["lon"])
            if d <= 150:
                pairs.append(((t - e["origin_ms"]) / 30_000 + d / 150, e["event_id"], c["candidate_id"]))
    pairs.sort()
    ue, uc, m = set(), set(), {}
    for _, e, c in pairs:
        if e not in ue and c not in uc:
            ue.add(e); uc.add(c); m[c] = e
    if VERIFY:
        assert m == slow_matches(cands, catalog, sta), "official_matches differs"
        print("verified: official_matches identical to scorer.py", file=sys.stderr)
    return m


def uc1(export, assets, run, t0, t1):
    trig = [r for r in s.load(export, "triggers_avro", run) if r["kind"] == "TRIGGER_ON" and t0 <= r["trigger_event_ms"] < t1]
    have = {(r["seed_id"], r["date"]) for r in s.read_csv(os.path.join(assets, "manifest.csv")) if r["status"] != "missing"}
    day = lambda ms: s.datetime.fromtimestamp(ms / 1000, tz=s.timezone.utc).date().isoformat()  # noqa: E731
    seeds = {t["seed_id"] for t in trig}
    picks = {}
    for r in s.read_csv(os.path.join(assets, "picks_2019-07-04_17.csv")):
        if r["phase"] == "P" and r["seed_id"].endswith("HHZ") and t0 <= int(r["pick_ms"]) < t1:
            if (r["seed_id"], day(int(r["pick_ms"]))) in have and (r["seed_id"] in seeds or not seeds):
                picks.setdefault(r["seed_id"], []).append(int(r["pick_ms"]))
    n = sum(map(len, picks.values()))
    by, matched, delays = {}, 0, []
    for t in trig:
        by.setdefault(t["seed_id"], []).append(t["trigger_event_ms"])
    for seed, ts in by.items():
        pk = sorted(picks.get(seed, []))
        pairs = sorted((abs(t - p), t, p) for t in sorted(ts)
                       for p in pk[bisect.bisect_left(pk, t - 2000):bisect.bisect_right(pk, t + 2000)])
        ut, up = set(), set()
        for _, t, p in pairs:
            if t not in ut and p not in up:
                ut.add(t); up.add(p); matched += 1; delays.append(t - p)
    out = {"triggers": len(trig), "picks": n, "matched": matched,
           "precision": matched / len(trig) if trig else None, "recall": matched / n if n else None,
           "trigger_minus_pick_ms": {"median": s.pct(delays, 0.5), "p95": s.pct(delays, 0.95)}}
    if VERIFY:
        assert out == slow_uc1(export, assets, run, t0, t1), "uc1 differs"
        print("verified: uc1 identical to scorer.py", file=sys.stderr)
    return out


s.load, s.official_matches, s.uc1 = load, official_matches, uc1
s.main()
