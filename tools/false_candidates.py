"""Where do candidates without a catalog match come from? Counts per day, and how many have a catalog event close by.

usage: false_candidates.py EXPORT RUN_ID"""
import bisect, collections, datetime as D, glob, os, sys
import fastavro
R = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, f"{R}/course-assets-v1/scorer")
import scorer as s
cat, sta = s.final_catalog(f"{R}/course-assets-v1/data"), s.stations(f"{R}/course-assets-v1/data")
ORDER = ["PRELIMINARY", "CONFIRMED", "DISCARDED", "PENDING_VALIDATION", "UNMATCHED", "MATCHED", "REVISED"]
last = {}
for f in glob.glob(f"{sys.argv[1]}/live/candidates_avro/**/{sys.argv[2]}-*.avro", recursive=True):
    for r in fastavro.reader(open(f, "rb")):
        k = (r["state_event_ms"], ORDER.index(r["state"]))
        if r["candidate_id"] not in last or k > last[r["candidate_id"]][0]: last[r["candidate_id"]] = (k, r)
ev = sorted(cat.values(), key=lambda e: e["origin_ms"]); o = [e["origin_ms"] for e in ev]
taken = {r["catalog_event_id"] for _, r in last.values() if r["catalog_event_id"]}
day = collections.defaultdict(collections.Counter)
quake = 1562261629000   # M6.4 origin
for _, r in last.values():
    t = r["first_trigger_event_ms"]; d = D.datetime.fromtimestamp(t / 1000, D.timezone.utc).strftime("%m-%d")
    if d == "07-04": d += " before M6.4" if t < quake else " after M6.4"
    c = day[d]
    if r["state"] == "DISCARDED": c["discarded"] += 1; continue
    if r["catalog_event_id"]: c["matched"] += 1; continue
    p = sta[r["stations"][0]]
    near = [e for e in ev[bisect.bisect_left(o, t - 30_000):bisect.bisect_right(o, t)] if s.distance_km(*p[:2], e["lat"], e["lon"]) <= 150]
    c["unmatched, second candidate of a matched event" if any(e["event_id"] in taken for e in near) else "unmatched, no event nearby"] += 1
tot = collections.Counter()
for d in sorted(day): print(d, dict(day[d])); tot += day[d]
print("total", dict(tot))
