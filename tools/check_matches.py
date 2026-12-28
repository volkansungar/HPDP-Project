"""Compares our last state per candidate (by event time) with the scorer's official greedy matches.

usage: check_matches.py EXPORT RUN_ID START END"""
import collections, os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "course-assets-v1", "scorer"))
import scorer as s
sys.argv, args = [sys.argv[0]], sys.argv[1:]
_main, s.main = s.main, lambda: None
import score  # noqa: E402  (installs the fast matcher)
export, run, a, b = args
t0, t1 = s.ms(a), s.ms(b)
A = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "course-assets-v1", "data")
cat, sta = s.final_catalog(A), s.stations(A)
ORDER = ["PRELIMINARY", "CONFIRMED", "DISCARDED", "PENDING_VALIDATION", "UNMATCHED", "MATCHED", "REVISED"]
rows = [r for r in s.load(export, "candidates_avro", run) if t0 <= r["first_trigger_event_ms"] < t1]
last = {}
for r in sorted(rows, key=lambda r: (r["state_event_ms"], ORDER.index(r["state"]))):
    last[r["candidate_id"]] = r
official = score.official_matches(last, cat, sta)
ours = {k: r["catalog_event_id"] for k, r in last.items() if r["catalog_event_id"]}
print("official", len(official), "ours", len(ours), "different", len(set(official.items()) ^ set(ours.items())))
ranked = s.final_candidates(export, run, t0, t1)
bad = [k for k in official if ranked[k].get("catalog_event_id") != official[k]]
print("disagreements as the scorer sees them:", len(bad))
print(collections.Counter((last[k]["state"], ranked[k]["state"], last[k]["catalog_event_id"] == official[k]) for k in bad))
for k in bad[:3]:
    print(k, official[k], [(r["state"], r["catalog_event_id"], r["catalog_version"], r["state_event_ms"]) for r in sorted((r for r in rows if r["candidate_id"] == k), key=lambda r: r["state_event_ms"])][2:])
