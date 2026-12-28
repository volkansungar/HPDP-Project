"""Fits eew_magnitude from the candidates of the bounded training run (same UC1 + UC2 code as live).

One row per event: its first PRELIMINARY candidate whose three triggers lie within 1 s of the official P picks.
Fit on 2010-2017, validated on 2018. usage: train_eew.py EXPORT RUN_ID VERSION [balanced]

balanced (v2): every half-magnitude bin gets the same total weight, so the few large events count, and the model
file carries sigma, the spread of the residuals on the training years."""
import collections, glob, json, os, sys
from datetime import datetime, timezone
import numpy as np
import pyarrow.parquet as pq
export, run, version = sys.argv[1:4]
R = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
F = ["mean_log10_pd", "mean_tauc", "mean_log_dist"]
slots = json.load(open(f"{R}/logs/training_slots.json"))
BASE = 946684800000
load = lambda t: [r for f in glob.glob(f"{export}/bounded/{t}/**/{run}-*.parquet", recursive=True) for r in pq.ParquetFile(f).read().to_pylist()]
feats, prelim = collections.defaultdict(list), collections.Counter()
for r in load("eew_features"):
    feats[(r["trigger_times_ms"][0] - BASE) // 300_000].append(r)
for r in load("candidates_avro"):
    if r["state"] == "PRELIMINARY":
        prelim[(r["first_trigger_event_ms"] - BASE) // 300_000] += 1
rows, why, wm, ws = [], collections.Counter(), collections.defaultdict(collections.Counter), collections.Counter()
for i, s in slots.items():
    i = int(i)
    good = None
    for r in sorted(feats[i], key=lambda r: r["trigger_times_ms"][0]):
        off = {st: t - (s["picks"][st] + s["shift_ms"]) for st, t in zip(r["stations"], r["trigger_times_ms"])}
        if all(abs(o) <= 1000 for o in off.values()):
            good = r
            break
    if good:
        rows.append((s["magnitude"], datetime.fromtimestamp(s["origin_ms"] / 1000, tz=timezone.utc).year, [good["features"][k] if isinstance(good["features"], dict) else dict(good["features"])[k] for k in F]))
        continue
    reason = ("fewer than 3 stations with a window" if len(s["picks"]) < 3 else "no PRELIMINARY candidate" if not prelim[i]
              else "3 s window incomplete" if not feats[i] else "a trigger is more than 1 s from its P pick")
    why[reason] += 1
    wm[f"M{int(s['magnitude'])}"][reason] += 1
    if feats[i]:
        for st, t in zip(feats[i][0]["stations"], feats[i][0]["trigger_times_ms"]):
            ws[st] += abs(t - s["picks"][st] - s["shift_ms"]) > 1000
M, Y, X = np.array([r[0] for r in rows]), np.array([r[1] for r in rows]), np.array([r[2] for r in rows])
tr, va = Y <= 2017, Y == 2018
A = np.column_stack([np.ones(len(X)), X])
weight = np.ones(len(M))
if "balanced" in sys.argv:
    b = np.floor(M * 2)
    weight = np.array([1 / np.sum(b[tr] == x) if np.any(b[tr] == x) else 0 for x in b])
q = np.sqrt(weight)[:, None]
w, *_ = np.linalg.lstsq((A * q)[tr], (M * q[:, 0])[tr], rcond=None)
p = A @ w
mae = lambda k: float(np.mean(np.abs(p[k] - M[k])))
rep = {"events": len(slots), "used": len(rows), "train_rows": int(tr.sum()), "validation_rows": int(va.sum()),
       "mae_train": mae(tr), "mae_2018": mae(va), "mae_2018_always_mean": float(np.mean(np.abs(M[tr].mean() - M[va]))),
       "excluded": dict(why), "excluded_by_magnitude": {k: dict(v) for k, v in wm.items()}, "off_pick_triggers_by_station": dict(ws.most_common(10)),
       "large_M4": {"n": int((M >= 4).sum()), "mean_error": float((p - M)[M >= 4].mean()) if (M >= 4).any() else None}}
json.dump({"model_name": "eew_magnitude", "model_version": version, "trained_from_run_id": run, "train": "2010-2017",
           "alert_threshold": 4.0, **({"sigma": float(np.std((p - M)[tr]))} if "balanced" in sys.argv else {}), "intercept": float(w[0]), "coef": dict(zip(F, map(float, w[1:])))},
          open(f"{R}/app/src/main/resources/models/eew_magnitude_{version}.json", "w"), indent=1)
json.dump(rep, open(f"{R}/results/eew-training-{version}.json", "w"), indent=1)
print(json.dumps(rep, indent=1)); print(dict(zip(["intercept"] + F, w.round(3))))
