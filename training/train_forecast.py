"""Trains forecast_m3_7d from the profiles and labels of a bounded UC3 run.

Fit: slots of 2000-2017 whose label was already decided by the end of 2017. Regularisation chosen on 2018.
2019 is only reported. usage: train_forecast.py EXPORT RUN_ID VERSION"""
import glob, json, os, sys
import numpy as np
import pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq
from sklearn.linear_model import LogisticRegression
export, run, version = sys.argv[1:4]
R = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
T = {"n_1d": "log1p", "n_7d": "log1p", "n_30d": "log1p", "n_m3_30d": "log1p", "max_mag_7d": "none",
     "hours_since_m3": "log1p", "rate_ratio_7d": "log1p", "fault_km": "log1p"}


def table(name):
    fs = glob.glob(f"{export}/bounded/{name}/**/{run}-*.parquet", recursive=True)
    return pa.concat_tables([pq.ParquetFile(f).read() for f in fs])


ms = lambda s: int(np.datetime64(s, "ms").astype(int))
prof, lab = table("region_profiles_pq"), table("forecast_labels")
cells = json.load(open(f"{R}/app/src/main/resources/models/cells_v1.json"))
ids = {c: i for i, c in enumerate(cells)}
key = lambda c, t: np.array([ids[x] for x in c.to_pylist()]) + 1000 * np.asarray(t, dtype=np.int64)
pk = key(prof["region_cell"], pc.cast(prof["slot_start"], pa.int64()).to_numpy())
lk = key(lab["region_cell"], lab["slot_event_ms"].to_numpy())
assert len(set(pk.tolist())) == len(pk) and len(set(lk.tolist())) == len(lk), "duplicate slots"
o = np.argsort(lk); pos = np.searchsorted(lk[o], pk); pos[pos == len(lk)] = 0
has = lk[o][pos] == pk                      # rows without a label are PENDING_LABEL and are left out
y = lab["label"].to_numpy()[o][pos][has]
t, cell = pk[has] // 1000, pk[has] % 1000
X = np.column_stack([np.log1p(prof[k].to_numpy()) if f == "log1p" else prof[k].to_numpy() for k, f in T.items()])[has].astype(float)
base = -np.expm1(-7 * np.array([c["m3_per_day"] for c in cells.values()]))[cell]
print(f"profiles {len(pk)}, labelled {has.sum()}, pending {(~has).sum()}")
tr = t + 14 * 86_400_000 <= ms("2018-01-01")
y18 = (t >= ms("2018-01-01")) & (t < ms("2019-01-01"))
y19 = (t >= ms("2019-01-01")) & (t < ms("2020-01-01"))
expected = 140 * 4 * ((ms("2020-01-15") - ms("2000-01-01")) // 86_400_000)
assert len(pk) == expected, f"incomplete export: {len(pk)} of {expected} profiles"
mu, sd = X[tr].mean(0), X[tr].std(0)
Z = (X - mu) / sd
brier = lambda p, m: float(np.mean((p[m] - y[m]) ** 2))
best = None
for C in (1e-4, 1e-2, 1.0):
    m = LogisticRegression(C=C, max_iter=300).fit(Z[tr], y[tr])
    p = m.predict_proba(Z)[:, 1]
    print(f"C={C}: Brier 2018 {brier(p, y18):.6f}")
    if best is None or brier(p, y18) < best[0]:
        best = (brier(p, y18), C, m, p)
_, C, m, p = best
for n, k in (("train", tr), ("2018", y18), ("2019", y19)):
    print(f"{n}: rows {k.sum()}, positives {y[k].mean():.4%}, Brier {brier(p, k):.6f}, base {brier(base, k):.6f}, skill {1 - brier(p, k) / brier(base, k):+.3f}")
out = {"model_name": "forecast_m3_7d", "model_version": version, "trained_from_run_id": run, "train": "2000-2017",
       "C": C, "intercept": float(m.intercept_[0]),
       "features": [{"name": k, "transform": f, "mean": float(mu[i]), "scale": float(sd[i]), "coef": float(m.coef_[0][i])}
                    for i, (k, f) in enumerate(T.items())]}
json.dump(out, open(f"{R}/app/src/main/resources/models/forecast_m3_7d_{version}.json", "w"), indent=1)
print({f["name"]: round(f["coef"], 3) for f in out["features"]})
