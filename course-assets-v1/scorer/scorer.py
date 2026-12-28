"""Seismic Pulse course scorer.

Reads the six contract tables exported from HDFS (hdfs dfs -get /seismic ./export)
and computes the official metrics for one run_id. It judges results, not methods:
association, matching and models are the group's own; the scorer applies the
reference rules of the project document to the contract tables only.

usage: python scorer.py --export ./export --assets ../data --run-id RUN [--uc 1,2,3,4]
       [--start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z]
Output: JSON on stdout (paste it into your report) and a short text summary on stderr.
"""
import argparse
import csv
import glob
import json
import math
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "seismohelpers", "python"))
from seismohelpers import distance_km  # noqa: E402

DAY = 86_400_000
VERSIONS = {}  # (event_id, version) -> available_ms
STATE_RANK = {"PRELIMINARY": 0, "CONFIRMED": 1, "PENDING_VALIDATION": 2, "UNMATCHED": 3, "MATCHED": 4, "REVISED": 5,
              "DISCARDED": 6}
S_WAVE_KMS = 3.5


def ms(s):
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


# ------------------------------------------------------------------ loading
def _parts(path):
    out = {}
    for seg in path.split(os.sep):
        if "=" in seg:
            k, v = seg.split("=", 1)
            out[k] = v
    return out


def load(export, table, run_id):
    rows = []
    base = os.path.join(export, "**", table, "**")
    for f in glob.glob(os.path.join(base, "*.avro"), recursive=True):
        import fastavro
        with open(f, "rb") as fh:
            for r in fastavro.reader(fh):
                rows.append({**_parts(f), **r})
    pq = [f for f in glob.glob(os.path.join(base, "*.parquet"), recursive=True)]
    if pq:
        import pyarrow.parquet as papq
        for f in pq:
            for r in papq.read_table(f).to_pylist():
                rows.append({**_parts(f), **r})
    return [r for r in rows if run_id is None or r.get("run_id") == run_id]


def read_csv(path):
    with open(path) as f:
        return list(csv.DictReader(f))


def final_catalog(assets, until_ms=None):
    """Latest version of every event published up to until_ms (default: all)."""
    ev = {}
    VERSIONS.clear()
    for r in read_csv(os.path.join(assets, "catalog_feed.csv")):
        if r["is_slot_tick"] == "true":
            continue
        t = ms(r["available_at"])
        if until_ms is not None and t > until_ms:
            continue
        k = r["event_id"]
        VERSIONS[(k, int(r["version"]))] = t
        if k not in ev or int(r["version"]) >= ev[k]["version"]:
            ev[k] = {"event_id": k, "version": int(r["version"]), "available_ms": t, "origin_ms": ms(r["origin_time"]),
                     "lat": float(r["lat"]), "lon": float(r["lon"]), "depth_km": float(r["depth_km"]),
                     "magnitude": float(r["magnitude"])}
    return ev


def stations(assets):
    return {r["seed_id"]: (float(r["lat"]), float(r["lon"])) for r in read_csv(os.path.join(assets, "stations.csv"))}


def pct(xs, q):
    xs = sorted(xs)
    if not xs:
        return None
    k = (len(xs) - 1) * q
    lo, hi = math.floor(k), math.ceil(k)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


# ------------------------------------------------------------------ UC1
def uc1(export, assets, run, t0, t1):
    trig = [r for r in load(export, "triggers_avro", run) if r["kind"] == "TRIGGER_ON" and t0 <= r["trigger_event_ms"] < t1]
    have = {(r["seed_id"], r["date"]) for r in read_csv(os.path.join(assets, "manifest.csv")) if r["status"] != "missing"}
    picks = [r for r in read_csv(os.path.join(assets, "picks_2019-07-04_17.csv"))
             if r["phase"] == "P" and r["seed_id"].endswith("HHZ") and t0 <= int(r["pick_ms"]) < t1]
    picks = [p for p in picks if (p["seed_id"], datetime.fromtimestamp(int(p["pick_ms"]) / 1000, tz=timezone.utc).date().isoformat()) in have]
    seeds = {t["seed_id"] for t in trig}
    picks = [p for p in picks if p["seed_id"] in seeds] if seeds else picks
    out = {"triggers": len(trig), "picks": len(picks)}
    matched, delays = 0, []
    by = {}
    for t in trig:
        by.setdefault(t["seed_id"], []).append(t["trigger_event_ms"])
    for seed, ts in by.items():
        ts.sort()
        pk = sorted(int(p["pick_ms"]) for p in picks if p["seed_id"] == seed)
        pairs = sorted((abs(t - p), t, p) for t in ts for p in pk if abs(t - p) <= 2000)  # ties -> earlier trigger
        ut, up = set(), set()
        for d, t, p in pairs:
            if t not in ut and p not in up:
                ut.add(t); up.add(p); matched += 1; delays.append(t - p)
    out.update({"matched": matched, "precision": matched / len(trig) if trig else None,
                "recall": matched / len(picks) if picks else None,
                "trigger_minus_pick_ms": {"median": pct(delays, 0.5), "p95": pct(delays, 0.95)}})
    return out


# ------------------------------------------------------------------ UC2
def final_candidates(export, run, t0, t1):
    best = {}
    for r in load(export, "candidates_avro", run):
        if not (t0 <= r["first_trigger_event_ms"] < t1):
            continue
        k = r["candidate_id"]
        rank = (STATE_RANK.get(r["state"], -1), r.get("catalog_version") or 0)
        if k not in best or rank > best[k][0]:
            best[k] = (rank, r)
    return {k: v[1] for k, v in best.items()}


def official_matches(cands, catalog, sta):
    pairs = []
    evs = sorted(catalog.values(), key=lambda e: e["origin_ms"])
    for c in cands.values():
        if c["state"] == "DISCARDED" or not c["stations"]:
            continue
        s = sta.get(c["stations"][0])
        if not s:
            continue
        t = c["first_trigger_event_ms"]
        for e in evs:
            if e["origin_ms"] > t:
                break
            dt = t - e["origin_ms"]
            if dt <= 30_000:
                d = distance_km(s[0], s[1], e["lat"], e["lon"])
                if d <= 150:
                    pairs.append((dt / 30_000 + d / 150, e["event_id"], c["candidate_id"]))
    pairs.sort()
    ue, uc, m = set(), set(), {}
    for score, e, c in pairs:
        if e not in ue and c not in uc:
            ue.add(e); uc.add(c); m[c] = e
    return m


def uc2(export, assets, run, t0, t1, catalog, sta):
    cands = final_candidates(export, run, t0, t1)
    live = {k: c for k, c in cands.items() if c["state"] != "DISCARDED"}
    m = official_matches(cands, catalog, sta)
    days = (t1 - t0) / DAY
    agree = sum(1 for k, e in m.items() if cands[k].get("catalog_event_id") == e)
    ttm = []
    for k, e in m.items():
        c = cands[k]
        if c.get("catalog_event_id") == e:
            avail = VERSIONS.get((e, c.get("catalog_version") or 0), catalog[e]["available_ms"])
            ttm.append((avail - c["first_trigger_event_ms"]) / 1000)
    near = [e for e in catalog.values() if t0 <= e["origin_ms"] < t1 and e["magnitude"] >= 2.5
            and distance_km(35.770, -117.599, e["lat"], e["lon"]) <= 100]
    return {"candidates": len(cands), "discarded_share": (len(cands) - len(live)) / len(cands) if cands else None,
            "matched_rate": len(m) / len(live) if live else None, "false_candidates_per_day": (len(live) - len(m)) / days,
            "catalog_recall_m2_5_within_100km": sum(1 for e in near if e["event_id"] in set(m.values())) / len(near) if near else None,
            "group_matches_agreeing_with_official": agree / len(m) if m else None,
            "time_to_match_s": {"median": pct(ttm, 0.5), "p95": pct(ttm, 0.95)}}, cands, m


# ------------------------------------------------------------------ UC3
def cell_id(lat, lon):
    """Same grid as regions.geojson: 0.5 deg cells over 32-37N, 121-114W, id = south-west corner '35.5_-118.0'."""
    if not (32.0 <= lat < 37.0 and -121.0 <= lon < -114.0):
        return None
    return f"{32.0 + int((lat - 32.0) // 0.5) * 0.5:.1f}_{-121.0 + int((lon + 121.0) // 0.5) * 0.5:.1f}"


def labels(catalog, feed_end_ms):
    """label(cell, t) = 1 if an event of final M >= 3 with origin in (t, t+7d]; mature if t + 14 d <= feed end."""
    by_cell = {}
    for e in catalog.values():
        if e["magnitude"] >= 3.0:
            c = cell_id(e["lat"], e["lon"])
            if c:
                by_cell.setdefault(c, []).append(e["origin_ms"])
    return by_cell


def uc3(export, assets, run, catalog):
    feed_end = ms("2020-01-15T00:00:00Z")
    by_cell = labels(catalog, feed_end)
    preds = [r for r in load(export, "predictions_avro", run) if r.get("model_name") == "forecast_m3_7d" and not r["is_warmup"]]
    out = {}
    for mv in sorted({r.get("model_version", "?") for r in preds}):
        for year in (2018, 2019):
            rows = [r for r in preds if r.get("model_version", "?") == mv
                    and datetime.fromtimestamp(r["event_ms"] / 1000, tz=timezone.utc).year == year]
            b = bb = n = pending = 0
            bins = [[0, 0.0, 0] for _ in range(10)]
            for r in rows:
                t = r["event_ms"]
                if t + 14 * DAY > feed_end:
                    pending += 1
                    continue
                y = 1 if any(t < o <= t + 7 * DAY for o in by_cell.get(r["entity_id"], [])) else 0
                p = r["prediction"]
                b += (p - y) ** 2
                if r.get("baseline") is not None:
                    bb += (r["baseline"] - y) ** 2
                n += 1
                k = min(9, int(p * 10))
                bins[k][0] += 1; bins[k][1] += p; bins[k][2] += y
            if n:
                out[f"{mv}/{year}"] = {"n": n, "pending_label": pending, "brier": b / n, "brier_base_rate": bb / n,
                                       "brier_skill": 1 - b / bb if bb else None,
                                       "calibration": [{"bin": f"{i / 10:.1f}-{(i + 1) / 10:.1f}", "n": c,
                                                        "mean_forecast": s / c if c else None, "observed": o / c if c else None}
                                                       for i, (c, s, o) in enumerate(bins)]}
    return out


# ------------------------------------------------------------------ UC4
def uc4(export, assets, run, t0, t1, catalog, cands, matches):
    preds = [r for r in load(export, "predictions_avro", run) if r.get("model_name") == "eew_magnitude" and t0 <= r["event_ms"] < t1]
    runs = load(export, "experiment_runs", run)
    offset = runs[0].get("replay_offset_ms") if runs else None
    speed = str(runs[0].get("replay_speed")) if runs else None
    cities = read_csv(os.path.join(assets, "cities.csv"))
    out = {}
    for mv in sorted({r.get("model_version", "?") for r in preds}):
        rows = [r for r in preds if r.get("model_version", "?") == mv]
        err, hits, fa = [], set(), 0
        for r in rows:
            e = matches.get(r["entity_id"])
            if e:
                err.append(abs(r["prediction"] - catalog[e]["magnitude"]))
            if r.get("alerted"):
                if e and catalog[e]["magnitude"] >= 4.0 and cands.get(r["entity_id"], {}).get("state") != "DISCARDED":
                    hits.add(e)
                else:
                    fa += 1
        big = [e for e in catalog.values() if t0 <= e["origin_ms"] < t1 and e["magnitude"] >= 4.0
               and distance_km(35.770, -117.599, e["lat"], e["lon"]) <= 100]
        sc = [r["emitted_wall_ms"] - r["ready_wall_ms"] for r in rows if r.get("ready_wall_ms")]
        e2e = [r["emitted_wall_ms"] - r["third_chunk_arrival_wall_ms"] for r in rows if r.get("third_chunk_arrival_wall_ms")]
        res = {"predictions": len(rows), "mae_magnitude": sum(err) / len(err) if err else None,
               "hits": len(hits), "misses": sum(1 for e in big if e["event_id"] not in hits), "false_alarms": fa,
               "scoring_latency_ms": {"median": pct(sc, 0.5), "p95": pct(sc, 0.95)},
               "end_to_end_latency_ms": {"median": pct(e2e, 0.5), "p95": pct(e2e, 0.95)}}
        if offset is not None and speed in ("1", "1.0"):
            lead = {}
            for r in rows:
                e = matches.get(r["entity_id"])
                if not (r.get("alerted") and e and catalog[e]["magnitude"] >= 6.0):
                    continue
                ev = catalog[e]
                alert_event = r["emitted_wall_ms"] - offset
                for c in cities:
                    d = math.hypot(distance_km(ev["lat"], ev["lon"], float(c["lat"]), float(c["lon"])), ev["depth_km"])
                    s_arr = ev["origin_ms"] + d / S_WAVE_KMS * 1000
                    lead.setdefault(f"M{ev['magnitude']} {e}", {})[c["city"]] = round((s_arr - alert_event) / 1000, 2)
            res["lead_time_s"] = lead
        out[mv] = res
    return out


def health(export, run):
    h = load(export, "station_health_avro", run)
    return {"rows": len(h), "duplicates": sum(r["duplicates"] for r in h), "chunks_too_late": sum(r["chunks_too_late"] for r in h),
            "gap_seconds": sum(r["gap_seconds"] for r in h)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--export", required=True)
    ap.add_argument("--assets", default=os.path.join(HERE, "..", "data"))
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--uc", default="1,2,3,4")
    ap.add_argument("--start", default="2019-07-04T00:00:00Z")
    ap.add_argument("--end", default="2019-07-18T00:00:00Z")
    a = ap.parse_args()
    t0, t1 = ms(a.start), ms(a.end)
    ucs = {int(x) for x in a.uc.split(",")}
    catalog = final_catalog(a.assets)
    sta = stations(a.assets)
    res = {"run_id": a.run_id, "window": [a.start, a.end], "scorer_version": "1.0.0"}
    if 1 in ucs:
        res["uc1"] = uc1(a.export, a.assets, a.run_id, t0, t1)
        res["station_health"] = health(a.export, a.run_id)
    cands, m = {}, {}
    if ucs & {2, 4}:
        res["uc2"], cands, m = uc2(a.export, a.assets, a.run_id, t0, t1, catalog, sta)
    if 3 in ucs:
        res["uc3"] = uc3(a.export, a.assets, a.run_id, catalog)
    if 4 in ucs:
        res["uc4"] = uc4(a.export, a.assets, a.run_id, t0, t1, catalog, cands, m)
    json.dump(res, sys.stdout, indent=1, default=str)
    print(file=sys.stdout)


if __name__ == "__main__":
    main()
