"""fixtures/: ordering fixtures for UC1 and catalog revision fixtures for UC2/UC3.

Ordering fixtures replay 6 minutes of real CI.CLC..HHZ data around the
2019-07-16 20:15:36 M4.47 aftershock (event 38583335) as 2 s chunks in five
arrival orders. The expected triggers and counters come from the reference
UC1 rule (reorder buffer with allowed lateness L, duplicates dropped, too-late
chunks treated as gaps, reset + 30 s warm-up after a gap > 1 s).
Run with --synthetic to build the same files from a synthetic signal (no network)."""
import argparse
import copy
import json
import math
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..")
sys.path.insert(0, os.path.join(ROOT, "seismohelpers", "python"))
import seismohelpers as sh  # noqa: E402

OUT = os.path.join(ROOT, "fixtures")
CHUNK_MS = 2000
T0 = 1563308040000  # 2019-07-16T20:14:00Z
T1 = T0 + 6 * 60_000
SENS = 627369000.0  # CI.CLC..HHZ InstrumentSensitivity


def real_chunks():
    sys.path.insert(0, HERE)
    from common import S3, cached
    key = "continuous_waveforms/2019/2019_197/CICLC__HHZ___2019197.ms"
    b = cached(key, f"{S3}/{key}")
    return [c for c in sh.miniseed_to_chunks(b) if T0 <= c["start_event_ms"] < T1]


def synthetic_chunks():
    out = []
    n = (T1 - T0) // 10
    g = random.Random(1)
    x = [g.gauss(0, 200) + (20000 * math.sin(2 * math.pi * 6 * i / 100) * math.exp(-(i - 9600) / 400) if i >= 9600 else 0)
         for i in range(n)]
    for k in range(0, n, 200):
        out.append({"seed_id": "CI.CLC..HHZ", "start_event_ms": T0 + k * 10, "sampling_rate": 100.0,
                    "samples": [int(v) for v in x[k:k + 200]]})
    return out


def reference_uc1(arrivals, lateness_ms):
    """The UC1 reference rule. Returns triggers and counters."""
    buf, seen = {}, set()
    wm = -1
    last_end = None
    bp, sl = sh.bandpass_init(), sh.stalta_init()
    trig, dup, late, resets = [], 0, 0, 0

    def release(limit):
        nonlocal last_end, bp, sl, resets
        for s in sorted(k for k, c in buf.items() if k + len(c["samples"]) * 10 + lateness_ms <= limit):
            c = buf.pop(s)
            if last_end is not None and s - last_end > 1000:
                bp, sl = sh.bandpass_init(), sh.stalta_init()
                resets += 1
            v = sh.counts_to_velocity(c["samples"], SENS)
            r = sh.recursive_stalta(sh.bandpass(v, bp), sl)
            trig.extend({"kind": k, "time_ms": t} for k, t, _ in sh.triggers(r, sl, s))
            last_end = s + len(c["samples"]) * 10

    for a in arrivals:
        if a.get("type") == "heartbeat":
            wm = max(wm, a["event_ms"])
        else:
            s = a["start_event_ms"]
            if s in seen:
                dup += 1
                continue
            seen.add(s)
            if last_end is not None and s < last_end:
                late += 1
                continue
            buf[s] = a
            wm = max(wm, s + len(a["samples"]) * 10)
        release(wm)
    release(float("inf"))
    return {"triggers": trig, "duplicates": dup, "too_late": late, "resets": resets}


def variants(chunks):
    g = random.Random(42)
    with_hb = []
    for c in chunks:
        with_hb.append(c)
        with_hb.append({"type": "heartbeat", "event_ms": c["start_event_ms"] + 1000})
    dupl = []
    for i, c in enumerate(chunks):
        dupl.append(c)
        if i % 10 == 5:
            dupl.append(copy.deepcopy(c))
    jitter = sorted(chunks, key=lambda c: c["start_event_ms"] + g.uniform(0, 5000))
    gapped = [c for i, c in enumerate(chunks) if i not in (60, 61, 62)]
    return {"in_order": with_hb, "reversed": list(reversed(chunks)), "duplicated": dupl, "jittered_5s": jitter,
            "gapped_6s": gapped}


def catalog_fixtures():
    h = ["available_at", "event_id", "version", "origin_time", "lat", "lon", "depth_km", "magnitude", "mag_type", "is_slot_tick"]
    rev = [h, ["2019-07-08T10:05:00.000Z", "fx1", 1, "2019-07-08T10:00:00.000Z", 35.70, -117.60, 8.0, 2.9, "l", "false"],
           ["2019-07-08T12:00:00.000Z", "", "", "", "", "", "", "", "", "true"],
           ["2019-07-08T16:00:00.000Z", "fx1", 2, "2019-07-08T10:00:00.000Z", 35.70, -117.60, 8.0, 3.1, "w", "false"],
           ["2019-07-08T18:00:00.000Z", "", "", "", "", "", "", "", "", "true"]]
    move = [h, ["2019-07-08T10:05:00.000Z", "fx2", 1, "2019-07-08T10:00:00.000Z", 35.49, -117.60, 8.0, 3.4, "l", "false"],
            ["2019-07-08T12:00:00.000Z", "", "", "", "", "", "", "", "", "true"],
            ["2019-07-08T16:00:00.000Z", "fx2", 2, "2019-07-08T10:00:00.000Z", 35.52, -117.60, 8.0, 3.4, "w", "false"],
            ["2019-07-08T18:00:00.000Z", "", "", "", "", "", "", "", "", "true"]]
    dup = [h, ["2019-07-08T10:05:00.000Z", "fx3", 1, "2019-07-08T10:00:00.000Z", 35.70, -117.60, 8.0, 3.2, "l", "false"],
           ["2019-07-08T10:05:00.000Z", "fx3", 1, "2019-07-08T10:00:00.000Z", 35.70, -117.60, 8.0, 3.2, "l", "false"],
           ["2019-07-08T12:00:00.000Z", "", "", "", "", "", "", "", "", "true"]]
    expected = {
        "revision_m29_to_m31.csv": {"slot 2019-07-08T12:00Z": {"cell 35.5_-118.0": {"n_m3_30d_delta": 0, "n_1d_delta": 1}},
                                    "slot 2019-07-08T18:00Z": {"cell 35.5_-118.0": {"n_m3_30d_delta": 1, "n_1d_delta": 1}}},
        "revision_moves_cell.csv": {"slot 2019-07-08T12:00Z": {"35.0_-118.0": 1, "35.5_-118.0": 0},
                                    "slot 2019-07-08T18:00Z": {"35.0_-118.0": 0, "35.5_-118.0": 1}},
        "duplicate_publication.csv": {"slot 2019-07-08T12:00Z": {"cell 35.5_-118.0": {"n_1d_delta": 1}}},
        "note": "deltas are relative to the same cell without the fixture events; cells use the south-west corner id",
    }
    return {"revision_m29_to_m31.csv": rev, "revision_moves_cell.csv": move, "duplicate_publication.csv": dup}, expected


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--synthetic", action="store_true")
    a = ap.parse_args()
    chunks = synthetic_chunks() if a.synthetic else real_chunks()
    os.makedirs(OUT, exist_ok=True)
    expected = {"source": "synthetic" if a.synthetic else "CI.CLC..HHZ 2019-07-16 20:14-20:20 UTC (event 38583335, M4.47)",
                "sensitivity": SENS, "chunks": len(chunks), "cases": {}}
    for name, arr in variants(chunks).items():
        with open(os.path.join(OUT, f"ordering_{name}.jsonl"), "w") as f:
            for i, x in enumerate(arr):
                f.write(json.dumps(dict(x, arrival_seq=i)) + "\n")
        expected["cases"][name] = {f"L={L // 1000}s": reference_uc1(arr, L) for L in (1000, 5000)}
    with open(os.path.join(OUT, "ordering_expected.json"), "w") as f:
        json.dump(expected, f, indent=1)
    import csv
    files, exp = catalog_fixtures()
    for n, rows in files.items():
        with open(os.path.join(OUT, n), "w", newline="") as f:
            csv.writer(f).writerows(rows)
    with open(os.path.join(OUT, "catalog_fixtures_expected.json"), "w") as f:
        json.dump(exp, f, indent=1)
    for n, c in expected["cases"].items():
        print(n, {k: (len(v["triggers"]), v["duplicates"], v["too_late"], v["resets"]) for k, v in c.items()})


if __name__ == "__main__":
    main()
