"""picks_2019-07-04_17.csv: official phase picks of the project stations for the
14-day live window (ground truth for UC1 and for the course scorer).

Source: s3://scedc-pds/event_phases/2019/2019_DOY/<EVID>.phase (STP Phase),
DOY 185-198. Keeps P and S picks of the 40 project stations on any channel."""
import csv
import os
from concurrent.futures import ThreadPoolExecutor

from common import DATA, S3, cached, s3_list
from seismohelpers import parse_stp_phase

STATIONS = {r["station"] for r in csv.DictReader(open(os.path.join(DATA, "stations.csv")))}


def one(key):
    b = cached(key, f"{S3}/{key}")
    if not b:
        return []
    ev = parse_stp_phase(b.decode("latin-1"))
    return [[ev.event_id, f"{p.network}.{p.station}.{p.location}.{p.channel}", p.phase, ev.pick_ms(p), p.weight,
             round(p.distance_km, 2), ev.magnitude, ev.origin_ms]
            for p in ev.picks if p.network == "CI" and p.station in STATIONS]


def main():
    keys = []
    for doy in range(185, 199):
        keys += [k for k in s3_list(f"event_phases/2019/2019_{doy}/") if k.endswith(".phase")]
    print("phase files:", len(keys))
    rows = []
    with ThreadPoolExecutor(16) as ex:
        for r in ex.map(one, keys):
            rows += r
    rows.sort(key=lambda r: (r[3], r[1]))
    with open(os.path.join(DATA, "picks_2019-07-04_17.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["event_id", "seed_id", "phase", "pick_ms", "weight", "distance_km", "event_magnitude", "origin_ms"])
        w.writerows(rows)
    print("picks:", len(rows), "P on HHZ:", sum(1 for r in rows if r[2] == "P" and r[1].endswith("HHZ")))


if __name__ == "__main__":
    main()
