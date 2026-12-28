"""catalog_feed.csv: the SCEDC catalog as it would have become known over time.

Source: s3://scedc-pds/earthquake_catalogs/SCEC_DC/{2000..2020}.catalog, events
with type 'eq' inside the region grid. Publication delays and revisions are
SIMULATED with a fixed seed (rules below); final versions carry the real values.

  version 1   origin + U(2, 10) min; magnitude error N(0, 0.2) clipped to +-0.5,
              epicentre moved up to 5 km, depth +-3 km
  version 2   ~10 % of events, 30 min - 6 h after version 1, errors halved
  final       ~80 %: origin + 1-24 h; ~20 %: origin + 1-7 days; real values
  late-only   ~2 % of events: one version only, origin + 1-3 days, real values
  slot ticks  rows with is_slot_tick=true at 00, 06, 12, 18 UTC, event fields empty

Rows are sorted by available_at; the feed ends at 2020-01-15T00:00:00Z."""
import csv
import math
import os
import random
from datetime import datetime, timezone

from common import DATA, S3, cached, cell_id
from seismohelpers import parse_scedc_catalog

SEED = 20261027
SIM_VERSION = "sim-1"
START = int(datetime(2000, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
END = int(datetime(2020, 1, 15, tzinfo=timezone.utc).timestamp() * 1000)
MIN, HOUR, DAY = 60_000, 3_600_000, 86_400_000


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def shifted(lat, lon, km, bearing):
    dlat = km * math.cos(bearing) / 111.2
    dlon = km * math.sin(bearing) / (111.2 * math.cos(math.radians(lat)))
    return round(lat + dlat, 4), round(lon + dlon, 4)


def versions(ev, rng):
    o = ev["origin_ms"]
    real = (ev["lat"], ev["lon"], ev["depth_km"], ev["magnitude"])
    if rng.random() < 0.02:
        return [(o + int(rng.uniform(1, 3) * DAY), real)]
    out = []
    t1 = o + int(rng.uniform(2, 10) * MIN)

    def noisy(scale):
        dm = max(-0.5, min(0.5, rng.gauss(0, 0.2))) * scale
        la, lo = shifted(real[0], real[1], rng.uniform(0, 5) * scale, rng.uniform(0, 2 * math.pi))
        dep = max(0.0, real[2] + rng.uniform(-3, 3) * scale)
        return la, lo, round(dep, 2), round(real[3] + dm, 2)

    out.append((t1, noisy(1.0)))
    if rng.random() < 0.10:
        out.append((t1 + int(rng.uniform(0.5, 6) * HOUR), noisy(0.5)))
    tf = o + int(rng.uniform(1, 24) * HOUR) if rng.random() < 0.8 else o + int(rng.uniform(1, 7) * DAY)
    tf = max(tf, out[-1][0] + MIN)
    tf = min(tf, o + 7 * DAY)
    out.append((tf, real))
    return out


def main():
    rng = random.Random(SEED)
    events = []
    for y in range(2000, 2021):
        text = cached(f"catalogs/{y}.catalog", f"{S3}/earthquake_catalogs/SCEC_DC/{y}.catalog").decode("latin-1")
        for e in parse_scedc_catalog(text):
            if e["event_type"] == "eq" and cell_id(e["lat"], e["lon"]) and START <= e["origin_ms"] < END:
                events.append(e)
    events.sort(key=lambda e: (e["origin_ms"], e["event_id"]))
    rows = []
    for e in events:
        for v, (t, (la, lo, dep, mag)) in enumerate(versions(e, rng), start=1):
            if t < END:
                rows.append([iso(t), e["event_id"], v, iso(e["origin_ms"]), la, lo, dep, mag, e["mag_type"], "false"])
    t = START
    while t < END:
        rows.append([iso(t), "", "", "", "", "", "", "", "", "true"])
        t += 6 * HOUR
    rows.sort(key=lambda r: (r[0], r[9] == "true", r[1], r[2] if r[2] != "" else 0))
    path = os.path.join(DATA, "catalog_feed.csv")
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["available_at", "event_id", "version", "origin_time", "lat", "lon", "depth_km", "magnitude",
                    "mag_type", "is_slot_tick"])
        w.writerows(rows)
    with open(os.path.join(DATA, "catalog_feed.VERSION"), "w") as f:
        f.write(f"{SIM_VERSION} seed={SEED} events={len(events)} rows={len(rows)}\n")
    print(f"catalog_feed.csv: {len(events)} events, {len(rows)} rows")


if __name__ == "__main__":
    main()
