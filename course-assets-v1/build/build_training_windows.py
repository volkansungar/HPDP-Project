"""training_windows/: 70 s HHZ excerpts (60 s before to 10 s after the official
P pick) of the project stations for M >= 2.5 earthquakes within 100 km of the
M7.1 epicentre, 2010-2018, plus index.csv and stations_by_year.csv.

Only the needed records are read from the S3 day files (HTTP Range requests);
a window is kept only if it is complete (7000 samples, no gap). A file whose
records are out of time order falls back to a full download."""
import csv
import io
import os
import struct
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from common import CACHE, DATA, RIDGECREST, S3, SESSION, cached, doy_of, get
from seismohelpers import distance_km, parse_scedc_catalog, parse_stp_phase

OUT = os.path.join(DATA, "training_windows")
PRE_S, POST_S, FS = 60, 10, 100.0
MIN_MAG, RADIUS_KM = 2.5, 100.0
STATION_SVC = "https://service.scedc.caltech.edu/fdsnws/station/1/query"
STATIONS = [r["station"] for r in csv.DictReader(open(os.path.join(DATA, "stations.csv")))]


def epochs():
    """HHZ epochs of the project stations, 2010-2018, from the SCEDC station service."""
    r = SESSION.get(STATION_SVC, params={"net": "CI", "sta": ",".join(STATIONS), "cha": "HHZ",
                                         "starttime": "2010-01-01T00:00:00", "endtime": "2019-01-01T00:00:00",
                                         "level": "channel", "format": "text"}, timeout=120)
    r.raise_for_status()
    out = []
    for line in r.text.splitlines():
        if line.startswith("#") or not line.strip():
            continue
        f = line.split("|")
        if f[2] != "" or float(f[14]) != FS:
            continue
        ms = lambda s: int(datetime.fromisoformat(s).replace(tzinfo=timezone.utc).timestamp() * 1000)
        out.append({"station": f[1], "lat": float(f[4]), "lon": float(f[5]), "start": ms(f[15]), "end": ms(f[16][:19])})
    return out


def rec_headers(buf, base_offset=0):
    """(offset, start_ms, end_ms) of every 512-byte record in buf (big-endian SEED)."""
    out = []
    for off in range(0, len(buf) - 47, 512):
        yr, dy, hh, mi, ss, _, fr, ns, f, m = struct.unpack(">HHBBBBHHhh", buf[off + 20:off + 36])
        if not (1990 < yr < 2100):
            continue
        sr = (f if f > 0 else -1 / f) * (m if m > 0 else (-1 / m if m < 0 else 1))
        t = int(datetime(yr, 1, 1, hh, mi, ss, tzinfo=timezone.utc).timestamp() * 1000) + (dy - 1) * 86_400_000 + fr // 10
        out.append((base_offset + off, t, t + int(ns * 1000 / sr)))
    return out


def head_size(url):
    r = SESSION.head(url, timeout=60)
    return int(r.headers["Content-Length"]) if r.status_code == 200 else None


def cut(key, t0, t1):
    """Return the raw records of key overlapping [t0, t1] or None."""
    url = f"{S3}/{key}"
    size = head_size(url)
    if not size:
        return None
    day0 = (t0 // 86_400_000) * 86_400_000
    guess = int(size * (t0 - day0) / 86_400_000) // 512 * 512
    lo = max(0, guess - 131072)
    for _ in range(8):
        hi = min(size, lo + 262144)
        b = get(url, headers={"Range": f"bytes={lo}-{hi - 1}"})
        hd = rec_headers(b, lo)
        if not hd:
            return None
        if hd[0][1] > t0 and lo > 0:
            lo = max(0, lo - 262144)
            continue
        if hd[-1][2] < t1 and hi < size:
            lo = max(lo, hd[-1][0] - 512 * 64)
            if lo + 262144 > size:
                lo = max(0, size - 262144)
            continue
        recs = [b[o - lo:o - lo + 512] for o, s, e in hd if e >= t0 and s <= t1]
        return b"".join(recs)
    full = cached(key, url)  # unordered file: fall back to the whole day
    return b"".join(full[o:o + 512] for o, s, e in rec_headers(full) if e >= t0 and s <= t1) if full else None


def window(job):
    from obspy import UTCDateTime, read
    ev, sta, pick_ms = job
    t0, t1 = pick_ms - PRE_S * 1000, pick_ms + POST_S * 1000
    raw = b""
    for day_start in sorted({t0 // 86_400_000, t1 // 86_400_000}):
        d = datetime.fromtimestamp(day_start * 86400, tz=timezone.utc)
        doy = doy_of(d.year, d.month, d.day)
        key = f"continuous_waveforms/{d.year}/{d.year}_{doy:03d}/CI{sta.ljust(5, '_')}HHZ___{d.year}{doy:03d}.ms"
        part = cut(key, t0, t1)
        if part is None:
            return None, "no_file"
        raw += part
    try:
        st = read(io.BytesIO(raw), format="MSEED")
        st.merge(method=-1)
        st.trim(UTCDateTime(t0 / 1000), UTCDateTime(t1 / 1000) - 1 / FS)
    except Exception:
        return None, "unreadable"
    if len(st) != 1 or st[0].stats.npts != int((PRE_S + POST_S) * FS):
        return None, "gap"
    path = os.path.join(OUT, str(datetime.fromtimestamp(ev["origin_ms"] / 1000, tz=timezone.utc).year),
                        ev["event_id"], f"CI.{sta}..HHZ.mseed")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    st.write(path, format="MSEED", reclen=512, encoding="STEIM2")
    return path, "ok"


def main():
    eps = epochs()
    years = range(2010, 2019)
    with open(os.path.join(DATA, "stations_by_year.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["seed_id", "year", "available"])
        for s in STATIONS:
            for y in years:
                ys = int(datetime(y, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
                ye = int(datetime(y + 1, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
                w.writerow([f"CI.{s}..HHZ", y, "yes" if any(e["station"] == s and e["start"] < ye and e["end"] > ys for e in eps) else "no"])
    events = []
    for y in years:
        text = cached(f"catalogs/{y}.catalog", f"{S3}/earthquake_catalogs/SCEC_DC/{y}.catalog").decode("latin-1")
        events += [e for e in parse_scedc_catalog(text) if e["event_type"] == "eq" and e["magnitude"] >= MIN_MAG
                   and distance_km(RIDGECREST[0], RIDGECREST[1], e["lat"], e["lon"]) <= RADIUS_KM]
    print("events:", len(events))
    jobs, meta = [], {}
    for ev in events:
        d = datetime.fromtimestamp(ev["origin_ms"] / 1000, tz=timezone.utc)
        key = f"event_phases/{d.year}/{d.year}_{doy_of(d.year, d.month, d.day):03d}/{ev['event_id']}.phase"
        b = cached(key, f"{S3}/{key}")
        if not b:
            continue
        ph = parse_stp_phase(b.decode("latin-1"))
        for p in ph.picks:
            if p.network == "CI" and p.channel == "HHZ" and p.phase == "P" and p.station in STATIONS:
                pm = ph.pick_ms(p)
                ep = [e for e in eps if e["station"] == p.station and e["start"] <= pm < e["end"]]
                if ep:
                    jobs.append((ev, p.station, pm))
                    meta[(ev["event_id"], p.station)] = (ep[0], p.distance_km)
    print("windows to cut:", len(jobs))
    rows, reasons = [], {}
    with ThreadPoolExecutor(12) as ex:
        for job, (path, why) in zip(jobs, ex.map(window, jobs)):
            reasons[why] = reasons.get(why, 0) + 1
            ev, sta, pm = job
            ep, dist = meta[(ev["event_id"], sta)]
            rows.append([ev["event_id"], f"CI.{sta}..HHZ", pm, pm - PRE_S * 1000, pm + POST_S * 1000, FS,
                         PRE_S if path else "", os.path.relpath(path, DATA) if path else "", why,
                         ev["magnitude"], ev["origin_ms"], ev["lat"], ev["lon"], ev["depth_km"], ep["lat"], ep["lon"], dist])
    with open(os.path.join(OUT, "index.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["event_id", "seed_id", "pick_ms", "window_start_ms", "window_end_ms", "sampling_rate",
                    "valid_pretrigger_s", "path", "status", "magnitude", "origin_ms", "event_lat", "event_lon",
                    "event_depth_km", "station_lat", "station_lon", "distance_km"])
        w.writerows(rows)
    print("result:", reasons)


if __name__ == "__main__":
    main()
