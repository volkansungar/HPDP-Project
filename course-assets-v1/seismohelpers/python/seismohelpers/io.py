"""Readers for the SCEDC formats used in the project."""
from __future__ import annotations

import io as _io
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, Iterator, List, Optional

CHUNK_MS = 2000


def miniseed_to_chunks(path_or_bytes, chunk_ms: int = CHUNK_MS, start_ms: Optional[int] = None,
                       end_ms: Optional[int] = None) -> Iterator[dict]:
    """Yield 2 s chunks from one channel-day miniSEED file.

    Chunks are aligned to multiples of 2 s since the epoch. Overlapping
    (duplicate) records are merged first; a gap ends a chunk early and the
    next chunk starts at the first sample after the gap, so a chunk never
    spans a gap. Each chunk: seed_id, start_event_ms, sampling_rate,
    samples (list of int counts). start_ms/end_ms (multiples of 2 s) limit the
    output to chunks starting in [start_ms, end_ms) and keep memory small when
    a day is read hour by hour; the chunks are identical to a full-day read."""
    from obspy import read  # imported lazily: Java-only users do not need ObsPy

    src = _io.BytesIO(path_or_bytes) if isinstance(path_or_bytes, (bytes, bytearray)) else path_or_bytes
    kw = {}
    if start_ms is not None or end_ms is not None:
        from obspy import UTCDateTime
        if start_ms is not None:
            kw["starttime"] = UTCDateTime((start_ms - 1000) / 1000.0)
        if end_ms is not None:
            kw["endtime"] = UTCDateTime((end_ms + 1000) / 1000.0)
    st = read(src, format="MSEED", **kw)
    st.merge(method=-1)  # drop exact duplicates, keep gaps as separate traces
    st.sort(keys=["starttime"])
    for tr in st:
        fs = float(tr.stats.sampling_rate)
        dt_ms = 1000.0 / fs
        t0 = int(round(tr.stats.starttime.timestamp * 1000))
        data = tr.data
        i = 0
        n = len(data)
        while i < n:
            t = t0 + int(round(i * dt_ms))
            boundary = (t // chunk_ms + 1) * chunk_ms
            j = i + max(1, int(round((boundary - t) / dt_ms)))
            j = min(j, n)
            if (start_ms is not None and t < start_ms) or (end_ms is not None and t >= end_ms):
                i = j
                continue
            yield {
                "seed_id": tr.id,
                "start_event_ms": t,
                "sampling_rate": fs,
                "samples": [int(v) for v in data[i:j]],
            }
            i = j


# ---------------------------------------------------------------- STP phase
@dataclass
class Pick:
    network: str
    station: str
    channel: str
    location: str
    lat: float
    lon: float
    elev_m: float
    phase: str
    weight: float
    distance_km: float
    travel_time_s: float


@dataclass
class PhaseEvent:
    event_id: str
    event_type: str
    origin_ms: int
    lat: float
    lon: float
    depth_km: float
    magnitude: float
    mag_type: str
    picks: List[Pick]

    def pick_ms(self, p: Pick) -> int:
        return self.origin_ms + int(round(p.travel_time_s * 1000))


def parse_stp_phase(text: str) -> PhaseEvent:
    """Parse one SCEDC STP Phase file (event_phases/YYYY/YYYY_DOY/<EVID>.phase).

    Header: EVID type geo-type YYYY/MM/DD,HH:MM:SS.sss lat lon depth mag magtype ...
    Pick:   NET STA CHAN LOC lat lon elev PHASE polarity onset weight dist_km tt_s
    LOC '--' means an empty location code."""
    lines = [l for l in text.splitlines() if l.strip()]
    h = lines[0].split()
    origin = datetime.strptime(h[3], "%Y/%m/%d,%H:%M:%S.%f").replace(tzinfo=timezone.utc)
    ev = PhaseEvent(h[0], h[1], int(round(origin.timestamp() * 1000)), float(h[4]), float(h[5]),
                    float(h[6]), float(h[7]), h[8], [])
    for l in lines[1:]:
        f = l.split()
        if len(f) < 13:
            continue
        ev.picks.append(Pick(f[0], f[1], f[2], "" if f[3] == "--" else f[3], float(f[4]), float(f[5]),
                             float(f[6]), f[7], float(f[10]), float(f[11]), float(f[12])))
    return ev


# ------------------------------------------------------------ SCEDC catalog
CATALOG_RE = re.compile(
    r"^(\d{4})/(\d\d)/(\d\d) (\d\d):(\d\d):(\d\d\.\d+)\s+(\w+)\s+(\w)\s+(-?[\d.]+)\s+(\w+)\s+(-?[\d.]+)\s+(-?[\d.]+)\s+(-?[\d.]+)\s+(\w)\s+(\d+)")


def parse_scedc_catalog(text: str) -> List[dict]:
    """Parse an earthquake_catalogs/SCEC_DC/YYYY.catalog file (times in UTC)."""
    out = []
    for line in text.splitlines():
        m = CATALOG_RE.match(line)
        if not m:
            continue
        y, mo, d, hh, mi, ss = m.group(1, 2, 3, 4, 5, 6)
        sec = float(ss)
        t = datetime(int(y), int(mo), int(d), int(hh), int(mi), int(sec), tzinfo=timezone.utc)
        out.append({
            "event_id": m.group(15), "origin_ms": int(round(t.timestamp() * 1000 + (sec - int(sec)) * 1000)),
            "event_type": m.group(7), "geo_type": m.group(8), "magnitude": float(m.group(9)),
            "mag_type": m.group(10), "lat": float(m.group(11)), "lon": float(m.group(12)),
            "depth_km": float(m.group(13)), "quality": m.group(14),
        })
    return out


# ------------------------------------------------------------- StationXML
def station_info(stationxml_path, channel: str = "HHZ", at_ms: Optional[int] = None) -> Dict:
    """Coordinates, sampling rate and InstrumentSensitivity of one channel epoch."""
    from obspy import read_inventory, UTCDateTime
    inv = read_inventory(stationxml_path)
    t = UTCDateTime(at_ms / 1000) if at_ms is not None else None
    for net in inv:
        for sta in net:
            for ch in sta.select(channel=channel, time=t) if t else sta.select(channel=channel):
                return {"seed_id": f"{net.code}.{sta.code}.{ch.location_code}.{ch.code}",
                        "lat": ch.latitude, "lon": ch.longitude, "elev_m": ch.elevation,
                        "sampling_rate": ch.sample_rate,
                        "sensitivity": ch.response.instrument_sensitivity.value}
    raise KeyError(channel)
