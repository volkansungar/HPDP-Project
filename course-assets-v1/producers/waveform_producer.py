"""Reference waveform producer -> topic seis.waveform.chunks (12 partitions).

Value (JSON): {"seed_id": "CI.CLC..HHZ", "start_event_ms": 1562383192000,
"sampling_rate": 100.0, "samples": [int counts, usually 200]}; key = seed_id;
Kafka timestamp = start_event_ms. Chunks come from seismohelpers.miniseed_to_chunks
(2 s grid, never across a gap). A chunk is sent when event time reaches its end
(plus a random delay of 0..--jitter s). Once per event-second a heartbeat
{"type": "heartbeat", "event_ms": t} is written to every partition (no key).

Examples
  python waveform_producer.py --stations dev --start 2019-07-06T03:00:00Z --end 2019-07-06T04:00:00Z --speed 60
  python waveform_producer.py --stations all --start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z --speed max
Files are fetched from s3://scedc-pds over HTTPS into --cache (or read from --data-dir)."""
import argparse
import csv
import heapq
import os
import random
import sys
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..")
sys.path.insert(0, os.path.join(ROOT, "seismohelpers", "python"))
sys.path.insert(0, HERE)
import seismohelpers as sh  # noqa: E402
from replay import Pacer, Sink, add_common_args, iso_ms, log_once, ms_iso  # noqa: E402

S3 = "https://scedc-pds.s3.us-west-2.amazonaws.com"
TOPIC, PARTITIONS = "seis.waveform.chunks", 12
HOUR = 3_600_000
DAY = 86_400_000


def fetch(key, a):
    if a.data_dir:
        return os.path.join(a.data_dir, os.path.basename(key))
    path = os.path.join(a.cache, os.path.basename(key))
    if not os.path.exists(path):
        os.makedirs(a.cache, exist_ok=True)
        tmp = path + ".part"
        urllib.request.urlretrieve(f"{S3}/{key}", tmp)
        os.replace(tmp, path)
    return path


def hour_chunks(rows, h0, a):
    """All chunks of the selected stations that start in [h0, h0+1h), as (send_event_ms, seq, chunk)."""
    out = []
    for r in rows:
        path = fetch(r["s3_key"], a)
        if not os.path.exists(path):
            continue
        for c in sh.miniseed_to_chunks(path, start_ms=h0, end_ms=h0 + HOUR):
            end = c["start_event_ms"] + int(round(len(c["samples"]) * 1000 / c["sampling_rate"]))
            out.append((end + int(a.rng.uniform(0, a.jitter * 1000)), c["start_event_ms"], c["seed_id"], c))
    out.sort(key=lambda x: x[:3])
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_common_args(ap)
    ap.add_argument("--stations", default="dev", help="dev | all | comma list of station codes")
    ap.add_argument("--jitter", type=float, default=0.0, help="max extra delay per chunk in seconds")
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--assets", default=os.path.join(ROOT, "data"))
    ap.add_argument("--cache", default=os.path.join(ROOT, ".cache", "waveforms"))
    ap.add_argument("--data-dir", help="folder with the .ms files (skip S3)")
    a = ap.parse_args()
    a.rng = random.Random(a.seed)
    t0, t1 = iso_ms(a.start), iso_ms(a.end)
    assert t0 % 2000 == 0 and t1 % 2000 == 0, "start and end must be on the 2 s grid"
    stations = list(csv.DictReader(open(os.path.join(a.assets, "stations.csv"))))
    if a.stations == "dev":
        sel = {s["seed_id"] for s in stations if s["dev_tier"] == "yes"}
    elif a.stations == "all":
        sel = {s["seed_id"] for s in stations}
    else:
        codes = set(a.stations.split(","))
        sel = {s["seed_id"] for s in stations if s["station"] in codes}
    manifest = [r for r in csv.DictReader(open(os.path.join(a.assets, "manifest.csv")))
                if r["seed_id"] in sel and r["status"] != "missing"]
    pacer, sink = Pacer(a), Sink(a, TOPIC, PARTITIONS)
    log_once(a, {"producer": "waveform", "replay_offset_ms": pacer.offset_ms, "align_at": ms_iso(pacer.align),
                 "wall_zero_ms": pacer.wall_zero, "speed": a.speed, "jitter_s": a.jitter, "seed": a.seed,
                 "stations": sorted(sel), "start": a.start, "end": a.end})
    pending = []  # heap of (send_event_ms, start, seed, chunk) for chunks delayed past the hour
    next_hb = t0 + 1000
    chunks = 0
    h = t0 - t0 % HOUR
    while h < t1:
        day = ms_iso(h)[:10]
        rows = [r for r in manifest if r["date"] == day]
        for x in hour_chunks(rows, h, a):
            if t0 <= x[1] < t1:
                heapq.heappush(pending, x)
        horizon = min(h + HOUR, t1)
        # everything due before the next hour's earliest possible send time (its first chunk end)
        while pending and pending[0][0] <= horizon:
            due, _, seed, c = heapq.heappop(pending)
            while next_hb <= due:
                pacer.wait(next_hb)
                sink.heartbeat(next_hb)
                next_hb += 1000
            pacer.wait(due)
            sink.send(seed, c, c["start_event_ms"])
            chunks += 1
        h += HOUR
    while pending:
        due, _, seed, c = heapq.heappop(pending)
        while next_hb <= due:
            pacer.wait(next_hb)
            sink.heartbeat(next_hb)
            next_hb += 1000
        pacer.wait(due)
        sink.send(seed, c, c["start_event_ms"])
        chunks += 1
    while next_hb <= t1:
        pacer.wait(next_hb)
        sink.heartbeat(next_hb)
        next_hb += 1000
    sink.close()
    log_once(a, {"producer": "waveform", "done": True, "chunks": chunks, "messages": sink.n})


if __name__ == "__main__":
    main()
