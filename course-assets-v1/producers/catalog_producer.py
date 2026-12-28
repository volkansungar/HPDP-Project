"""Reference catalog producer -> topic seis.catalog.feed (1 partition).

Reads catalog_feed.csv in file order (sorted by available_at). Publication value
(JSON): {"type": "publication", "event_id", "version", "available_at_ms",
"origin_ms", "lat", "lon", "depth_km", "magnitude", "mag_type"}; key = event_id.
Slot tick value: {"type": "slot_tick", "slot_ms": t}; key = "__slot__".
Kafka timestamp = available_at. A heartbeat {"type": "heartbeat", "event_ms": t}
is written once per event-minute so event time keeps moving between publications.

Typical live run, in step with the waveform producer (same --wall-zero):
  python catalog_producer.py --start 2019-06-04T00:00:00Z --end 2020-01-15T00:00:00Z \
      --align-at 2019-07-04T00:00:00Z --pace-until 2019-07-18T00:00:00Z --speed 60 --wall-zero <ms>
Events before --align-at (the UC3 warm-up) and after --pace-until go out as fast as possible."""
import argparse
import csv
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from replay import Pacer, Sink, add_common_args, iso_ms, log_once, ms_iso  # noqa: E402

TOPIC, PARTITIONS = "seis.catalog.feed", 1
MINUTE = 60_000


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_common_args(ap)
    ap.add_argument("--assets", default=os.path.join(HERE, "..", "data"))
    a = ap.parse_args()
    t0, t1 = iso_ms(a.start), iso_ms(a.end)
    pacer, sink = Pacer(a), Sink(a, TOPIC, PARTITIONS)
    log_once(a, {"producer": "catalog", "replay_offset_ms": pacer.offset_ms, "align_at": ms_iso(pacer.align),
                 "wall_zero_ms": pacer.wall_zero, "speed": a.speed, "start": a.start, "end": a.end})
    next_hb = t0 - t0 % MINUTE + MINUTE
    n = 0
    for r in csv.DictReader(open(os.path.join(a.assets, "catalog_feed.csv"))):
        t = iso_ms(r["available_at"])
        if not (t0 <= t < t1):
            continue
        while next_hb <= t:
            pacer.wait(next_hb)
            sink.heartbeat(next_hb)
            next_hb += MINUTE
        pacer.wait(t)
        if r["is_slot_tick"] == "true":
            sink.send("__slot__", {"type": "slot_tick", "slot_ms": t}, t)
        else:
            sink.send(r["event_id"], {"type": "publication", "event_id": r["event_id"], "version": int(r["version"]),
                                      "available_at_ms": t, "origin_ms": iso_ms(r["origin_time"]),
                                      "lat": float(r["lat"]), "lon": float(r["lon"]), "depth_km": float(r["depth_km"]),
                                      "magnitude": float(r["magnitude"]), "mag_type": r["mag_type"]}, t)
        n += 1
    while next_hb < t1:
        pacer.wait(next_hb)
        sink.heartbeat(next_hb)
        next_hb += MINUTE
    sink.close()
    log_once(a, {"producer": "catalog", "done": True, "records": n, "messages": sink.n})


if __name__ == "__main__":
    main()
