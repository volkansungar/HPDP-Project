"""Replays the UC4 training windows into seis.training.chunks in the reference message format.

Events get their own 5-minute slot on an artificial time line (base 2000-01-01, shift a multiple of 2 s), so two
nearby aftershocks never mix; times inside an event are unchanged. Writes logs/training_slots.json."""
import csv, json, os, sys, zlib
from producer_fix import wp
from replay import iso_ms
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
R = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
D, TOPIC, SLOT, BASE = f"{R}/course-assets-v1/data", "seis.training.chunks", 300_000, iso_ms("2000-01-01T00:00:00Z")
adm = AdminClient({"bootstrap.servers": "localhost:9092"})
if TOPIC in adm.list_topics(timeout=10).topics:
    sys.exit(f"{TOPIC} already exists")
adm.create_topics([NewTopic(TOPIC, num_partitions=12, replication_factor=1, config={"retention.ms": "-1"})])[TOPIC].result()
p = Producer({"bootstrap.servers": "localhost:9092", "compression.type": "lz4", "linger.ms": 20, "enable.idempotence": True})
ev = {}
for r in csv.DictReader(open(f"{D}/training_windows/index.csv")):
    if r["status"] == "ok":
        ev.setdefault(r["event_id"], []).append(r)
slots, n = {}, 0
for i, (e, rows) in enumerate(sorted(ev.items(), key=lambda x: int(x[1][0]["origin_ms"]))):
    first = min(int(r["window_start_ms"]) for r in rows)
    shift = BASE + i * SLOT + 60_000 - first // 2000 * 2000
    slots[i] = {"event_id": e, "shift_ms": shift, "magnitude": float(rows[0]["magnitude"]), "origin_ms": int(rows[0]["origin_ms"]),
                "picks": {r["seed_id"]: int(r["pick_ms"]) for r in rows}}
    msgs = [(BASE + (i * SLOT) + s * 1000, None, None) for s in range(0, 300, 5)]
    for r in rows:
        for c in wp.sh.miniseed_to_chunks(f"{D}/{r['path']}"):
            c["start_event_ms"] += shift
            msgs.append((c["start_event_ms"] + len(c["samples"]) * 10, r["seed_id"], c))
    for t, seed, c in sorted(msgs, key=lambda m: (m[0], m[1] or "")):
        for part in ([zlib.crc32(seed.encode()) % 12] if seed else range(12)):
            v = c if seed else {"type": "heartbeat", "event_ms": t}
            p.produce(TOPIC, key=seed, value=json.dumps(v).encode(), partition=part, timestamp=c["start_event_ms"] if seed else t)
            n += 1
        p.poll(0)
    p.flush()
json.dump(slots, open(f"{R}/logs/training_slots.json", "w"))
print(len(slots), "events,", n, "messages")
