"""Prints triggers, candidates and alerts of one run as they arrive on the derived topics. usage: watch.py RUN_ID [IDLE_S]

Stops after IDLE_S seconds without a new row (default 45)."""
import json, sys, time
from datetime import datetime, timezone
from confluent_kafka import Consumer, TopicPartition
run, idle = sys.argv[1], float(sys.argv[2]) if len(sys.argv) > 2 else 45
TOPICS = ["seis.triggers", "seis.candidates", "seis.predictions"]
c = Consumer({"bootstrap.servers": "localhost:9092", "group.id": f"watch-{run}", "enable.auto.commit": False, "auto.offset.reset": "earliest"})
parts = [TopicPartition(t, p) for t in TOPICS for p in c.list_topics(t, 10).topics[t].partitions]
c.assign([TopicPartition(x.topic, x.partition, c.get_watermark_offsets(x, 10)[1]) for x in parts])
clock = lambda ms: datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%H:%M:%S")
last, n, shown, seen = None, 0, 0.0, {}
print("watching", ", ".join(TOPICS), "for", run, flush=True)
start = time.time()
while time.time() - (last or start + 60) < idle:
    m = c.poll(0.2)
    if m is None or m.error():
        continue
    r = json.loads(m.value())
    if r["run_id"] != run:
        continue
    last = time.time()
    if m.topic() == "seis.triggers":
        n += r["kind"] == "TRIGGER_ON"
        if last - shown > 2:
            print(f"{clock(r['trigger_event_ms'])}  triggers so far: {n} (latest {r['seed_id']})", flush=True); shown = last
    elif m.topic() == "seis.candidates":
        seen[r["state"]] = seen.get(r["state"], 0) + 1
        if r["state"] in ("CONFIRMED", "MATCHED", "REVISED"):
            print(f"{clock(r['first_trigger_event_ms'])}  {r['state']:<9} candidate {r['candidate_id'][:10]} stations={len(r['stations'])}"
                  + (f" catalog event {r['catalog_event_id']}" if r["catalog_event_id"] else ""), flush=True)
    elif r["alerted"]:
        print(f"{clock(r['event_ms'])}  *** ALERT *** candidate {r['entity_id'][:10]} estimated magnitude {r['prediction']:.1f}", flush=True)
print("\ntotal triggers", n, "| candidate rows", seen)
