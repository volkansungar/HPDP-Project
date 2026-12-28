"""Ends a replay: one heartbeat per partition at END + 30 s, so a live run releases its last buffered chunks.

usage: close_topic.py TOPIC END_ISO"""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "course-assets-v1", "producers"))
from confluent_kafka import Producer  # noqa: E402
from replay import iso_ms  # noqa: E402

topic, t = sys.argv[1], iso_ms(sys.argv[2]) + 30_000
p = Producer({"bootstrap.servers": "localhost:9092"})
for i in range(12):
    p.produce(topic, value=json.dumps({"type": "heartbeat", "event_ms": t}).encode(), partition=i, timestamp=t)
sys.exit(p.flush(30))
