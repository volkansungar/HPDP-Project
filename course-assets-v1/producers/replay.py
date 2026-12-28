"""Shared pacing and Kafka output for the two reference producers.

Clock: event time `align_at` is mapped to wall time `wall_zero`. Records with
event time in [align_at, pace_until) are sent when the wall clock reaches
wall_zero + (event - align_at) / speed; records before align_at or after
pace_until are sent as fast as possible. Start both producers with the same
--wall-zero to keep the waveform and catalog topics in step.
replay_offset_ms = wall_zero - align_at (logged once, needed for UC4 lead time)."""
import json
import sys
import time
from datetime import datetime, timezone


def iso_ms(s):
    s = s.strip().replace("Z", "+00:00")
    d = datetime.fromisoformat(s)
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.timestamp() * 1000)


def ms_iso(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def add_common_args(ap):
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--start", required=True, help="first event time sent (ISO, UTC)")
    ap.add_argument("--end", required=True, help="event time where the replay stops (exclusive)")
    ap.add_argument("--speed", default="max", help="1 | 60 | max (any positive number works)")
    ap.add_argument("--align-at", help="event time mapped to --wall-zero (default --start)")
    ap.add_argument("--pace-until", help="after this event time send as fast as possible (default --end)")
    ap.add_argument("--wall-zero", type=int, help="epoch ms; default now + 5 s. Use the same value for both producers")
    ap.add_argument("--out", help="write JSON lines to this file instead of Kafka (dry run / fixtures)")
    ap.add_argument("--log", default="replay_log.jsonl", help="appends one JSON line with the replay offset and counts")


class Pacer:
    def __init__(self, a):
        self.speed = None if a.speed == "max" else float(a.speed)
        self.align = iso_ms(a.align_at or a.start)
        self.until = iso_ms(a.pace_until or a.end)
        self.wall_zero = a.wall_zero or int(time.time() * 1000) + 5000

    def wait(self, event_ms):
        if self.speed is None or not (self.align <= event_ms < self.until):
            return
        due = self.wall_zero + (event_ms - self.align) / self.speed
        d = due / 1000 - time.time()
        if d > 0:
            time.sleep(d)

    @property
    def offset_ms(self):
        return self.wall_zero - self.align


class Sink:
    """Kafka (confluent-kafka) or a JSON-lines file. Values are UTF-8 JSON."""

    def __init__(self, a, topic, partitions):
        self.topic, self.partitions, self.n = topic, partitions, 0
        self.f = open(a.out, "w") if a.out else None
        if not self.f:
            from confluent_kafka import Producer
            from confluent_kafka.admin import AdminClient, NewTopic
            adm = AdminClient({"bootstrap.servers": a.bootstrap})
            if topic not in adm.list_topics(timeout=10).topics:
                fs = adm.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1,
                                                 config={"retention.ms": "-1"})])
                for f in fs.values():
                    try:
                        f.result()
                    except Exception as e:  # already exists
                        print(e, file=sys.stderr)
            self.p = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 20, "compression.type": "lz4",
                               "enable.idempotence": True, "message.max.bytes": 2000000})

    def send(self, key, value, ts_ms, partition=None):
        self.n += 1
        if self.f:
            self.f.write(json.dumps(dict(value, _key=key, _ts=ts_ms, _partition=partition)) + "\n")
            return
        kw = {"timestamp": ts_ms}
        if partition is not None:
            kw["partition"] = partition
        while True:
            try:
                self.p.produce(self.topic, key=key.encode() if key else None, value=json.dumps(value).encode(), **kw)
                break
            except BufferError:
                self.p.poll(0.5)
        if self.n % 1000 == 0:
            self.p.poll(0)

    def heartbeat(self, event_ms):
        for p in range(self.partitions):
            self.send(None, {"type": "heartbeat", "event_ms": event_ms}, event_ms, partition=p)

    def close(self):
        if self.f:
            self.f.close()
        else:
            self.p.flush(60)


def log_once(a, record):
    with open(a.log, "a") as f:
        f.write(json.dumps(record) + "\n")
    print(json.dumps(record), file=sys.stderr)
