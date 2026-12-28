"""Loads the canonical 14 days (or another range/topic) with several reference producers in parallel.

Each Kafka partition belongs to exactly one worker, which sends that partition's stations and heartbeats, so the
content and order inside every partition are the same as with a single producer.
usage: load_full.py [WORKERS [TOPIC START END [JITTER_S]]]   (refuses to append to an existing topic)"""
import csv, json, os, subprocess, sys, time, zlib
from producer_fix import wp
x = [] if sys.argv[1:2] == ["--worker"] else sys.argv[2:]
TOPIC, START, END = x[:3] or ("seis.waveform.chunks", "2019-07-04T00:00:00Z", "2019-07-18T00:00:00Z")
JITTER = x[3] if len(x) > 3 else "0"
HERE = os.path.dirname(os.path.abspath(__file__))
part = lambda seed: zlib.crc32(seed.encode()) % wp.PARTITIONS     # librdkafka's default partitioner for keys


def worker(parts):
    Sink = wp.Sink

    class PartitionSink(Sink):
        def heartbeat(self, t):
            for p in parts:
                Sink.send(self, None, {"type": "heartbeat", "event_ms": t}, t, partition=p)

        def send(self, key, value, ts, partition=None):
            assert part(key) in parts
            Sink.send(self, key, value, ts, partition=part(key))

    wp.Sink = PartitionSink
    wp.main()


def main(n):
    from confluent_kafka.admin import AdminClient, NewTopic
    adm = AdminClient({"bootstrap.servers": "localhost:9092"})
    if TOPIC in adm.list_topics(timeout=10).topics:
        sys.exit(f"{TOPIC} already exists; not loading twice")
    adm.create_topics([NewTopic(TOPIC, num_partitions=wp.PARTITIONS, replication_factor=1, config={"retention.ms": "-1"})])[TOPIC].result()
    st = {}
    for s in csv.DictReader(open(f"{HERE}/../course-assets-v1/data/stations.csv")):
        st.setdefault(part(s["seed_id"]), []).append(s["station"])
    groups = [[] for _ in range(n)]
    for p in sorted(range(wp.PARTITIONS), key=lambda p: -len(st.get(p, []))):
        min(groups, key=lambda g: sum(len(st.get(q, [])) for q in g)).append(p)
    t0, procs = time.time(), []
    for i, g in enumerate(groups):
        names = [s for p in g for s in st.get(p, [])]
        if os.path.exists(f"load_full_{i}.jsonl"):
            os.remove(f"load_full_{i}.jsonl")
        log = open(f"load_full_{i}.log", "w")
        procs.append(subprocess.Popen([sys.executable, __file__, "--worker", ",".join(map(str, g)), TOPIC, "--stations", ",".join(names),
                                       "--start", START, "--end", END, "--speed", "max", "--jitter", JITTER, "--log", f"load_full_{i}.jsonl"],
                                      stdout=log, stderr=log))
    codes = [p.wait() for p in procs]
    if any(codes):
        sys.exit(f"LOAD FAILED {codes}")
    subprocess.run([sys.executable, f"{HERE}/close_topic.py", TOPIC, END], check=True)
    done = [json.loads(open(f"load_full_{i}.jsonl").read().splitlines()[-1]) for i in range(n)]
    print(json.dumps({"seconds": round(time.time() - t0), "chunks": sum(d["chunks"] for d in done),
                      "messages": sum(d["messages"] for d in done) + wp.PARTITIONS}))
    print("FULL LOAD DONE")


if sys.argv[1:2] == ["--worker"]:
    parts = [int(x) for x in sys.argv[2].split(",")]
    wp.TOPIC = sys.argv[3]
    del sys.argv[1:4]
    worker(parts)
else:
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 4)
