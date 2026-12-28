"""Runs the pipeline once and records it as one row of experiment_runs.

usage: run.py live|bounded RUN_ID [-p N] [--note TEXT] [--speed S] [--replay-offset MS] [-- job arguments]
A bounded run is waited for. A live run is stopped (with a savepoint, so all files are committed) once event time
has reached the end of the catalog topic, or --live-until (ISO) for replays without a catalog tail."""
import argparse, json, os, subprocess, sys, time, urllib.request
from datetime import datetime, timezone
import pyarrow as pa, pyarrow.parquet as pq
from confluent_kafka import Consumer, TopicPartition
R = os.path.realpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
API = "http://localhost:8081"


def api(path, body=None):
    q = urllib.request.Request(API + path, None if body is None else json.dumps(body).encode(), {"Content-Type": "application/json"})
    return json.load(urllib.request.urlopen(q, timeout=20))


def offsets(topic):
    c = Consumer({"bootstrap.servers": "localhost:9092", "group.id": "run-registry"})
    n = len(c.list_topics(topic, 10).topics[topic].partitions)
    out = {p: list(c.get_watermark_offsets(TopicPartition(topic, p), 10)) for p in range(n)}
    c.close()
    return out


def job(jid):
    return api(f"/jobs/{jid}")


def watermark(jid, name):
    for v in job(jid)["vertices"]:
        if name in v["name"]:
            w = [int(x["value"]) for x in api(f"/jobs/{jid}/vertices/{v['id']}/watermarks")]
            return min(w) if w else None


def sh(*a):
    return subprocess.run(a, check=True, capture_output=True, text=True).stdout.strip()


def register(a, args, jid, t0, t1, state, ms):
    get = lambda k, d=None: args[args.index(k) + 1] if k in args else d
    commit = sh("git", "-C", R, "rev-parse", "--short", "HEAD") + ("+dirty" if sh("git", "-C", R, "status", "--porcelain", "app", "tools") else "")
    ts = pa.timestamp("ms", tz="UTC")
    row = {"run_id": a.run_id, "track": "C-Flink", "run_kind": a.kind, "assets_version": "course-assets-v1", "code_commit": commit,
           "rule_version": get("--rule-version", "v1"), "feature_version": get("--feature-version", "v1"),
           "model_versions": json.dumps({"forecast_m3_7d": get("--forecast-models"), "eew_magnitude": get("--eew-models")}),
           "source_offsets": json.dumps({t: offsets(t) for t in {get("--topic", "seis.waveform.chunks"), get("--catalog-topic", "seis.catalog.feed")}}),
           "replay_speed": a.speed, "replay_offset_ms": a.replay_offset, "reorder_lateness_ms": int(get("--lateness-ms", 1000)),
           "start_time": t0, "end_time": t1, "parallelism": a.p, "job_arguments": " ".join(args), "job_state": state, "job_duration_ms": ms, "note": a.note}
    kinds = {"replay_offset_ms": pa.int64(), "reorder_lateness_ms": pa.int64(), "job_duration_ms": pa.int64(), "parallelism": pa.int32(), "start_time": ts, "end_time": ts}
    f = f"{a.run_id}.parquet"
    pq.write_table(pa.Table.from_pylist([row], pa.schema([(k, kinds.get(k, pa.string())) for k in row])), f"{R}/build-out/{f}")
    sh("docker", "cp", "-q", f"{R}/build-out/{f}", f"seismic-namenode-1:/tmp/{f}")
    sh("docker", "exec", "seismic-namenode-1", "hdfs", "dfs", "-mkdir", "-p", "/seismic/bounded/experiment_runs")
    sh("docker", "exec", "seismic-namenode-1", "hdfs", "dfs", "-put", "-f", f"/tmp/{f}", f"/seismic/bounded/experiment_runs/{f}")
    with open(f"{R}/results/runs.jsonl", "a") as h:
        h.write(json.dumps({**row, "start_time": str(t0), "end_time": str(t1), "source_offsets": None, "job_id": jid}) + "\n")


def main():
    i = sys.argv.index("--") if "--" in sys.argv else len(sys.argv)
    args = sys.argv[i + 1:]
    ap = argparse.ArgumentParser()
    ap.add_argument("kind", choices=["live", "bounded"]); ap.add_argument("run_id")
    ap.add_argument("-p", type=int, default=4); ap.add_argument("--note", default=""); ap.add_argument("--speed", default="max")
    ap.add_argument("--replay-offset", type=int); ap.add_argument("--live-until"); ap.add_argument("--timeout", type=int, default=3600)
    a = ap.parse_args(sys.argv[1:i])
    os.makedirs(f"{R}/results", exist_ok=True); os.makedirs(f"{R}/build-out", exist_ok=True)
    if any(j["name"] == f"pulse-{a.run_id}" for j in api("/jobs/overview")["jobs"]):
        sys.exit(f"run id {a.run_id} was already used")
    t0 = datetime.now(timezone.utc)
    out = subprocess.run([f"{R}/tools/submit.sh", "--mode", a.kind, "--run-id", a.run_id, *args], env=dict(os.environ, FLINK_OPTS=f"-p {a.p}"),
                         capture_output=True, text=True).stdout
    if "JobID" not in out:
        sys.exit("submission failed: " + out[-1500:])
    jid = out.split("JobID")[1].split()[0]
    print(a.run_id, jid, flush=True)
    until = int(datetime.fromisoformat((a.live_until or "2020-01-14T23:00:00Z").replace("Z", "+00:00")).timestamp() * 1000)
    end = time.time() + a.timeout
    while time.time() < end:
        j = job(jid)
        if j["state"] in ("FINISHED", "FAILED", "CANCELED"):
            break
        if a.kind == "live" and j["state"] == "RUNNING":
            w = watermark(jid, "UC2 association" if a.live_until else "candidates → HDFS")
            if w and w >= until:
                caught_up = time.time()
                time.sleep(12)     # one more checkpoint
                api(f"/jobs/{jid}/stop", {"drain": False, "targetDirectory": "hdfs://namenode:8020/flink/savepoints"})
                while job(jid)["state"] == "RUNNING" and time.time() < end:
                    time.sleep(1)
                j = job(jid)
                j["duration"] = int((caught_up - t0.timestamp()) * 1000)
                break
        time.sleep(1)
    else:
        sys.exit(f"{a.run_id} still {j['state']} after {a.timeout} s; not registered")
    register(a, args, jid, t0, datetime.now(timezone.utc), j["state"], j["duration"])
    print(a.run_id, j["state"], round(j["duration"] / 1000, 1), "s", flush=True)
    sys.exit(j["state"] != "FINISHED")


if __name__ == "__main__":
    main()
