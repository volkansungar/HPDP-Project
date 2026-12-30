#!/usr/bin/env bash
# Experiment 4 live, about two minutes: replays the M7.1 half hour at 30x, prints every checkpoint, kills the Flink worker
# half way, starts it again, and compares the result with an earlier run without a crash. usage: tools/crash_demo.sh [REFERENCE_RUN]
cd "$(dirname "$0")/.."; REF=${1:-demo-114759}; RUN=crash-$(date +%H%M%S); T=$RUN.chunks; PY=.venv/bin/python; mkdir -p logs build-out
A=2019-07-06T03:10:00Z; B=2019-07-06T03:40:00Z
curl -s localhost:8081/overview | grep -q '"jobs-running":0' || { echo "another Flink job is running; killing the worker would hit it too"; exit 1; }
trap 'docker start seismic-taskmanager-1 > /dev/null' EXIT   # the worker is always left running
docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $T --partitions 12 --config retention.ms=-1 > /dev/null 2>&1
Z=$(( $(date +%s%3N) + 20000 ))
$PY tools/run.py live $RUN -p 2 --speed 30 --live-until $B --timeout 300 --note "experiment 4, live demo" -- --uc 1,2,4 --topic $T --eew-models v1 > logs/$RUN.log 2>&1 & R=$!
(cd logs; ../$PY -W ignore ../tools/replay_to.py $T --stations all --start $A --end $B --speed 30 --wall-zero $Z > $RUN-replay.log 2>&1; ../$PY ../tools/close_topic.py $T $B > /dev/null 2>&1) &
$PY - $RUN $Z $R <<'P'
import json, os, subprocess, sys, time, urllib.request
run, zero, pid = sys.argv[1], int(sys.argv[2]) / 1000, int(sys.argv[3])
api = lambda p: json.load(urllib.request.urlopen("http://localhost:8081" + p, timeout=10))
say = lambda s: print(time.strftime("%H:%M:%S"), s, flush=True)
docker = lambda c: subprocess.run(["docker", c, "seismic-taskmanager-1"], check=True, stdout=subprocess.DEVNULL)
jid = last = state = killed = started = restored = back_up = None
while os.path.exists(f"/proc/{pid}") and open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()[0] != "Z":
    time.sleep(0.5)
    if not jid:
        jid = next((j["jid"] for j in api("/jobs/overview")["jobs"] if j["name"] == f"pulse-{run}"), None)
        continue
    j, c = api(f"/jobs/{jid}"), api(f"/jobs/{jid}/checkpoints")
    s = j["state"]
    if s != state: say(f"job {s}"); state = s
    done, back = c["latest"]["completed"], c["latest"]["restored"]
    if done and done["id"] != last:
        last = done["id"]
        say(f"checkpoint {last} saved to HDFS ({done['state_size'] / 1e6:.1f} MB, {done['end_to_end_duration']} ms)")
    if back and not restored:
        restored = back["id"]
        say(f"*** Flink goes back to checkpoint {restored} and waits for a worker ***")
    if started and not back_up and s == "RUNNING" and all(v["status"] in ("RUNNING", "FINISHED") for v in j["vertices"]):
        back_up = True; say(f"*** ALL TASKS RUNNING AGAIN, {time.time() - killed:.1f} s after the kill ***")
    if not killed and time.time() > zero + 30:
        docker("kill"); killed = time.time(); say("*** WORKER KILLED (docker kill): its memory is gone ***")
    if killed and not started and time.time() > killed + 3:
        docker("start"); started = True; say("worker started again, empty")
P
wait $R || { echo "the run failed, see logs/$RUN.log"; exit 1; }; tail -n1 logs/$RUN.log
docker exec seismic-namenode-1 bash -c "mkdir -p /tmp/$RUN/{triggers_avro,candidates_avro,predictions_avro/model_name=eew_magnitude/model_version=v1}; cd /tmp/$RUN
  for r in $RUN $REF; do hdfs dfs -get \"/seismic/live/triggers_avro/*/*/\$r-*\" triggers_avro/ & hdfs dfs -get \"/seismic/live/candidates_avro/*/*/\$r-*\" candidates_avro/ &
  hdfs dfs -get \"/seismic/live/predictions_avro/model_name=eew_magnitude/model_version=v1/*/\$r-*\" predictions_avro/model_name=eew_magnitude/model_version=v1/ & done; wait" 2>&1 | grep -vE 'SLF4J|WARN'
docker cp -q seismic-namenode-1:/tmp/$RUN build-out/$RUN && docker exec seismic-namenode-1 rm -r /tmp/$RUN
echo "Killed run against the run without a crash:"; $PY tools/compare_runs.py build-out/$RUN $RUN $REF triggers_avro,candidates_avro,predictions_avro
