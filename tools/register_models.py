"""Writes one model_registry row per model JSON file to HDFS. usage: register_models.py"""
import glob, json, os, subprocess
import pyarrow as pa, pyarrow.parquet as pq
R = os.path.realpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
rows = []
for f in sorted(glob.glob(f"{R}/app/src/main/resources/models/*_v*.json")):
    m = json.load(open(f))
    if "model_name" in m:
        rows.append({"model_name": m["model_name"], "model_version": m["model_version"], "model_type": "logistic" if m["model_name"].startswith("forecast") else "linear",
                     "feature_version": "v1", "trained_from_run_id": m["trained_from_run_id"], "train_years": m["train"], "model_json": json.dumps(m)})
os.makedirs(f"{R}/build-out", exist_ok=True)
pq.write_table(pa.Table.from_pylist(rows), f"{R}/build-out/models.parquet")
sh = lambda *a: subprocess.run(a, check=True, capture_output=True)
sh("docker", "cp", "-q", f"{R}/build-out/models.parquet", "seismic-namenode-1:/tmp/models.parquet")
sh("docker", "exec", "seismic-namenode-1", "bash", "-c", "hdfs dfs -mkdir -p /seismic/bounded/model_registry && hdfs dfs -put -f /tmp/models.parquet /seismic/bounded/model_registry/")
print(len(rows), "models registered")
