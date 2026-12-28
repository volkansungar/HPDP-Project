"""Sends the course revision fixtures through the real job (Kafka -> Flink -> HDFS) and checks the expected counts."""
import csv, glob, json, os, subprocess, sys, time
import pyarrow.parquet as pq
R = os.path.realpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
F = f"{R}/course-assets-v1/fixtures"
sys.path.insert(0, f"{R}/course-assets-v1/producers")
import catalog_producer as cp
tag = str(int(time.time()))
exp = json.load(open(f"{F}/catalog_fixtures_expected.json"))
names = [k for k in exp if k.endswith(".csv")]
for n in names:
    d = f"{R}/build-out/fx/{n[:-4]}"
    os.makedirs(d, exist_ok=True)
    open(f"{d}/catalog_feed.csv", "w").write(open(f"{F}/{n}").read())
    cp.TOPIC = f"fx.{n[:-4]}.{tag}"
    sys.argv = ["x", "--assets", d, "--start", "2019-07-08T10:00:00Z", "--end", "2019-07-08T18:01:00Z", "--speed", "max", "--log", f"{d}/log"]
    cp.main()
run = lambda n: f"fx-{n[:-4]}-{tag}"
env = dict(os.environ, FLINK_OPTS="-p 1")
for n in names:
    subprocess.run([f"{R}/tools/submit.sh", "--mode", "bounded", "--uc", "3", "--run-id", run(n), "--catalog-topic", f"fx.{n[:-4]}.{tag}",
                    "--seed-last-m3", "false"], env=env, check=True, capture_output=True)
for n in names:
    subprocess.run([f"{R}/tools/wait_job.sh", run(n), "60"], check=True)
subprocess.run([f"{R}/tools/export.sh"], check=True)
rows = {}
for f in glob.glob(f"{R}/build-out/export/bounded/region_profiles_pq/**/fx-*.parquet", recursive=True):
    for r in pq.ParquetFile(f).read().to_pylist():
        rows[r["run_id"], r["slot_start"].strftime("%Y-%m-%dT%H:%MZ"), r["region_cell"]] = r
bad = checks = 0
for n in names:
    for slot, cells in exp[n].items():
        for cell, want in cells.items():
            got = rows[run(n), slot.split()[1], cell.split()[-1]]
            # a bare number is the count of the fixture's single event in that cell
            for k, v in (want.items() if isinstance(want, dict) else [("n_1d_delta", want)]):
                g = got[k.replace("_delta", "")]
                checks += 1; bad += g != v
                print("PASS" if g == v else "FAIL", n, slot, cell, k, "want", v, "got", g)
print(f"{checks - bad}/{checks} passed")
sys.exit(bool(bad))
