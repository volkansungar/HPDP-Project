"""Parallel, resumable download of the 14-day waveforms into the producer's cache.

Order: M7.1 Dev day first, then other Dev files, then the rest. Re-run to resume."""
import concurrent.futures as cf
import csv
import os
import sys
import time
import urllib.request

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "course-assets-v1")
S3 = "https://scedc-pds.s3.us-west-2.amazonaws.com"
CACHE = os.path.join(ROOT, ".cache", "waveforms")
WORKERS = int(sys.argv[1]) if len(sys.argv) > 1 else 12


def get(key):
    path = os.path.join(CACHE, os.path.basename(key))
    if os.path.exists(path):
        return 0
    for attempt in range(5):
        try:
            with urllib.request.urlopen(f"{S3}/{key}", timeout=60) as r:
                want, body = int(r.headers["Content-Length"]), r.read()
            if len(body) != want:
                raise IOError(f"short read {len(body)}/{want}")
            with open(path + ".part", "wb") as f:
                f.write(body)
            os.replace(path + ".part", path)
            return len(body)
        except Exception as e:
            err = e
            time.sleep(2 ** attempt)
    raise IOError(f"{key}: {err}")


def main():
    os.makedirs(CACHE, exist_ok=True)
    data = os.path.join(ROOT, "data")
    dev = {s["seed_id"] for s in csv.DictReader(open(os.path.join(data, "stations.csv"))) if s["dev_tier"] == "yes"}
    rows = [r for r in csv.DictReader(open(os.path.join(data, "manifest.csv"))) if r["status"] != "missing"]
    rows.sort(key=lambda r: (not (r["seed_id"] in dev and r["date"] == "2019-07-06"), r["seed_id"] not in dev, r["date"]))
    t0, total, failed = time.time(), 0, 0
    with cf.ThreadPoolExecutor(WORKERS) as ex:
        futs = [ex.submit(get, r["s3_key"]) for r in rows]
        for i, f in enumerate(cf.as_completed(futs), 1):
            try:
                total += f.result()
            except Exception as e:
                failed += 1
                print("FAILED", e, flush=True)
            print(f"{i}/{len(rows)} files, {total / 1e6:.0f} MB, {total / 1e6 / (time.time() - t0):.2f} MB/s", flush=True)
    print(f"DONE failed={failed}", flush=True)
    sys.exit(1 if failed else 0)


main()
