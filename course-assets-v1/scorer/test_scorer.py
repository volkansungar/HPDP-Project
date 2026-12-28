"""Self-test of the scorer on a tiny hand-made run (no network)."""
import csv
import json
import os
import subprocess
import sys
import tempfile

import fastavro

HERE = os.path.dirname(os.path.abspath(__file__))
CONTRACT = os.path.join(HERE, "..", "contract", "avro")
T = 1562383193040  # 2019-07-06T03:19:53.040Z (M7.1 origin)


def w_avro(root, table, part, rows):
    schema = fastavro.parse_schema(json.load(open(os.path.join(CONTRACT, f"{table}.avsc"))))
    d = os.path.join(root, "seismic", "live", table, *[f"{k}={v}" for k, v in part.items()])
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "part-0.avro"), "wb") as f:
        fastavro.writer(f, schema, rows)


def main():
    tmp = tempfile.mkdtemp()
    assets, export = os.path.join(tmp, "assets"), os.path.join(tmp, "export")
    os.makedirs(assets)
    with open(os.path.join(assets, "stations.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["seed_id", "station", "lat", "lon", "elevation_m", "sampling_rate", "sensitivity_counts_per_m_s", "distance_to_m71_km", "dev_tier"])
        w.writerow(["CI.CLC..HHZ", "CLC", 35.81574, -117.59751, 775, 100, 627369000, 5.1, "yes"])
        w.writerow(["CI.TOW2..HHZ", "TOW2", 35.80856, -117.76488, 685, 100, 626839000, 15.6, "yes"])
    with open(os.path.join(assets, "manifest.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["seed_id", "date", "doy", "s3_key", "status", "sampling_rate", "gap_seconds", "n_gaps", "max_gap_seconds", "overlap_seconds"])
        for s in ("CI.CLC..HHZ", "CI.TOW2..HHZ"):
            w.writerow([s, "2019-07-06", 187, "k", "complete", 100, 0, 0, 0, 0])
    with open(os.path.join(assets, "picks_2019-07-04_17.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["event_id", "seed_id", "phase", "pick_ms", "weight", "distance_km", "event_magnitude", "origin_ms"])
        w.writerow(["38457511", "CI.CLC..HHZ", "P", T + 628, 0.8, 5.14, 7.1, T])
        w.writerow(["38457511", "CI.TOW2..HHZ", "P", T + 3088, 0.8, 15.54, 7.1, T])
        w.writerow(["999", "CI.CLC..HHZ", "P", T + 600_000, 0.8, 9, 1.2, T + 599_000])
    with open(os.path.join(assets, "catalog_feed.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["available_at", "event_id", "version", "origin_time", "lat", "lon", "depth_km", "magnitude", "mag_type", "is_slot_tick"])
        w.writerow(["2019-07-06T03:25:00.000Z", "38457511", 1, "2019-07-06T03:19:53.040Z", 35.78, -117.61, 9, 6.8, "l", "false"])
        w.writerow(["2019-07-06T10:00:00.000Z", "38457511", 2, "2019-07-06T03:19:53.040Z", 35.770, -117.599, 8.0, 7.1, "w", "false"])
        w.writerow(["2019-07-06T03:40:00.000Z", "999", 1, "2019-07-06T03:29:52.040Z", 35.8, -117.6, 5, 1.2, "l", "false"])
    with open(os.path.join(assets, "cities.csv"), "w", newline="") as f:
        f.write("city,lat,lon\nLos Angeles,34.0522,-118.2437\n")
    w_avro(export, "triggers_avro", {"rule_version": "v1", "dt": "2019-07-06"}, [
        {"run_id": "r1", "trigger_id": "a", "seed_id": "CI.CLC..HHZ", "kind": "TRIGGER_ON", "trigger_event_ms": T + 700, "peak_ratio": 9.0, "emitted_wall_ms": 1},
        {"run_id": "r1", "trigger_id": "b", "seed_id": "CI.TOW2..HHZ", "kind": "TRIGGER_ON", "trigger_event_ms": T + 3200, "peak_ratio": 9.0, "emitted_wall_ms": 1},
        {"run_id": "r1", "trigger_id": "c", "seed_id": "CI.TOW2..HHZ", "kind": "TRIGGER_ON", "trigger_event_ms": T + 50_000, "peak_ratio": 4.2, "emitted_wall_ms": 1}])
    w_avro(export, "candidates_avro", {"rule_version": "v1", "dt": "2019-07-06"}, [
        {"run_id": "r1", "candidate_id": "c1", "state": "PRELIMINARY", "first_trigger_event_ms": T + 700, "stations": ["CI.CLC..HHZ"], "catalog_event_id": None, "catalog_version": None},
        {"run_id": "r1", "candidate_id": "c1", "state": "MATCHED", "first_trigger_event_ms": T + 700, "stations": ["CI.CLC..HHZ", "CI.TOW2..HHZ"], "catalog_event_id": "38457511", "catalog_version": 1},
        {"run_id": "r1", "candidate_id": "c2", "state": "DISCARDED", "first_trigger_event_ms": T + 50_000, "stations": ["CI.TOW2..HHZ"], "catalog_event_id": None, "catalog_version": None}])
    w_avro(export, "station_health_avro", {"dt": "2019-07-06"}, [
        {"run_id": "r1", "seed_id": "CI.CLC..HHZ", "minute_event_ms": T, "chunks": 30, "duplicates": 1, "chunks_too_late": 0, "gap_seconds": 0.0, "mean_delay_ms": 20}])
    w_avro(export, "predictions_avro", {"model_name": "eew_magnitude", "model_version": "m1", "dt": "2019-07-06"}, [
        {"run_id": "r1", "entity_id": "c1", "features": {"mean_log_pd": -2.0}, "prediction": 6.3, "baseline": None, "alerted": True,
         "is_warmup": False, "event_ms": T + 700, "third_chunk_arrival_wall_ms": 10_000, "ready_wall_ms": 10_500, "emitted_wall_ms": 10_620}])
    # UC3: three mature forecasts for the Ridgecrest cell in 2019 and one pending (too close to the feed end)
    D = 86_400_000
    w_avro(export, "predictions_avro", {"model_name": "forecast_m3_7d", "model_version": "f1", "dt": "2019-07-06"}, [
        {"run_id": "r1", "entity_id": "35.5_-118.0", "features": {}, "prediction": 0.8, "baseline": 0.1, "alerted": None,
         "is_warmup": False, "event_ms": T - 1000, "third_chunk_arrival_wall_ms": None, "ready_wall_ms": None, "emitted_wall_ms": 1},
        {"run_id": "r1", "entity_id": "35.5_-118.0", "features": {}, "prediction": 0.3, "baseline": 0.1, "alerted": None,
         "is_warmup": False, "event_ms": T + 10 * D, "third_chunk_arrival_wall_ms": None, "ready_wall_ms": None, "emitted_wall_ms": 1},
        {"run_id": "r1", "entity_id": "34.0_-118.5", "features": {}, "prediction": 0.05, "baseline": 0.1, "alerted": None,
         "is_warmup": False, "event_ms": T - 1000, "third_chunk_arrival_wall_ms": None, "ready_wall_ms": None, "emitted_wall_ms": 1},
        {"run_id": "r1", "entity_id": "35.5_-118.0", "features": {}, "prediction": 0.5, "baseline": 0.1, "alerted": None,
         "is_warmup": False, "event_ms": 1578700800000, "third_chunk_arrival_wall_ms": None, "ready_wall_ms": None, "emitted_wall_ms": 1},
        {"run_id": "r1", "entity_id": "35.5_-118.0", "features": {}, "prediction": 0.9, "baseline": 0.1, "alerted": None,
         "is_warmup": True, "event_ms": T - 2000, "third_chunk_arrival_wall_ms": None, "ready_wall_ms": None, "emitted_wall_ms": 1}])
    import pyarrow as pa
    import pyarrow.parquet as pq
    d = os.path.join(export, "seismic", "bounded", "experiment_runs")
    os.makedirs(d)
    pq.write_table(pa.table({"run_id": ["r1"], "replay_speed": ["1"], "replay_offset_ms": [10_000 - (T + 700) - 4000]}), os.path.join(d, "part-0.parquet"))
    out = subprocess.run([sys.executable, os.path.join(HERE, "scorer.py"), "--export", export, "--assets", assets, "--run-id", "r1",
                          "--uc", "1,2,3,4", "--start", "2019-07-06T00:00:00Z", "--end", "2019-07-07T00:00:00Z"],
                         capture_output=True, text=True, check=True)
    r = json.loads(out.stdout)
    assert r["uc1"]["matched"] == 2 and r["uc1"]["triggers"] == 3 and r["uc1"]["picks"] == 3, r["uc1"]
    assert r["uc2"]["matched_rate"] == 1.0 and abs(r["uc2"]["discarded_share"] - 0.5) < 1e-9, r["uc2"]
    u4 = r["uc4"]["m1"]
    assert u4["hits"] == 1 and u4["false_alarms"] == 0 and abs(u4["mae_magnitude"] - 0.8) < 1e-9, u4
    assert u4["scoring_latency_ms"]["median"] == 120 and u4["end_to_end_latency_ms"]["median"] == 620, u4
    # labels: M7.1 (final M7.1) is in (t, t+7d] for the first forecast only -> y = 1, 0, 0; the 2020-01-11 one is pending
    u3 = r["uc3"]["f1/2019"]
    want = ((0.8 - 1) ** 2 + 0.3 ** 2 + 0.05 ** 2) / 3
    base = ((0.1 - 1) ** 2 + 0.1 ** 2 + 0.1 ** 2) / 3
    assert u3["n"] == 3 and u3["pending_label"] == 0 and abs(u3["brier"] - want) < 1e-12, u3
    assert abs(u3["brier_skill"] - (1 - want / base)) < 1e-12, u3
    print(json.dumps(r, indent=1)[:1500])
    print("SCORER SELF-TEST PASSED")


if __name__ == "__main__":
    main()
