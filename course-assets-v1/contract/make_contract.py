"""Write the output contract: one Avro schema per Avro table and Hive DDL for all six.

Contract rules (also in CONTRACT.md):
- names and the listed columns are fixed; extra columns are allowed;
- times are epoch milliseconds (BIGINT) unless stated;
- every row carries run_id; partition columns as listed;
- predictions: model_name 'forecast_m3_7d' (UC3, entity_id = region_cell, event_ms = slot start)
  and 'eew_magnitude' (UC4, entity_id = candidate_id, event_ms = first trigger time)."""
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))

L, D, S, B, I = "long", "double", "string", "boolean", "int"
NS = "edu.hpdp.seismic"
TABLES = {
    "triggers_avro": {"partitions": ["rule_version", "dt"], "fields": [
        ("run_id", S), ("trigger_id", S), ("seed_id", S), ("kind", S), ("trigger_event_ms", L), ("peak_ratio", D),
        ("emitted_wall_ms", L)]},
    "candidates_avro": {"partitions": ["rule_version", "dt"], "fields": [
        ("run_id", S), ("candidate_id", S), ("state", S), ("first_trigger_event_ms", L),
        ("stations", {"type": "array", "items": S}), ("catalog_event_id", ["null", S]), ("catalog_version", ["null", I])]},
    "station_health_avro": {"partitions": ["dt"], "fields": [
        ("run_id", S), ("seed_id", S), ("minute_event_ms", L), ("chunks", I), ("duplicates", I), ("chunks_too_late", I),
        ("gap_seconds", D), ("mean_delay_ms", L)]},
    "predictions_avro": {"partitions": ["model_name", "model_version", "dt"], "fields": [
        ("run_id", S), ("entity_id", S), ("features", {"type": "map", "values": D}), ("prediction", D),
        ("baseline", ["null", D]), ("alerted", ["null", B]), ("is_warmup", B), ("event_ms", L),
        ("third_chunk_arrival_wall_ms", ["null", L]), ("ready_wall_ms", ["null", L]), ("emitted_wall_ms", L)]},
}
PARQUET = {
    "region_profiles_pq": {"partitions": ["rule_version", "dt"], "columns": [
        ("run_id", "STRING"), ("region_cell", "STRING"), ("slot_start", "TIMESTAMP"), ("n_1d", "INT"), ("n_7d", "INT"),
        ("n_30d", "INT"), ("n_m3_30d", "INT"), ("max_mag_7d", "DOUBLE"), ("hours_since_m3", "DOUBLE"),
        ("rate_ratio_7d", "DOUBLE"), ("fault_km", "DOUBLE")]},
    "experiment_runs": {"partitions": [], "columns": [
        ("run_id", "STRING"), ("track", "STRING"), ("run_kind", "STRING"), ("assets_version", "STRING"),
        ("code_commit", "STRING"), ("rule_version", "STRING"), ("feature_version", "STRING"), ("model_versions", "STRING"),
        ("source_offsets", "STRING"), ("replay_speed", "STRING"), ("replay_offset_ms", "BIGINT"),
        ("reorder_lateness_ms", "BIGINT"), ("start_time", "TIMESTAMP"), ("end_time", "TIMESTAMP")]},
}
HIVE_T = {L: "BIGINT", D: "DOUBLE", S: "STRING", B: "BOOLEAN", I: "INT"}


def hive_type(t):
    if isinstance(t, list):
        return hive_type([x for x in t if x != "null"][0])
    if isinstance(t, dict):
        return "ARRAY<STRING>" if t["type"] == "array" else "MAP<STRING,DOUBLE>"
    return HIVE_T[t]


os.makedirs(os.path.join(HERE, "avro"), exist_ok=True)
ddl = ["-- Seismic Pulse output contract, Hive 4. Locations follow /seismic/<live|bounded>/<table>/."]
for name, t in TABLES.items():
    schema = {"type": "record", "name": name, "namespace": NS,
              "fields": [{"name": n, "type": ty} | ({"default": None} if isinstance(ty, list) else {}) for n, ty in t["fields"]]}
    with open(os.path.join(HERE, "avro", f"{name}.avsc"), "w") as f:
        json.dump(schema, f, indent=1)
    cols = ",\n  ".join(f"{n} {hive_type(ty)}" for n, ty in t["fields"])
    parts = ", ".join(f"{p} STRING" for p in t["partitions"])
    ddl.append(f"CREATE EXTERNAL TABLE {name} (\n  {cols})\nPARTITIONED BY ({parts})\nSTORED AS AVRO\n"
               f"LOCATION '/seismic/live/{name}/';")
for name, t in PARQUET.items():
    cols = ",\n  ".join(f"{n} {ty}" for n, ty in t["columns"])
    part = f"\nPARTITIONED BY ({', '.join(p + ' STRING' for p in t['partitions'])})" if t["partitions"] else ""
    ddl.append(f"CREATE EXTERNAL TABLE {name} (\n  {cols}){part}\nSTORED AS PARQUET\nLOCATION '/seismic/bounded/{name}/';")
with open(os.path.join(HERE, "contract.hql"), "w") as f:
    f.write("\n\n".join(ddl) + "\n")
print("contract written")
