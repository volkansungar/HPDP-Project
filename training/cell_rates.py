"""Long-term rates per cell from the final catalog of 2000-2017 (the training years only), plus the last M>=3
known at 2019-06-04, where the live catalog topic starts. Output: resources/models/cells_v1.json"""
import json, os, sys
R = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, os.path.join(R, "course-assets-v1", "scorer"))
import scorer as s
A = os.path.join(R, "course-assets-v1", "data")
T0, T1, WARM = s.ms("2000-01-01T00:00:00Z"), s.ms("2018-01-01T00:00:00Z"), s.ms("2019-06-04T00:00:00Z")
days = (T1 - T0) / s.DAY
cells = {f["properties"]["region_cell"]: {"fault_km": f["properties"]["fault_km"], "m3": 0, "m15": 0, "last_m3_ms": None}
         for f in json.load(open(f"{A}/regions.geojson"))["features"]}
for e in s.final_catalog(A).values():
    c = cells.get(s.cell_id(e["lat"], e["lon"]))
    if c and T0 <= e["origin_ms"] < T1:
        c["m15"] += e["magnitude"] >= 1.5
        c["m3"] += e["magnitude"] >= 3
for e in s.final_catalog(A, WARM - 1).values():   # versions published before the live topic starts
    c = cells.get(s.cell_id(e["lat"], e["lon"]))
    if c and e["magnitude"] >= 3:
        c["last_m3_ms"] = max(c["last_m3_ms"] or 0, e["origin_ms"])
out = {k: {"fault_km": c["fault_km"], "m3_per_day": c["m3"] / days, "m15_per_week": c["m15"] / days * 7,
           "last_m3_ms": c["last_m3_ms"]} for k, c in cells.items()}
json.dump(out, open(f"{R}/app/src/main/resources/models/cells_v1.json", "w"), indent=1)
print(len(out), "cells; without any M>=3 in 2000-2017:", sum(c["m3"] == 0 for c in cells.values()))
