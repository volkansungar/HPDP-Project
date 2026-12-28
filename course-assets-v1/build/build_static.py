"""regions.geojson, cities.csv, faults.geojson (CGS) and fault_km per cell.

Faults: California Geological Survey Fault Activity Map, ArcGIS FeatureServer,
layer 21 'Quaternary Faults' (falls back to 17), queried as JSON inside the
project bounding box and converted to GeoJSON lines (WGS84)."""
import csv
import json
import os

from common import DATA, LAT0, LAT1, LON0, LON1, STEP, SESSION, cell_id

FAULTS_URL = "https://gis.conservation.ca.gov/server/rest/services/CGS/FaultActivityMapCA/FeatureServer"

# City-centre coordinates (approximate, WGS84). Lead time is computed to these points.
CITIES = [
    ("Ridgecrest", 35.6225, -117.6709), ("Trona", 35.7627, -117.3728), ("Barstow", 34.8958, -117.0173),
    ("Bakersfield", 35.3733, -119.0187), ("Lancaster", 34.6868, -118.1542),
    ("San Bernardino", 34.1083, -117.2898), ("Los Angeles", 34.0522, -118.2437), ("Las Vegas", 36.1699, -115.1398),
]


def regions():
    feats = []
    la = LAT0
    while la < LAT1 - 1e-9:
        lo = LON0
        while lo < LON1 - 1e-9:
            feats.append({"type": "Feature", "properties": {"region_cell": f"{la:.1f}_{lo:.1f}"},
                          "geometry": {"type": "Polygon", "coordinates": [[[lo, la], [lo + STEP, la], [lo + STEP, la + STEP],
                                                                           [lo, la + STEP], [lo, la]]]}})
            lo += STEP
        la += STEP
    return {"type": "FeatureCollection", "features": feats}


def fetch_faults():
    for layer in (21, 17):
        feats, offset = [], 0
        while True:
            r = SESSION.get(f"{FAULTS_URL}/{layer}/query", params={
                "where": "1=1", "outFields": "*", "f": "json", "outSR": 4326, "returnGeometry": "true",
                "geometry": f"{LON0},{LAT0},{LON1},{LAT1}", "geometryType": "esriGeometryEnvelope", "inSR": 4326,
                "spatialRel": "esriSpatialRelIntersects", "resultOffset": offset, "resultRecordCount": 1000}, timeout=120)
            r.raise_for_status()
            j = r.json()
            if "error" in j:
                break
            for f in j.get("features", []):
                paths = f.get("geometry", {}).get("paths", [])
                if paths:
                    feats.append({"type": "Feature", "properties": f.get("attributes", {}),
                                  "geometry": {"type": "MultiLineString", "coordinates": paths}})
            if not j.get("exceededTransferLimit") or not j.get("features"):
                break
            offset += len(j["features"])
        if feats:
            print(f"faults: layer {layer}, {len(feats)} features")
            return {"type": "FeatureCollection", "features": feats}
    raise RuntimeError("no fault features returned")


def fault_km_per_cell(faults):
    """Length of fault lines inside each cell, by splitting segments at 0.01 degree steps."""
    from seismohelpers import distance_km
    km = {}
    for f in faults["features"]:
        for path in f["geometry"]["coordinates"]:
            for (x1, y1), (x2, y2) in zip(path, path[1:]):
                n = max(1, int(max(abs(x2 - x1), abs(y2 - y1)) / 0.01))
                for i in range(n):
                    ax, ay = x1 + (x2 - x1) * i / n, y1 + (y2 - y1) * i / n
                    bx, by = x1 + (x2 - x1) * (i + 1) / n, y1 + (y2 - y1) * (i + 1) / n
                    c = cell_id((ay + by) / 2, (ax + bx) / 2)
                    if c:
                        km[c] = km.get(c, 0.0) + distance_km(ay, ax, by, bx)
    return km


if __name__ == "__main__":
    reg = regions()
    with open(os.path.join(DATA, "cities.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["city", "lat", "lon"])
        w.writerows(CITIES)
    faults = fetch_faults()
    with open(os.path.join(DATA, "faults.geojson"), "w") as f:
        json.dump(faults, f)
    km = fault_km_per_cell(faults)
    for ft in reg["features"]:
        ft["properties"]["fault_km"] = round(km.get(ft["properties"]["region_cell"], 0.0), 2)
    with open(os.path.join(DATA, "regions.geojson"), "w") as f:
        json.dump(reg, f)
    print("regions:", len(reg["features"]), "cells; cells with faults:", sum(1 for v in km.values() if v > 0))
