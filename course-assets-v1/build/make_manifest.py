"""Write data/manifest.csv and data/stations.csv from the 2026-10-27 archive scan.

The scan (run in a browser against s3://scedc-pds) listed every HHZ day file
of the selected stations for 2019 DOY 185-198, read every miniSEED record
header, and measured gaps (> 1.5 samples) and overlaps (duplicate data).
Files not listed in ANOMALIES had no gap and no overlap over the whole UTC day.
Station coordinates and sensitivities come from the SCEDC FDSN station service
(CI network, HHZ, epoch covering 2019-07-04..2019-07-18)."""
import csv
import os
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "..", "data")
os.makedirs(OUT, exist_ok=True)

# station, lat, lon, elevation_m, sensitivity (counts per m/s), distance to the M7.1 epicentre (km)
STATIONS = """CLC 35.81574 -117.59751 775 627369000 5.1
TOW2 35.80856 -117.76488 685 626839000 15.6
SRT 35.69235 -117.75051 667 629865078.514985 16.2
WRC2 35.9479 -117.65038 943 629865000 20.3
JRC2 35.98249 -117.80885 1469 790478659.424987 30.3
SLA 35.89095 -117.28332 1174 616481000 31.5
WBM 35.60839 -117.89049 892 314768000 31.9
WCS2 36.02521 -117.76526 1143 626839000 32.1
LRL 35.47954 -117.68212 1340 628185000 33.2
MPM 36.05799 -117.48901 1839 627368612.812223 33.5
CCC 35.52495 -117.36453 670 627368612.812223 34.5
WMF 36.11758 -117.85486 1537.4 626506000 45.0
WBS 35.53664 -118.14035 1927 629865000 55.4
DAW 36.27148 -117.59214 1477.4 314768000 55.8
WOR 35.69563 -118.24246 795 637088000 58.7
DTP 35.26742 -117.84581 908 627368612.812223 60.2
WHF 35.69513 -118.35183 859 629865000 68.5
CCA 35.15252 -118.01649 710 626838832.155909 78.4
ISA 35.66278 -118.47403 873 5447580000 79.9
CWC 36.43988 -118.08016 1595 629865000 86.1
WAS2 35.7377 -118.55743 1828 624238000 86.6
HAR 35.0114 -117.29909 620 629865078.514985 88.6
CGO 36.5504 -117.80295 2795 630701000 88.7
GSC 35.30177 -116.80574 1000 3853100000 88.7
TEH 35.2913 -118.42079 846 624238000 91.5
LMR2 34.93439 -117.69629 964 627369000 93.3
HYS 34.86532 -117.56975 833 624238000 100.6
FUR 36.46719 -116.86322 -38 623986337.782178 101.9
EDW2 34.8811 -117.99388 772 627345618.200925 105.1
LDR 34.9906 -118.34156 1121 629865000 109.7
RRX 34.87499 -116.99681 676.213623 624238051.790602 113.5
TPO 34.87883 -118.22864 769 629865000 114.4
SPG2 36.20057 -118.76624 627 629865000 115.4
AVM 35.06562 -116.61549 708.5 314768000 118.6
SHO 35.8996 -116.27515 451 629865000 120.2
FDR 35.64262 -118.93433 350 314768000 121.4
SBB2 34.68844 -117.82424 825 629865000 122.0
FOX2 34.7339 -118.24046 719.74707 626838832.155909 129.1
POR 36.10368 -119.00343 198 314768280.218174 131.8
ARV 35.1269 -118.83009 258 624238051.790602 132.5"""

# station|doy -> (gap_s, n_gaps, max_gap_s, overlap_s) or "MISSING"
ANOMALIES = {
    "CLC|192": (83007, 1, 83007, 0), "CLC|193": "MISSING", "CLC|194": "MISSING", "CLC|195": "MISSING",
    "CLC|196": (71732, 1, 71732, 15), "WRC2|187": (22854, 2444, 119, 0), "WRC2|188": (15959, 2362, 211, 0),
    "WRC2|189": (2270, 519, 83, 0), "WRC2|196": (10.7, 1, 10.7, 0), "JRC2|185": (0, 0, 0, 7.1),
    "JRC2|189": (0, 0, 0, 0.7), "WCS2|187": (22474, 2345, 144, 0), "WCS2|188": (17724, 2425, 145, 0),
    "MPM|185": (319, 1, 319, 0), "MPM|186": (435, 1, 435, 0), "MPM|187": (1662, 5, 1286, 0),
    "MPM|188": (2091, 8, 775, 0), "MPM|189": (704, 5, 638, 0), "MPM|192": (125, 1, 125, 0),
    "MPM|193": (386, 1, 386, 0), "MPM|195": (437, 1, 437, 0), "DAW|196": (3.2, 1, 3.2, 0),
    "WOR|196": (0, 0, 0, 22.7), "CCA|196": (0, 0, 0, 63.8), "GSC|196": (0, 0, 0, 25.4),
    "TEH|187": (0, 0, 0, 1.1), "TEH|188": (0, 0, 0, 17.1), "TEH|193": (0, 0, 0, 19.2),
    "TEH|194": (0, 0, 0, 49), "TEH|195": (0, 0, 0, 27.1), "LMR2|196": (3, 1, 3, 0),
    "LMR2|197": (42264, 137, 6300, 0), "LMR2|198": (37050, 168, 4106, 0), "LDR|196": (3.9, 1, 3.9, 0),
    "AVM|193": (1099, 10, 207, 304.2), "AVM|194": (4155, 32, 256, 745.6), "AVM|195": (490, 5, 99, 133.5),
    "AVM|196": (1281, 13, 101, 0), "SBB2|198": (0, 0, 0, 72),
}
DEV_TIER = ["CLC", "TOW2", "SRT", "JRC2", "SLA"]  # complete, gap-free on 2019-07-06 (DOY 187)

with open(os.path.join(OUT, "stations.csv"), "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["seed_id", "station", "lat", "lon", "elevation_m", "sampling_rate", "sensitivity_counts_per_m_s",
                "distance_to_m71_km", "dev_tier"])
    for line in STATIONS.splitlines():
        s, lat, lon, el, sens, km = line.split()
        w.writerow([f"CI.{s}..HHZ", s, lat, lon, el, 100, sens, km, "yes" if s in DEV_TIER else "no"])

rows = 0
with open(os.path.join(OUT, "manifest.csv"), "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["seed_id", "date", "doy", "s3_key", "status", "sampling_rate", "gap_seconds", "n_gaps",
                "max_gap_seconds", "overlap_seconds"])
    for line in STATIONS.splitlines():
        s = line.split()[0]
        for doy in range(185, 199):
            d = date(2019, 1, 1) + timedelta(days=doy - 1)
            key = f"continuous_waveforms/2019/2019_{doy}/CI{s.ljust(5, '_')}HHZ___2019{doy}.ms"
            a = ANOMALIES.get(f"{s}|{doy}")
            if a == "MISSING":
                w.writerow([f"CI.{s}..HHZ", d.isoformat(), doy, "", "missing", 100, 86400, 1, 86400, 0])
            else:
                g, n, mx, ov = a if a else (0, 0, 0, 0)
                status = "complete" if g == 0 and ov == 0 else ("gaps" if ov == 0 else ("overlaps" if g == 0 else "gaps+overlaps"))
                w.writerow([f"CI.{s}..HHZ", d.isoformat(), doy, key, status, 100, g, n, mx, ov])
            rows += 1
print("manifest rows:", rows)
