"""Shared helpers for the build scripts (run on a machine with internet access)."""
import os
import sys
import time

import requests

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, ".."))
DATA = os.path.join(ROOT, "data")
CACHE = os.path.join(ROOT, ".cache")
os.makedirs(DATA, exist_ok=True)
os.makedirs(CACHE, exist_ok=True)
sys.path.insert(0, os.path.join(ROOT, "seismohelpers", "python"))

S3 = "https://scedc-pds.s3.us-west-2.amazonaws.com"
SESSION = requests.Session()

# Region grid: 0.5 degree cells over 32-37N, 114-121W (10 x 14 = 140 cells)
LAT0, LAT1, LON0, LON1, STEP = 32.0, 37.0, -121.0, -114.0, 0.5
RIDGECREST = (35.770, -117.599)  # M7.1 epicentre, SCEDC catalog


def cell_id(lat, lon):
    """'35.5_-117.5' = the cell whose south-west corner is 35.5N, 117.5W; None outside the grid."""
    if not (LAT0 <= lat < LAT1 and LON0 <= lon < LON1):
        return None
    la = LAT0 + int((lat - LAT0) // STEP) * STEP
    lo = LON0 + int((lon - LON0) // STEP) * STEP
    return f"{la:.1f}_{lo:.1f}"


def get(url, headers=None, tries=5, binary=True):
    for i in range(tries):
        try:
            r = SESSION.get(url, headers=headers or {}, timeout=60)
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.content if binary else r.text
        except requests.RequestException:
            if i == tries - 1:
                raise
            time.sleep(2 ** i)


def cached(name, url):
    """Download url once into .cache/name; return bytes (None on 404)."""
    path = os.path.join(CACHE, name)
    if os.path.exists(path):
        with open(path, "rb") as f:
            return f.read()
    b = get(url)
    if b is not None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(b)
    return b


def s3_list(prefix):
    import re
    keys, token = [], None
    while True:
        url = f"{S3}/?list-type=2&prefix={prefix}" + (f"&continuation-token={requests.utils.quote(token)}" if token else "")
        t = get(url, binary=False)
        keys += re.findall(r"<Key>([^<]+)</Key>", t)
        m = re.search(r"<NextContinuationToken>([^<]+)</NextContinuationToken>", t)
        if not m:
            return keys
        token = m.group(1)


def doy_of(y, m, d):
    from datetime import date
    return (date(y, m, d) - date(y, 1, 1)).days + 1
