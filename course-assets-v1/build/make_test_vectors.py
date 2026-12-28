"""Generate test_vectors/*.json from the Python reference implementation.

Inputs are synthetic and deterministic (a fixed linear congruential generator,
so no library random state is involved). The Java twin reads the same files
and must match within the stated tolerance."""
import json
import math
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "seismohelpers", "python"))
import seismohelpers as sh  # noqa: E402

OUT = os.path.join(HERE, "..", "test_vectors")
os.makedirs(OUT, exist_ok=True)


def lcg(seed):
    x = seed
    while True:
        x = (1103515245 * x + 12345) % 2 ** 31
        yield x / 2 ** 31 - 0.5


def noise(n, amp, seed):
    g = lcg(seed)
    return [amp * next(g) for _ in range(n)]


def dump(name, obj):
    with open(os.path.join(OUT, name), "w") as f:
        json.dump(obj, f, indent=1)


# 1. band-pass, fed in uneven pieces: output must equal one-shot filtering
x = [1000 * math.sin(2 * math.pi * 5 * i / 100) + 300 * math.sin(2 * math.pi * 0.2 * i / 100)
     + (5000 if i == 400 else 0) for i in range(1000)]
pieces = [200, 1, 299, 500]
st = sh.bandpass_init()
y = []
k = 0
for p in pieces:
    y += sh.bandpass(x[k:k + p], st)
    k += p
dump("bandpass.json", {"description": "butter(2,[1,20],fs=100) as SOS, DF2T; feed input in the given pieces",
                       "tolerance_rel": 1e-9, "input": x, "pieces": pieces, "expected": y})

# 2. recursive STA/LTA and triggers: 40 s noise, 3 s burst, 20 s noise
sig = noise(4000, 100.0, 7) + [3000.0 * math.sin(2 * math.pi * 8 * i / 100) for i in range(300)] + noise(2000, 100.0, 11)
st = sh.stalta_init()
ratios = []
events = []
t0 = 1562383200000  # 2019-07-06T03:20:00Z
k = 0
for p in [2000, 500, 1500, 2300]:
    r = sh.recursive_stalta(sig[k:k + p], st)
    events += sh.triggers(r, st, t0 + k * 10)
    ratios += r
    k += p
dump("stalta.json", {"description": "recursive STA 1 s / LTA 30 s at 100 Hz, ratio 0 during the first 3000 samples; "
                                    "ON > 4.0, OFF < 1.5; first sample at t0_ms, 10 ms per sample",
                     "tolerance_rel": 1e-9, "t0_ms": t0, "input": sig, "pieces": [2000, 500, 1500, 2300],
                     "expected_ratios": ratios,
                     "expected_events": [{"kind": e[0], "time_ms": e[1], "ratio": e[2]} for e in events]})

# 3. Pd and tau_c on 3 s windows of synthetic velocity (m/s)
cases = []
for f, a in [(1.0, 1e-4), (3.0, 1e-4), (0.5, 5e-4)]:
    v = [a * math.sin(2 * math.pi * f * i / 100) * (i / 300) for i in range(300)]
    pd, tc = sh.pd_tauc(v)
    cases.append({"freq_hz": f, "velocity": v, "expected_pd_m": pd, "expected_tauc_s": tc})
dump("pd_tauc.json", {"description": "demean, integrate, high-pass 0.075 Hz; Pd = max|u|, tau_c = 2*pi*sqrt(int u^2 / int du^2)",
                      "tolerance_rel": 1e-9, "cases": cases})

# 4. distances
pairs = [[35.770, -117.599, 35.8157, -117.5975], [35.770, -117.599, 34.0522, -118.2437],
         [35.705, -117.504, 36.1699, -115.1398]]
dump("distance.json", {"description": "haversine on a 6371 km sphere", "tolerance_rel": 1e-12,
                       "cases": [{"a": p[:2], "b": p[2:], "expected_km": sh.distance_km(*p)} for p in pairs]})

# 5. counts to velocity
dump("counts_to_velocity.json", {"description": "counts / InstrumentSensitivity", "tolerance_rel": 1e-12,
                                 "sensitivity": 626839000.0, "input": [0, 1, -12345, 626839000],
                                 "expected": sh.counts_to_velocity([0, 1, -12345, 626839000], 626839000.0)})
print("written to", os.path.abspath(OUT))
