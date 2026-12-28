"""Signal processing used by UC1 and UC4.

Every function here has a twin in the Java package edu.hpdp.seismo and both
must reproduce test_vectors/*.json. State objects are plain and small so that
stream engines can keep them in keyed state and checkpoint them.

All filters are fixed for 100 Hz HHZ data. Coefficients are second-order
sections (b0, b1, b2, a0=1, a1, a2) computed once with
scipy.signal.butter and frozen here so that Python and Java agree bit for bit.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import List, Sequence, Tuple

SAMPLING_RATE = 100.0

# butter(2, [1, 20], btype="band", fs=100, output="sos")
BANDPASS_SOS: Tuple[Tuple[float, ...], ...] = (
    (0.1906166000974976, 0.3812332001949952, 0.1906166000974976, 1.0, -0.42353116456830175, 0.2257098675420977),
    (1.0, -2.0, 1.0, 1.0, -1.9115512375082104, 0.9156533004832735),
)
# butter(2, 0.075, btype="high", fs=100, output="sos")
HIGHPASS_SOS: Tuple[Tuple[float, ...], ...] = (
    (0.9966733832723361, -1.9933467665446722, 0.9966733832723361, 1.0, -1.9933357001352032, 0.9933578329541415),
)

STA_SECONDS = 1.0
LTA_SECONDS = 30.0
TRIGGER_ON = 4.0
TRIGGER_OFF = 1.5


@dataclass
class SosState:
    """Direct-form II transposed state, two numbers per section."""
    z: List[List[float]] = field(default_factory=list)


def sos_init(sos: Sequence[Sequence[float]]) -> SosState:
    return SosState(z=[[0.0, 0.0] for _ in sos])


def sos_filter(sos: Sequence[Sequence[float]], x: Sequence[float], state: SosState) -> List[float]:
    """Filter x, updating state in place. Feeding a signal in pieces gives the
    same output as feeding it at once."""
    y = list(map(float, x))
    for k, (b0, b1, b2, _a0, a1, a2) in enumerate(sos):
        z0, z1 = state.z[k]
        for i, xi in enumerate(y):
            yi = b0 * xi + z0
            z0 = b1 * xi - a1 * yi + z1
            z1 = b2 * xi - a2 * yi
            y[i] = yi
        state.z[k] = [z0, z1]
    return y


def bandpass_init() -> SosState:
    return sos_init(BANDPASS_SOS)


def bandpass(x: Sequence[float], state: SosState) -> List[float]:
    return sos_filter(BANDPASS_SOS, x, state)


@dataclass
class StaLtaState:
    sta: float = 0.0
    lta: float = 0.0
    n: int = 0            # samples seen since the last reset
    on: bool = False      # currently triggered


def stalta_init() -> StaLtaState:
    return StaLtaState()


def recursive_stalta(x: Sequence[float], state: StaLtaState, fs: float = SAMPLING_RATE) -> List[float]:
    """Recursive STA/LTA (Withers et al. 1998, as in ObsPy's recursive_sta_lta).
    Returns one ratio per sample; ratios are 0.0 until a full LTA window
    (30 s) has been seen since the last reset (the warm-up)."""
    csta = 1.0 / (STA_SECONDS * fs)
    clta = 1.0 / (LTA_SECONDS * fs)
    nlta = int(LTA_SECONDS * fs)
    out = []
    sta, lta, n = state.sta, state.lta, state.n
    for xi in x:
        e = xi * xi
        sta = csta * e + (1.0 - csta) * sta
        lta = clta * e + (1.0 - clta) * lta
        n += 1
        out.append(sta / lta if (n > nlta and lta > 0.0) else 0.0)
    state.sta, state.lta, state.n = sta, lta, n
    return out


def triggers(ratios: Sequence[float], state: StaLtaState, first_sample_ms: int, fs: float = SAMPLING_RATE):
    """Turn ratios into (kind, time_ms, ratio) events with ON > 4.0, OFF < 1.5."""
    events = []
    dt = 1000.0 / fs
    for i, r in enumerate(ratios):
        t = first_sample_ms + int(round(i * dt))
        if not state.on and r > TRIGGER_ON:
            state.on = True
            events.append(("TRIGGER_ON", t, r))
        elif state.on and r < TRIGGER_OFF:
            state.on = False
            events.append(("TRIGGER_OFF", t, r))
    return events


def counts_to_velocity(counts: Sequence[float], sensitivity: float) -> List[float]:
    """Counts to m/s using the StationXML InstrumentSensitivity value
    (flat-response approximation, valid inside the 1-20 Hz band)."""
    return [c / sensitivity for c in counts]


def pd_tauc(velocity: Sequence[float], fs: float = SAMPLING_RATE) -> Tuple[float, float]:
    """Pd (m) and tau_c (s) from a window of velocity (m/s), normally the 3 s
    after the P trigger. The velocity is demeaned, integrated to displacement,
    and the displacement high-passed at 0.075 Hz (Kanamori 2005)."""
    if len(velocity) < 2:
        raise ValueError("need at least two samples")
    mean = sum(velocity) / len(velocity)
    v = [x - mean for x in velocity]
    dt = 1.0 / fs
    u, acc = [], 0.0
    for x in v:
        acc += x * dt
        u.append(acc)
    u = sos_filter(HIGHPASS_SOS, u, sos_init(HIGHPASS_SOS))
    pd = max(abs(x) for x in u)
    du = [(u[i] - u[i - 1]) / dt for i in range(1, len(u))]
    num = sum(x * x for x in u[1:]) * dt
    den = sum(x * x for x in du) * dt
    tauc = 2.0 * math.pi * math.sqrt(num / den) if den > 0 else float("nan")
    return pd, tauc


def distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance on a 6371 km sphere."""
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2.0 * r * math.asin(min(1.0, math.sqrt(h)))
