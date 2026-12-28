import io
import json
import os
import sys

import numpy as np

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, ROOT)
import seismohelpers as sh  # noqa: E402

VEC = os.path.join(ROOT, "..", "..", "test_vectors")


def _vec(name):
    return json.load(open(os.path.join(VEC, name)))


def test_bandpass_pieces_equal_one_shot():
    v = _vec("bandpass.json")
    y = sh.bandpass(v["input"], sh.bandpass_init())
    assert np.allclose(y, v["expected"], rtol=1e-12, atol=1e-12)


def test_stalta_vector_and_warmup():
    v = _vec("stalta.json")
    st = sh.stalta_init()
    r = sh.recursive_stalta(v["input"], st)
    assert np.allclose(r, v["expected_ratios"], rtol=1e-12)
    assert all(x == 0.0 for x in r[:3000])


def test_pd_tauc_vector():
    for c in _vec("pd_tauc.json")["cases"]:
        pd, tc = sh.pd_tauc(c["velocity"])
        assert abs(pd - c["expected_pd_m"]) <= 1e-12 * abs(c["expected_pd_m"])
        assert abs(tc - c["expected_tauc_s"]) <= 1e-12 * abs(c["expected_tauc_s"])


def _mseed_with_gap_and_duplicate():
    from obspy import Stream, Trace, UTCDateTime
    t0 = UTCDateTime("2019-07-06T03:00:00")
    a = Trace(np.arange(1000, dtype=np.int32), header={"network": "CI", "station": "CLC", "channel": "HHZ",
                                                         "sampling_rate": 100.0, "starttime": t0})
    b = a.copy()
    b.stats.starttime = t0 + 15  # 5 s gap after a ends at t0+10
    dup = a.copy()  # identical duplicate of a
    buf = io.BytesIO()
    Stream([a, dup, b]).write(buf, format="MSEED", reclen=512, encoding="STEIM2")
    return buf.getvalue()


def test_chunks_align_and_respect_gaps():
    ch = list(sh.miniseed_to_chunks(_mseed_with_gap_and_duplicate()))
    starts = [c["start_event_ms"] for c in ch]
    # no chunk crosses a 2 s boundary; only the first chunk after a gap starts off the grid
    assert all((c["start_event_ms"] // 2000) == ((c["start_event_ms"] + len(c["samples"]) * 10 - 1) // 2000) for c in ch)
    assert sum(1 for s in starts if s % 2000) == 1
    assert sum(len(c["samples"]) for c in ch) == 2000  # duplicates removed, both segments kept
    t_gap = 1562382010000
    assert not any(c["start_event_ms"] < t_gap < c["start_event_ms"] + len(c["samples"]) * 10 for c in ch)


def test_parse_phase_fixture():
    txt = open(os.path.join(ROOT, "..", "..", "fixtures", "phase_38583335.phase")).read()
    e = sh.parse_stp_phase(txt)
    exp = json.load(open(os.path.join(ROOT, "..", "..", "fixtures", "phase_38583335.expected.json")))
    assert e.origin_ms == exp["origin_ms"] and len(e.picks) == exp["n_picks"]
    assert e.pick_ms(e.picks[0]) == exp["first_picks"][0]["pick_ms"]


def test_windowed_read_equals_full_read():
    b = _mseed_with_gap_and_duplicate()
    full = list(sh.miniseed_to_chunks(b))
    t0 = 1562382000000
    parts = []
    for a in range(t0, t0 + 30_000, 4000):
        parts += list(sh.miniseed_to_chunks(b, start_ms=a, end_ms=a + 4000))
    assert [(c["start_event_ms"], c["samples"]) for c in parts] == [(c["start_event_ms"], c["samples"]) for c in full]
