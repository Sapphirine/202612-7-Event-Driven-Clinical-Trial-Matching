"""Message encoding and burst grouping."""

from __future__ import annotations

import json

from ctm.stream.messages import (burst_complete, burst_sizes, decode, encode_event, encode_tick, event_value,
                                 group_bursts, is_tick)


def _ev(eid, ts, pid="p1", **kw):
    return {"event_id": eid, "patient_id": pid, "ts": ts, "kind": kw.pop("kind", "observation"),
            "system": "LOINC", "code": "4548-4", "display": "HbA1c", "value_num": kw.pop("value_num", 7.25),
            "value_text": None, "unit": "%", "encounter_id": "enc1", **kw}


def test_event_roundtrip_matches_sample_format():
    e = _ev("e1", 1478001600, value_num=0.1 + 0.2)
    key, value = encode_event(e, burst_n=3, phase="replay")
    assert key == b"p1"
    d = json.loads(value)
    assert d["ts"] == "2016-11-01T12:00:00Z" and d["burst_n"] == 3 and d["phase"] == "replay"
    assert list(d)[:12] == ["event_id", "patient_id", "ts", "kind", "system", "code", "display", "value_num",
                            "value_text", "unit", "encounter_id", "phase"]
    back = decode(value)
    assert back["ts"] == 1478001600
    assert back["value_num"] == 0.1 + 0.2  # floats survive exactly


def test_sample_file_lines_decode():
    line = ('{"event_id": "x", "patient_id": "p", "ts": "2016-11-01T00:02:11Z", "kind": "death", "system": null, '
            '"code": null, "display": "Death", "value_num": null, "value_text": null, "unit": null, '
            '"encounter_id": null, "phase": "replay"}')
    d = decode(line)
    assert d["ts"] == 1477958531 and d["kind"] == "death" and "burst_n" not in d


def test_nan_becomes_null():
    v = event_value(_ev("e1", 10, value_num=float("nan")))
    assert v["value_num"] is None


def test_tick():
    d = decode(encode_tick("2026-11-01T00:00:01Z"))
    assert is_tick(d) and d["ts"] == 1793491201 and d["patient_id"] is None


def test_burst_sizes():
    rows = [{"ts": 1, "patient_id": "a"}, {"ts": 1, "patient_id": "a"}, {"ts": 1, "patient_id": "b"},
            {"ts": 2, "patient_id": "a"}]
    assert burst_sizes(rows) == [2, 2, 1, 1]
    assert burst_sizes([]) == []


def test_group_bursts_orders_and_dedups():
    evs = [_ev("c", 5), _ev("b", 3), _ev("a", 5), _ev("b", 3)]
    g = group_bursts(evs)
    assert [ts for ts, _ in g] == [3, 5]
    assert [e["event_id"] for e in g[1][1]] == ["a", "c"]
    assert len(g[0][1]) == 1


def test_burst_complete_rules():
    b = [_ev("a", 5, burst_n=3), _ev("b", 5, burst_n=3)]
    assert not burst_complete(5, b, later_event=False, watermark_s=None)
    assert not burst_complete(5, b, later_event=False, watermark_s=5)   # watermark == ts: more may come
    assert burst_complete(5, b, later_event=False, watermark_s=6)
    assert burst_complete(5, b, later_event=True, watermark_s=None)
    assert burst_complete(5, b + [_ev("c", 5, burst_n=3)], later_event=False, watermark_s=None)
    assert not burst_complete(5, [_ev("a", 5)], later_event=False, watermark_s=None)  # no burst_n: wait
