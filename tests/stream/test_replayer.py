"""The replayer: time order, burst sizes, filters, resume without duplicates, ticks, pacing."""

from __future__ import annotations

import json

import pytest

from ctm.replay.source import iter_events
from ctm.state import to_epoch
from ctm.stream.messages import decode, is_tick
from ctm.stream.replayer import ListProducer, Replayer, ReplayPlan, iter_rows


def _all_rows(ds):
    return [r for _, rows in iter_events(str(ds / "events"), "replay") for r in rows]


def _msgs(prod):
    return [decode(v) for _, _, _, v in prod.records]


def test_order_burst_n_and_keys(stream_dataset):
    prod = ListProducer(3)
    Replayer(prod, "t", 3, ReplayPlan(str(stream_dataset / "events")), log=lambda s: None).run(resume=False)
    msgs = _msgs(prod)
    ev = [m for m in msgs if not is_tick(m)]
    rows = _all_rows(stream_dataset)
    assert [m["event_id"] for m in ev] == [r["event_id"] for r in rows]
    assert [m["ts"] for m in ev] == sorted(m["ts"] for m in ev)
    for _, part, key, v in prod.records:
        d = json.loads(v)
        if d["kind"] != "tick":
            assert key.decode() == d["patient_id"]
    # burst_n = size of the (patient, second) group
    from collections import Counter

    sizes = Counter((m["patient_id"], m["ts"]) for m in ev)
    assert all(m["burst_n"] == sizes[(m["patient_id"], m["ts"])] for m in ev)
    assert any(m["burst_n"] > 1 for m in ev)
    # the final tick (default on) goes to every partition, after the events
    ticks = [(p, decode(v)) for _, p, _, v in prod.records if is_tick(decode(v))]
    assert sorted(p for p, _ in ticks) == [0, 1, 2]
    assert all(t["ts"] == to_epoch("2026-11-01") + 1 for _, t in ticks)


def test_filters(stream_dataset):
    ids = ["p001", "p005"]
    plan = ReplayPlan(str(stream_dataset / "events"), patient_ids=ids, t_from="2018-01-01", t_to="2020-01-01")
    got = list(iter_rows(plan))
    assert got and all(r["patient_id"] in ids for _, _, r, _ in got)
    assert all(to_epoch("2018-01-01") <= r["ts"] < to_epoch("2020-01-01") for _, _, r, _ in got)
    want = [r for r in _all_rows(stream_dataset)
            if r["patient_id"] in ids and to_epoch("2018-01-01") <= r["ts"] < to_epoch("2020-01-01")]
    assert [r["event_id"] for _, _, r, _ in got] == [r["event_id"] for r in want]


def test_resume_sends_every_event_once(stream_dataset, tmp_path):
    plan = ReplayPlan(str(stream_dataset / "events"))
    state = str(tmp_path / "pos.json")
    prod = ListProducer(2)
    rp = Replayer(prod, "t", 2, plan, state_path=state, flush_every=50, final_tick=False, log=lambda s: None)
    p1 = rp.run(max_messages=300)
    assert not p1.done
    n1 = len(prod.records)
    rp2 = Replayer(prod, "t", 2, plan, state_path=state, flush_every=50, final_tick=False, log=lambda s: None)
    p2 = rp2.run()
    assert p2.done
    ids = [decode(v)["event_id"] for _, _, _, v in prod.records]
    assert len(ids) == len(set(ids)) == len(_all_rows(stream_dataset))
    assert n1 >= 300
    # a finished run does nothing more
    Replayer(prod, "t", 2, plan, state_path=state, final_tick=False, log=lambda s: None).run()
    assert len(prod.records) == len(ids)


def test_resume_refuses_other_plan(stream_dataset, tmp_path):
    state = str(tmp_path / "pos.json")
    Replayer(ListProducer(1), "t", 1, ReplayPlan(str(stream_dataset / "events")), state_path=state,
             log=lambda s: None).run(max_messages=10)
    with pytest.raises(ValueError):
        Replayer(ListProducer(1), "t", 1, ReplayPlan(str(stream_dataset / "events"), patient_ids=["p001"]),
                 state_path=state, log=lambda s: None).run()


def test_periodic_ticks_promise_earlier_events(stream_dataset):
    prod = ListProducer(2)
    Replayer(prod, "t", 2, ReplayPlan(str(stream_dataset / "events")), tick_every=180 * 86400,
             final_tick=False, log=lambda s: None).run(resume=False)
    seen_max = None
    last_tick = None
    n_ticks = 0
    for _, _, _, v in prod.records:
        m = decode(v)
        if is_tick(m):
            n_ticks += 1
            assert seen_max is None or seen_max <= m["ts"]  # every earlier event is <= the tick
            last_tick = m["ts"]
        else:
            assert last_tick is None or m["ts"] > last_tick  # every later event is newer than the tick
            seen_max = m["ts"] if seen_max is None else max(seen_max, m["ts"])
    assert n_ticks >= 2 * 15  # ~20 ticks x 2 partitions


def test_pacing_uses_speed(stream_dataset):
    t = {"now": 0.0}
    sleeps = []

    def sleep(s):
        sleeps.append(s)
        t["now"] += s

    plan = ReplayPlan(str(stream_dataset / "events"), t_from="2017-01-01", t_to="2017-03-01")
    rp = Replayer(ListProducer(1), "t", 1, plan, speed=86400.0, final_tick=False, log=lambda s: None,
                  sleep=sleep, clock=lambda: t["now"])
    rp.run(resume=False)
    rows = list(iter_rows(plan))
    span = rows[-1][2]["ts"] - rows[0][2]["ts"]
    assert abs(t["now"] - span / 86400.0) < 0.01  # one simulated day per wall second
