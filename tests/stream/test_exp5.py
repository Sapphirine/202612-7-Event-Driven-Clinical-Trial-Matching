"""Experiment 5 helpers: fixed-rate pacing, the cloned load-test population, per-step analysis."""

from __future__ import annotations

import json

import pyarrow.parquet as pq
import pytest

from ctm.replay.source import iter_events, load_patients
from ctm.stream import exp5
from ctm.stream.loadgen import build_clones, clone_id, clone_table
from ctm.stream.messages import decode, is_tick
from ctm.stream.replayer import ListProducer, RateSchedule, Replayer, ReplayPlan, iter_rows


# ---------------------------------------------------------------------------------------------- rate schedule
def test_rate_schedule_due_and_boundaries():
    s = RateSchedule.parse("10:2, 0:1, 20:1")
    assert s.due(0) == 0.0
    assert s.due(9) == pytest.approx(0.9)
    assert s.due(19) == pytest.approx(1.9)
    assert s.due(20) == pytest.approx(3.0)  # the pause (rate 0, 1 s) is skipped over
    assert s.due(39) == pytest.approx(3.95)
    assert s.due(40) is None
    b = s.boundaries()
    assert [(x["start_s"], x["end_s"], x["messages"]) for x in b] == [(0, 2, 20), (2, 3, 0), (3, 4, 20)]
    endless = RateSchedule.parse("100")
    assert endless.due(10 ** 6) == pytest.approx(10 ** 4)
    with pytest.raises(ValueError):
        RateSchedule([(5, 0)])


def _fake_clock():
    t = {"now": 0.0}

    def sleep(s):
        t["now"] += s

    return t, sleep


def test_replayer_fixed_rate_ignores_simulated_time(stream_dataset):
    t, sleep = _fake_clock()
    plan = ReplayPlan(str(stream_dataset / "events"))
    n_all = len(list(iter_rows(plan)))
    samples = []
    rp = Replayer(ListProducer(1), "t", 1, plan, pacer=RateSchedule([(100.0, 10.0)]), final_tick=False,
                  log=lambda s: None, sleep=sleep, clock=lambda: t["now"], on_progress=lambda w, n: samples.append((w, n)))
    pos = rp.run(resume=False)
    sent = len(rp.producer.records)
    assert 1000 <= sent < min(n_all, 1000 + 200)   # stops at the first second boundary after 1,000 messages
    assert t["now"] == pytest.approx(9.99, abs=0.02)  # message 999 is due at 9.99 s
    assert not pos.done and pos.sent == sent
    assert samples and samples[-1][1] == sent
    assert all(b[1] >= a[1] for a, b in zip(samples, samples[1:]))


def test_replayer_rate_ladder_resume_continues_in_order(stream_dataset, tmp_path):
    plan = ReplayPlan(str(stream_dataset / "events"))
    state = str(tmp_path / "pos.json")
    t, sleep = _fake_clock()
    prod = ListProducer(1)
    Replayer(prod, "t", 1, plan, pacer=RateSchedule.parse("50:4,200:2"), state_path=state, final_tick=False,
             log=lambda s: None, sleep=sleep, clock=lambda: t["now"]).run(resume=False)
    first = len(prod.records)
    assert first >= 600
    Replayer(prod, "t", 1, plan, state_path=state, final_tick=True, log=lambda s: None).run(resume=True)
    ev = [decode(v) for *_, v in prod.records if not is_tick(decode(v))]
    want = [r["event_id"] for _, _, r, _ in iter_rows(plan)]
    assert [m["event_id"] for m in ev] == want  # every event exactly once, in order, across the two runs


# ---------------------------------------------------------------------------------------------- clones
def test_clone_table_prefixes_and_sorts(stream_dataset):
    t = pq.read_table(str(stream_dataset / "patients"))
    c = clone_table(t, 3, columns=("patient_id",), sort=False)
    ids = c.column("patient_id").to_pylist()
    orig = t.column("patient_id").to_pylist()
    assert ids == orig + [f"x1-{p}" for p in orig] + [f"x2-{p}" for p in orig]
    assert clone_id("abc", 0) == "abc" and clone_id("abc", 2) == "x2-abc"
    with pytest.raises(ValueError):
        clone_table(t, 0)


def test_build_clones_same_events_per_patient(stream_dataset, tmp_path):
    out = tmp_path / "clones"
    info = build_clones(stream_dataset / "events", stream_dataset / "patients", out, 2, log=lambda s: None)
    assert "LOAD TEST" in json.loads((out / "LOAD_TEST_ONLY.json").read_text())["label"]
    pats = load_patients(stream_dataset / "patients")
    cpats = load_patients(out / "patients")
    assert len(cpats) == 2 * len(pats) == info["patients"]
    x1 = (out / "patients_x1.txt").read_text().split()
    x2 = (out / "patients_x2.txt").read_text().split()
    assert sorted(x1) == sorted(p["patient_id"] for p in pats) and len(x2) == 2 * len(x1)
    for phase in ("history", "replay"):
        orig = [r for _, rows in iter_events(str(stream_dataset / "events"), phase) for r in rows]
        clo = [r for _, rows in iter_events(str(out / "events"), phase) for r in rows]
        assert len(clo) == 2 * len(orig)
        # time order (the replayer and the stream rely on it)
        keys = [(r["ts"], r["patient_id"], r["event_id"]) for r in clo]
        assert keys == sorted(keys)
        # copy 1 of every patient has exactly the original's events, renamed, in the same order
        by = {}
        for r in clo:
            by.setdefault(r["patient_id"], []).append(r)
        for p in {r["patient_id"] for r in orig}:
            a = by[p]
            b = by[f"x1-{p}"]
            assert [(r["ts"], "x1-" + r["event_id"], r["code"], r["value_num"]) for r in a] == \
                   [(r["ts"], r["event_id"], r["code"], r["value_num"]) for r in b]


def test_build_clones_replay_month_limit(stream_dataset, tmp_path):
    months = [ym for ym, _ in iter_events(str(stream_dataset / "events"), "replay")]
    info = build_clones(stream_dataset / "events", stream_dataset / "patients", tmp_path / "c", 1,
                        replay_last_month=months[1], log=lambda s: None)
    assert info["months"]["replay"] == 2
    assert [ym for ym, _ in iter_events(str(tmp_path / "c" / "events"), "replay")] == months[:2]


# ---------------------------------------------------------------------------------------------- analysis
def test_parse_stage_log_and_offsets():
    log = ["x", "[stream] batch 3: stateful step 1200 ms, staging 300 ms", "[stream] batch 3: stateful step 1100 ms,"
           " staging 250 ms", "[stream] batch 4: stateful step 10 ms, staging 2 ms"]
    assert exp5.parse_stage_log(log) == {3: {"stateful_ms": 1100, "staging_ms": 250},
                                         4: {"stateful_ms": 10, "staging_ms": 2}}
    prog = {"sources": [{"endOffset": json.dumps({"tp": {"0": 10, "1": 15}})}]}
    assert exp5.end_offset_total(prog) == 25
    assert exp5.end_offset_total(json.dumps(prog), topic="other") == 0
    assert exp5.end_offset_total(None) is None


def test_hist_quantiles_with_clock_shift():
    h = exp5.merge_hists([{"100": 2, "200": 1}, json.dumps({"200": 1, "1000": 1}), None])
    assert h == {100: 2, 200: 2, 1000: 1}
    q = exp5.hist_quantiles(h, shift_ms=50)
    assert q["n"] == 5 and q["p50"] == 150 and q["p95"] == 950 and q["max"] == 950
    assert exp5.hist_quantiles({})["p50"] is None


def test_timeline_interpolates():
    tl = exp5.Timeline([(10.0, 0), (12.0, 200)], base=1)
    assert tl.sent(9) == 0 and tl.sent(11) == 100 and tl.sent(20) == 200 and tl.in_topic(11) == 101


def _batches(rate_in, rate_out, n=8, start=100.0, dur=10.0, lag=0):
    out = []
    for i in range(n):
        t = start + (i + 1) * dur
        out.append({"commit_t": t, "end_offset": int(1 + rate_out * (t - start)) - lag, "events": int(rate_out * dur),
                    "batch_ms": dur * 1000, "stateful_ms": 6000, "staging_ms": 1000, "merge_ms": 3000,
                    "latency_hist": {"10000": 10}, "dropped": 0})
    return out


def test_step_metrics_sustained_and_not():
    tl = exp5.Timeline([(100.0, 0), (180.0, 80 * 100)], base=1)
    step = {"step": 0, "rate": 100, "start_t": 100.0, "end_t": 180.0}
    ok = exp5.step_metrics(step, _batches(100, 100), tl, warmup_s=20, clock_offset_ms=500)
    assert ok["verdict"] == "sustained"
    assert ok["input_rate"] == pytest.approx(100) and ok["processed_rate"] == pytest.approx(100, rel=0.02)
    assert ok["latency_s"]["p50"] == 9.5 and ok["batches"] == 6
    assert ok["stateful_share"] == 0.6 and ok["merge_s_median"] == 3.0 and ok["processed_share"] == pytest.approx(1, rel=0.02)
    bad = exp5.step_metrics(step, _batches(100, 70), tl, warmup_s=20)
    assert bad["verdict"] == "not sustained" and bad["backlog_slope_per_s"] == pytest.approx(30, rel=0.05)
    assert bad["backlog_end"] > bad["backlog_start"]
    few = exp5.step_metrics(step, _batches(100, 100, n=2), tl, warmup_s=0)
    assert few["verdict"] == "inconclusive"


def test_ladder_summary():
    steps = [{"rate": 500, "verdict": "sustained"}, {"rate": 1000, "verdict": "sustained"},
             {"rate": 1500, "verdict": "not sustained"}, {"rate": 2000, "verdict": "sustained"}]
    assert exp5.ladder_summary(steps) == {"highest_sustained_rate": 1000, "first_failing_rate": 1500}
