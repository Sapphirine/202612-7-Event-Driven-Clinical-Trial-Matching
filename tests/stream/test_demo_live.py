"""Live demo pieces that need no Kafka, Spark or PostgreSQL: the scenario finder, the stream's demo traces,
the injection hand-over between the web service and the paced producer."""

from __future__ import annotations

import json
import threading
import time

import pytest

from ctm.replay.source import load_patients
from ctm.state import to_epoch
from ctm.stream.config import EngineConfig, ProcessorConfig
from ctm.stream.demo_inject import Injector, SpoolPaths, request_injection
from ctm.stream.messages import decode, is_demo_event
from ctm.stream.processor import KeyProcessor, build_context, initial_envelope
from ctm.stream.replayer import ListProducer, Replayer, ReplayPlan
from ctm.stream.scenarios import Probe, ScenarioFinder, classify, holds

T = "2019-06-01T00:00:00Z"


@pytest.fixture
def live(stream_cfg, stream_dataset):
    cfg = stream_cfg()
    pcfg = ProcessorConfig(engine=EngineConfig(rules=cfg.rules, trials=cfg.trials, manifest=cfg.manifest),
                           async_judge=True, facts_view=False)
    ctx = build_context(pcfg)
    pats = {p["patient_id"]: p for p in load_patients(stream_dataset / "patients")}
    w0 = to_epoch(cfg.window_start)
    f = ScenarioFinder(ctx, cfg.events_dir, pats, w0, log=lambda m: None)
    return pcfg, ctx, pats, w0, f


def _candidates(f, until):
    f.load(sorted(f.patients), until)
    return {p: dict(cp.candidates()) for p, cp in f.copies.items() if cp.candidates()}


def test_finder_finds_and_verifies_scenarios(live):
    pcfg, ctx, pats, w0, f = live
    t = to_epoch(T)
    cands = _candidates(f, t)
    scs = f.find(cands, t)
    kinds = {s.kind for s in scs}
    assert {"rule_out", "fewer_items"} <= kinds
    assert len({s.id for s in scs}) == len(scs)
    for s in scs:
        assert s.nct_id in cands[s.patient_id]                   # a candidate pair in the (stand-in) database
        assert s.title and s.description and s.record["kind"]
        ok, det = f.verify(s, t + 86400)                          # still holds a day later
        assert ok, det
    # the patient's copy moved forward; the scenario's record was not kept in it
    s = scs[0]
    assert f.copies[s.patient_id].clock == t + 86400
    assert f.copies[s.patient_id].blob["clock"] == t + 86400


def test_finder_only_uses_pairs_the_database_has(live):
    pcfg, ctx, pats, w0, f = live
    t = to_epoch(T)
    cands = _candidates(f, t)
    scs = f.find({p: {} for p in cands}, t)                      # no candidate pair in the database
    assert scs == []


def test_classify_and_holds():
    class C:
        def __init__(self, status):
            self.status = status

    class Ctx:
        class index:
            criteria = {"N1:inc:3": C("text"), "N1:exc:1": C("rule")}

    before = {"N1": {"status": "possible", "blocking": 3}, "N2": {"status": "eligible", "blocking": 0}}
    pr = Probe(changes=[{"nct_id": "N1", "from_status": "possible", "to_status": "possible", "from_blocking": 3,
                         "to_blocking": 3, "criteria": "N1:inc:3"},
                        {"nct_id": "N2", "from_status": "eligible", "to_status": "ineligible", "from_blocking": 0,
                         "to_blocking": 1, "criteria": "N2:exc:1"}],
               requests=[{"nct_id": "N1", "criterion_id": "N1:inc:3", "facts_hash": "h", "request_id": "r"},
                         {"nct_id": "N2", "criterion_id": "N1:inc:3", "facts_hash": "h", "request_id": "r2"}],
               evaluations=4, ms=1.0)
    got = classify(Ctx, pr, before)
    assert {(g["kind"], g["nct_id"]) for g in got} == {("rule_out", "N2"), ("model_question", "N1")}
    # a question on a pair the same event ruled out does not count
    assert not any(g["kind"] == "model_question" and g["nct_id"] == "N2" for g in got)
    assert holds({"kind": "model_question", "nct_id": "N1", "criterion_id": "N1:inc:3"}, got)
    assert not holds({"kind": "model_question", "nct_id": "N1", "criterion_id": "N1:inc:9"}, got)
    assert not holds({"kind": "fewer_items", "nct_id": "N1"}, got)
    assert classify(Ctx, pr, before, allowed={"N1"}) == [g for g in got if g["nct_id"] == "N1"]
    # a text criterion that reads a whole family (any diagnosis, any visit) is marked broad: the patient's next
    # record changes its facts again, so such a question is a poor promise for the demo
    assert [g["broad"] for g in got if g["kind"] == "model_question"] == [False]
    Ctx.index.criteria["N1:inc:3"].depends_on = ["cond:*", "lab:LOINC:1"]
    assert [g["broad"] for g in classify(Ctx, pr, before) if g["kind"] == "model_question"] == [True]


def test_the_finder_prefers_narrow_model_questions(live):
    pcfg, ctx, pats, w0, f = live
    t = to_epoch(T)
    cands = _candidates(f, t)
    for s in f.find(cands, t):
        assert "broad" not in s.expect
        if s.kind == "model_question":
            deps = ctx.index.criteria[s.criterion_id].depends_on
            others = [sc for sc in f._search(s.patient_id, cands[s.patient_id], {"model_question"}, time.perf_counter())]
            # a broad criterion is promised only when the patient has no narrow one
            assert not any(str(d).endswith("*") for d in deps) or all(
                any(str(d).endswith("*") for d in ctx.index.criteria[o.criterion_id].depends_on) for o in others)


def test_processor_writes_a_trace_row_for_demo_events_only(live):
    pcfg, ctx, pats, w0, f = live
    t = to_epoch(T)
    scs = f.find(_candidates(f, t), t)
    s = next(x for x in scs if x.kind == "rule_out")
    cp = f.copies[s.patient_id]
    env = initial_envelope(ctx, pcfg, pats[s.patient_id], [], w0)[0]
    env.blob = json.loads(json.dumps(cp.blob))
    proc = KeyProcessor(pcfg, ctx)
    e = dict(s.record, event_id="demo-abc", patient_id=s.patient_id, ts=cp.clock, encounter_id=None, burst_n=1,
             _off=42, _kts=1)
    r = proc.on_input(s.patient_id, env, [e], 0)
    traces = [x for x in r.rows if x["kind"] == "trace"]
    assert len(traces) == 1 and r.rows[-1]["kind"] == "stat"   # the stat row stays last
    p = json.loads(traces[0]["payload"])
    assert p["event_id"] == "demo-abc" and p["kafka_offset"] == 42
    assert p["rules_total"] == len(ctx.index.criteria)
    assert 0 < p["selected_tracked"] <= p["selected_index"] <= p["rules_total"]
    assert p["evaluations"] >= 1
    assert any(c["nct_id"] == s.nct_id and c["to_status"] == "ineligible" for c in p["changes"])
    assert json.loads(r.rows[-1]["payload"])["c"]["demo_traces"] == 1
    # the same record without the demo prefix: no trace row, same changes
    proc2 = KeyProcessor(pcfg, ctx)
    env2 = initial_envelope(ctx, pcfg, pats[s.patient_id], [], w0)[0]
    env2.blob = json.loads(json.dumps(cp.blob))
    r2 = proc2.on_input(s.patient_id, env2, [dict(e, event_id="x-abc")], 0)
    assert not [x for x in r2.rows if x["kind"] == "trace"]
    ch = lambda rows: [(x["nct_id"], x["to_status"]) for x in rows if x["kind"] == "change"]  # noqa: E731
    assert ch(r.rows) == ch(r2.rows)


def test_injection_goes_between_two_seconds_with_the_last_second(tmp_path, stream_cfg, stream_dataset):
    """The paced producer puts a requested record right after the last event of a second, stamped with that
    second: every record before it is not later, every record after it not earlier."""
    cfg = stream_cfg()
    paths = SpoolPaths(tmp_path)
    prod = ListProducer(partitions=1)
    sent = {}

    def fake_produce_one(producer, topic, e, timeout_s=10.0):
        from ctm.stream.messages import encode_event

        k, v = encode_event(e, burst_n=1, phase="demo")
        producer.produce(topic, value=v, key=k, partition=0)
        sent["e"] = e
        return {"event_id": e["event_id"], "patient_id": e["patient_id"], "ts": e["ts"], "ts_iso": "",
                "offset": len(producer.records) - 1, "partition": 0, "kafka_ts_ms": 0, "produced_at": ""}

    import ctm.stream.demo_inject as di

    orig = di.produce_one
    di.produce_one = fake_produce_one
    try:
        inj = Injector(prod, "t", paths, poll_s=0.0, log=lambda m: None)
        calls = {"n": 0}

        def on_second(last):
            calls["n"] += 1
            if calls["n"] == 40:   # the web service asks in the middle of the replay
                th = threading.Thread(target=lambda: sent.setdefault(
                    "res", request_injection(paths, "pX", {"kind": "condition_onset", "system": "SNOMED",
                                                           "code": "1", "display": "x"}, "demo-1", timeout_s=5)))
                th.start()
                t0 = time.time()
                while not list(paths.spool.glob("*.req.json")) and time.time() - t0 < 5:
                    time.sleep(0.01)
            inj.on_second(last)

        rp = Replayer(prod, "t", 1, ReplayPlan(cfg.events_dir, "replay"), on_second=on_second,
                      should_stop=inj.should_stop, final_tick=False, log=lambda m: None)
        rp.run(resume=False)
    finally:
        di.produce_one = orig
    t0 = time.time()
    while "res" not in sent and time.time() - t0 < 5:
        time.sleep(0.01)
    msgs = [decode(v) for _, _, _, v in prod.records]
    i = next(k for k, m in enumerate(msgs) if is_demo_event(m))
    ts = int(msgs[i]["ts"])
    assert all(int(m["ts"]) <= ts for m in msgs[:i])
    assert all(int(m["ts"]) > ts for m in msgs[i + 1:])
    assert msgs[i]["burst_n"] == 1 and sent["res"]["offset"] == i
    assert not list(paths.spool.glob("*"))                    # request and answer files are gone


def test_stop_file_stops_the_replay(tmp_path, stream_cfg):
    cfg = stream_cfg()
    paths = SpoolPaths(tmp_path)
    prod = ListProducer(partitions=1)
    inj = Injector(prod, "t", paths, log=lambda m: None)
    n = {"k": 0}

    def on_second(last):
        n["k"] += 1
        if n["k"] == 10:
            paths.stop_file.write_text("x")
        inj.on_second(last)

    rp = Replayer(prod, "t", 1, ReplayPlan(cfg.events_dir, "replay"), on_second=on_second,
                  should_stop=inj.should_stop, state_path=str(tmp_path / "pos.json"), log=lambda m: None)
    pos = rp.run(resume=False)
    assert not pos.done and 0 < pos.sent < 1000
    assert json.loads((tmp_path / "pos.json").read_text())["sent"] == pos.sent
