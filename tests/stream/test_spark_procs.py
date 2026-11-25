"""The Spark adapter's state / timer handling, driven by a fake StatefulProcessorHandle (no Spark)."""

from __future__ import annotations

import json
from collections import defaultdict

import pytest

from ctm.replay.source import iter_bursts, iter_events, load_patients
from ctm.state import to_epoch
from ctm.stream.config import EngineConfig, ProcessorConfig
from ctm.stream.processor import build_context, initial_envelope
from ctm.stream.spark_procs import _Core


class FakeValueState:
    def __init__(self):
        self.v = None

    def get(self):
        return self.v

    def update(self, t):
        assert len(t) == 4 and isinstance(t[0], (bytes, bytearray))
        self.v = tuple(t)


class FakeHandle:
    """What Spark's handle offers to the processor: one value state per key, timers."""

    def __init__(self):
        self.states = defaultdict(FakeValueState)
        self.key = None
        self.timers = defaultdict(set)
        self.calls = []

    def getValueState(self, name, schema):
        handle = self

        class Proxy:
            def get(self):
                return handle.states[handle.key].get()

            def update(self, t):
                handle.states[handle.key].update(t)

        return Proxy()

    def registerTimer(self, ms):
        self.calls.append(("register", self.key, ms))
        self.timers[self.key].add(ms)

    def deleteTimer(self, ms):
        self.calls.append(("delete", self.key, ms))
        self.timers[self.key].discard(ms)


@pytest.fixture
def env(stream_cfg, stream_dataset):
    cfg = stream_cfg()
    pcfg = ProcessorConfig(engine=EngineConfig(rules=cfg.rules, trials=cfg.trials, manifest=cfg.manifest))
    ctx = build_context(pcfg)
    patients = load_patients(stream_dataset / "patients")
    hist = defaultdict(list)
    for _, rows in iter_events(cfg.events_dir, "history"):
        for r in rows:
            hist[r["patient_id"]].append(r)
    bursts = defaultdict(list)
    for _, rows in iter_events(cfg.events_dir, "replay"):
        for ts, pid, evs in iter_bursts(rows):
            bursts[pid].append(evs)
    return pcfg, ctx, patients, hist, bursts, to_epoch(cfg.window_start)


def test_adapter_keeps_one_timer_and_round_trips_state(env):
    pcfg, ctx, patients, hist, bursts, w0 = env
    h = FakeHandle()
    core = _Core()
    core._init(h, pcfg.to_dict())
    pid = max(bursts, key=lambda p: len(bursts[p]))
    p = next(x for x in patients if x["patient_id"] == pid)
    e0, _ = initial_envelope(ctx, pcfg, p, hist[pid], w0)
    h.key = (pid,)
    core._initial(e0.pack(0)[0], e0.timer_ms, json.dumps(e0.digests))
    assert h.timers[h.key] == ({e0.timer_ms} if e0.timer_ms is not None else set())
    n_rows = 0
    for b in bursts[pid]:
        rows = core._input(pid, [{**e, "burst_n": len(b), "_kts": 1} for e in b], 0)
        n_rows += len(rows)
        assert rows[-1]["kind"] == "stat"
        c = json.loads(rows[-1]["payload"])["c"]
        assert c["state_rpc_us"] >= 0 and c["codec_us"] >= 0
        assert len(h.timers[h.key]) <= 1  # never more than one registered timer per key
        stored = h.states[h.key].get()
        assert stored is not None and (stored[1] == -1) == (not h.timers[h.key])
    # a timer firing at the window end moves the patient there and leaves no timer behind
    t = next(iter(h.timers[h.key]), None)
    if t is not None:
        rows = core._timer(pid, t, (to_epoch("2026-11-01") + 1) * 1000)
        assert rows[-1]["kind"] == "stat"
    assert n_rows > 0


def test_adapter_unknown_key_without_state(env):
    pcfg, ctx, patients, hist, bursts, w0 = env
    h = FakeHandle()
    core = _Core()
    core._init(h, pcfg.to_dict())
    h.key = ("ghost",)
    assert core._timer("ghost", 1000, 5000) == []  # no state: nothing to do
    e = {"event_id": "g1", "patient_id": "ghost", "ts": to_epoch("2020-01-01"), "kind": "encounter",
         "system": "SNOMED", "code": "185349003", "display": "visit", "burst_n": 1, "_kts": 5}
    rows = core._input("ghost", [e], 0)
    assert json.loads(rows[-1]["payload"])["c"]["unknown_patients"] == 1
    assert h.states[h.key].get() is not None
