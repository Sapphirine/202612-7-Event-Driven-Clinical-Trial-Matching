"""The stateful wrapper with a fake state / timer interface (what Spark provides)."""

from __future__ import annotations

import json
from collections import defaultdict

import pytest

from ctm.replay.source import iter_bursts, iter_events, load_patients
from ctm.replay.step import new_patient, patient_step
from ctm.state import to_epoch
from ctm.stream.config import EngineConfig, ProcessorConfig
from ctm.stream.processor import Envelope, KeyProcessor, build_context, initial_envelope, pack_blob, unpack_blob
from ctm.stream.session import PatientSession, TracingStepContext, finish_session, start_session


@pytest.fixture
def setup(stream_cfg, stream_dataset):
    cfg = stream_cfg()
    pcfg = ProcessorConfig(engine=EngineConfig(rules=cfg.rules, trials=cfg.trials, manifest=cfg.manifest))
    ctx = build_context(pcfg)
    patients = {p["patient_id"]: p for p in load_patients(stream_dataset / "patients")}
    hist = defaultdict(list)
    for _, rows in iter_events(cfg.events_dir, "history"):
        for r in rows:
            hist[r["patient_id"]].append(r)
    bursts = defaultdict(list)
    for _, rows in iter_events(cfg.events_dir, "replay"):
        for ts, pid, evs in iter_bursts(rows):
            bursts[pid].append(evs)
    w0 = to_epoch(cfg.window_start)
    return pcfg, ctx, patients, hist, bursts, w0


def _busiest(bursts):
    return max(bursts, key=lambda p: (sum(len(b) > 1 for b in bursts[p]), p))


def test_envelope_roundtrip():
    blob = {"clock": 5, "engine": {"patient_id": "p", "x": [1, 2.5, None]}, "gate_timers": []}
    for level in (0, 1, 9):
        env = Envelope(blob, 7000, [{"event_id": "e", "ts": 3}], {"NCT1": "ab"})
        back = Envelope.unpack(env.pack(level))
        assert back.blob == blob and back.timer_ms == 7000 and back.pend == env.pend and back.digests == env.digests
    assert Envelope.unpack(Envelope(blob).pack()).timer_ms is None
    assert unpack_blob(pack_blob(blob, 0)) == blob


def test_session_equals_patient_step_per_burst(setup):
    """Loading once and stepping many bursts gives the blob and changes of chained patient_step calls."""
    pcfg, ctx, patients, hist, bursts, w0 = setup
    for pid in sorted(bursts)[:8]:
        blob0, _ = new_patient(ctx, patients[pid], hist[pid], w0)
        blob = blob0
        expect = []
        for b in bursts[pid]:
            blob, ch = patient_step(ctx, blob, b)
            expect += [(c.nct_id, c.ts, c.old_status, c.new_status, c.old_blocking, c.new_blocking, c.trigger)
                       for c in ch]
        blob, ch = patient_step(ctx, blob, None, until=to_epoch("2026-11-01"))
        expect += [(c.nct_id, c.ts, c.old_status, c.new_status, c.old_blocking, c.new_blocking, c.trigger)
                   for c in ch]
        s = start_session(ctx, json.loads(json.dumps(blob0)))
        for b in bursts[pid]:
            s.burst(b)
        s.advance(to_epoch("2026-11-01"))
        got_blob = s.blob()
        out = finish_session(s)
        got = [(r["nct_id"], r["ts"], r["from_status"], r["to_status"], r["from_blocking"], r["to_blocking"],
                "init" if r["trigger"] == "admission" else r["trigger"]) for r in out.changes]
        assert got == expect, pid
        assert json.loads(json.dumps(got_blob)) == json.loads(json.dumps(blob)), pid


def test_burst_split_across_batches_waits(setup):
    pcfg, ctx, patients, hist, bursts, w0 = setup
    proc = KeyProcessor(pcfg, ctx)
    pid = _busiest(bursts)
    env, _ = initial_envelope(ctx, pcfg, patients[pid], hist[pid], w0)
    big = next(b for b in bursts[pid] if len(b) >= 3)
    n = len(big)
    msgs = [{**e, "burst_n": n, "_kts": 1} for e in big]
    r1 = proc.on_input(pid, env, msgs[:1], 0)
    assert len(r1.env.pend) == 1                      # incomplete: nothing applied yet
    stat = json.loads(r1.rows[-1]["payload"])["c"]
    assert stat.get("events_in", 0) == 0 and stat["pending_events"] == 1
    assert r1.timer_ms == (int(big[0]["ts"]) + 1) * 1000 or r1.timer_ms <= (int(big[0]["ts"]) + 1) * 1000
    r2 = proc.on_input(pid, r1.env, msgs[1:], 0)
    assert r2.env.pend == []
    assert json.loads(r2.rows[-1]["payload"])["c"]["events_in"] == n
    # same result as one call with the whole burst
    r_all = proc.on_input(pid, env, msgs, 0)
    assert r_all.env.blob == r2.env.blob


def test_watermark_completes_burst_without_burst_n(setup):
    pcfg, ctx, patients, hist, bursts, w0 = setup
    proc = KeyProcessor(pcfg, ctx)
    pid = _busiest(bursts)
    env, _ = initial_envelope(ctx, pcfg, patients[pid], hist[pid], w0)
    b = bursts[pid][0]
    r1 = proc.on_input(pid, env, [dict(e) for e in b], 0)           # no burst_n: waits
    assert len(r1.env.pend) == len(b)
    ts = int(b[0]["ts"])
    r2 = proc.on_timer(pid, r1.env, ts * 1000)                       # watermark == ts: still waits
    assert len(r2.env.pend) == len(b)
    r3 = proc.on_timer(pid, r2.env, (ts + 1) * 1000)                 # watermark past it: applied
    assert r3.env.pend == []
    c = json.loads(r3.rows[-1]["payload"])["c"]
    assert c["bursts_completed_by_watermark"] == 1 and c["events_in"] == len(b)


def test_duplicates_are_dropped(setup):
    pcfg, ctx, patients, hist, bursts, w0 = setup
    proc = KeyProcessor(pcfg, ctx)
    pid = _busiest(bursts)
    env, _ = initial_envelope(ctx, pcfg, patients[pid], hist[pid], w0)
    b = [{**e, "burst_n": len(bursts[pid][0])} for e in bursts[pid][0]]
    r1 = proc.on_input(pid, env, b + b, 0)                          # twice in one batch
    c1 = json.loads(r1.rows[-1]["payload"])["c"]
    assert c1["duplicates"] == len(b) and c1["events_in"] == len(b)
    r2 = proc.on_input(pid, r1.env, b, 0)                           # again in a later batch (replayer restart)
    c2 = json.loads(r2.rows[-1]["payload"])["c"]
    assert c2["duplicates"] == len(b) and c2.get("events_in", 0) == 0
    assert r2.env.blob == r1.env.blob
    assert [r for r in r2.rows if r["kind"] in ("change", "judge", "pair")] == []


@pytest.mark.parametrize("delay,dropped", [(0, True), (1, False)])
def test_split_burst_after_no_data_batch_needs_one_second_delay(setup, delay, dropped):
    """Spark drops rows with event time <= the previous batch's watermark: with delay 0 the rest of a burst
    read after a no-data batch is lost; the default delay of 1 s keeps it."""
    from ctm.stream.localsim import LocalStream

    pcfg, ctx, patients, hist, bursts, w0 = setup
    pid = _busiest(bursts)
    env, _ = initial_envelope(ctx, pcfg, patients[pid], hist[pid], w0)
    big = next(b for b in bursts[pid] if len(b) >= 3)
    msgs = [{**e, "burst_n": len(big), "_kts": 1} for e in big]
    ls = LocalStream(KeyProcessor(pcfg, ctx), delay_s=delay)
    ls.load_initial({pid: env})
    ls.run_batch(msgs[:1])   # first part of the burst; sets the watermark to its second
    ls.run_batch([])         # a no-data batch (Spark runs one when the watermark moved)
    ls.run_batch(msgs[1:])   # the rest of the burst
    assert (ls.dropped_late > 0) == dropped
    applied = Envelope.unpack(ls.state[pid]).blob["engine"]["state"]
    got = sum(1 for e in big for store in ("bounds", "obs", "points")
              for facts in applied.get(store, {}).values() for f in facts if f[1] == e["event_id"])
    assert (got < len(big)) == dropped


def test_timer_and_horizon(setup):
    pcfg, ctx, patients, hist, bursts, w0 = setup
    proc = KeyProcessor(pcfg, ctx)
    w1 = to_epoch("2026-11-01")
    for pid in sorted(patients):
        env, _ = initial_envelope(ctx, pcfg, patients[pid], hist[pid], w0)
        if env.timer_ms is None:
            continue
        r = proc.on_timer(pid, env, env.timer_ms)
        assert r.env.blob["clock"] == env.timer_ms // 1000
        assert r.timer_ms is None or r.timer_ms > env.timer_ms
        # the horizon: never past the window end, even with a later watermark
        r2 = proc.on_timer(pid, env, (w1 + 10 ** 7) * 1000)
        assert r2.env.blob["clock"] == w1
        assert r2.timer_ms is None or r2.timer_ms <= w1 * 1000
        break
    else:
        pytest.skip("no patient with a timer")


def test_unknown_patient_starts_empty(setup):
    pcfg, ctx, patients, hist, bursts, w0 = setup
    proc = KeyProcessor(pcfg, ctx)
    e = {"event_id": "x1", "patient_id": "nobody", "ts": to_epoch("2020-01-01"), "kind": "encounter",
         "system": "SNOMED", "code": "185349003", "display": "visit", "burst_n": 1}
    r = proc.on_input("nobody", None, [e], 0)
    c = json.loads(r.rows[-1]["payload"])["c"]
    assert c["unknown_patients"] == 1 and c["events_in"] == 1
    assert r.env.blob["engine"]["patient_id"] == "nobody"


def test_pure_mode_equals_session(setup):
    pcfg, ctx, patients, hist, bursts, w0 = setup
    pid = _busiest(bursts)
    out = {}
    for mode in ("session", "pure"):
        p = KeyProcessor(ProcessorConfig(engine=pcfg.engine, step_mode=mode), ctx)
        env, _ = initial_envelope(ctx, pcfg, patients[pid], hist[pid], w0)
        rows = []
        for b in bursts[pid]:
            r = p.on_input(pid, env, [{**e, "burst_n": len(b)} for e in b], 0)
            env = r.env
            rows += [{k: v for k, v in x.items() if k != "payload"} for x in r.rows if x["kind"] != "stat"]
        out[mode] = (env.blob, rows)
    assert out["session"] == out["pure"]


def test_tracing_context_engine_matches_step_context(setup):
    """Same blobs from TracingStepContext and the plain StepContext (no drift of engine options)."""
    pcfg, ctx, patients, hist, bursts, w0 = setup
    from ctm.replay.step import StepContext

    plain = StepContext(ctx.index, ctx.gate, ctx.use_timers, ctx.lazy_text, ctx.untrack_at_death)
    assert isinstance(ctx, TracingStepContext)
    pid = _busiest(bursts)
    a, _ = new_patient(plain, patients[pid], hist[pid], w0)
    b, _ = new_patient(ctx, patients[pid], hist[pid], w0)
    for burst in bursts[pid]:
        a, _ = patient_step(plain, a, burst)
        b, _ = patient_step(ctx, b, burst)
    assert a == b
    assert PatientSession  # imported for the public surface


def _stored_pairs(proc, pid, env, init_rows, batches, keep_blocking):
    """pair_status (starting from the initial rows) after each batch's newest pair row is upserted;
    ``keep_blocking``: an empty count keeps the stored one (the merge SQL of ctm.store.sink / ctm.store.staging)."""
    from ctm.store.sink import split_rows

    table = {}
    for b in [None] + batches:
        if b is None:
            rows = init_rows
        else:
            r = proc.on_input(pid, env, b, 0)
            env, rows = r.env, r.rows
        for x in split_rows(rows)[2]:
            old = table.get(x["nct_id"])
            blocking = x["to_blocking"]
            if keep_blocking and blocking is None and old is not None:
                blocking = old[1]
            table[x["nct_id"]] = (x["to_status"], blocking, json.loads(x["payload"])["tracked"])
    return table


def test_pair_dropped_at_death_keeps_blocking_across_batch_boundaries(setup):
    """A pair ruled out in one batch and dropped at the patient's death in a later one gets a pair row with an
    empty count (no status change of that pair in the later batch); with both in one batch the row carries the
    count of the ruling-out change. The upsert keeps the stored count, so pair_status does not depend on where
    the batch boundaries fall."""
    from ctm.store import sink, staging

    pcfg, ctx, patients, hist, bursts, w0 = setup
    proc = KeyProcessor(pcfg, ctx)
    raw_differs = 0
    for pid in sorted(bursts):
        bs = [[{**e, "burst_n": len(b)} for e in b] for b in bursts[pid]]
        di = next((i for i, b in enumerate(bs) if any(e["kind"] == "death" for e in b)), None)
        if di is None:
            continue
        bs = bs[:di + 1]
        env, init = initial_envelope(ctx, pcfg, patients[pid], hist[pid], w0)
        one = _stored_pairs(proc, pid, env, init, [sum(bs, [])], keep_blocking=False)
        each = _stored_pairs(proc, pid, env, init, bs, keep_blocking=False)
        raw_differs += sum(one.get(k) != each.get(k) for k in set(one) | set(each))
        assert all(v[0] == "ineligible" and v[2] is False for v in each.values()), pid
        assert (_stored_pairs(proc, pid, env, init, [sum(bs, [])], keep_blocking=True)
                == _stored_pairs(proc, pid, env, init, bs, keep_blocking=True)), pid
    assert raw_differs > 0  # the synthetic data has the case (without keeping the count the tables differ)
    keep = "blocking = COALESCE(EXCLUDED.blocking, pair_status.blocking)"
    assert keep in sink.pair_upsert_sql() and "blocking = EXCLUDED.blocking" not in sink.pair_upsert_sql()
    merge = next(s for s in staging.merge_sql(True) if s.startswith("INSERT INTO pair_status"))
    assert keep in merge and "blocking = EXCLUDED.blocking" not in merge
