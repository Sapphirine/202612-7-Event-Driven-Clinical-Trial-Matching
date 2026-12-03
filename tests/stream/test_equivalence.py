"""The stateful wrapper, driven like Spark drives it, equals the offline replay.

Pipeline under test (no Kafka / Spark / PostgreSQL): the replayer encodes the
synthetic dataset into messages (fake producer, key-hash partitions), the
initial envelopes come from the history phase, then the micro-batches go
through :class:`ctm.stream.localsim.LocalStream` (event-time watermark,
late-row dropping, timers that fire when the watermark passes them) and the
:class:`~ctm.stream.processor.KeyProcessor`. The status changes, the final
pair statuses and the engine counters must equal the offline ``Partition``.
"""

from __future__ import annotations

import random
from collections import Counter, defaultdict

import pytest

from ctm.replay.partition import ROW_COLUMNS, Partition
from ctm.replay.rulesets import load_ruleset
from ctm.replay.source import iter_events, load_patients
from ctm.state import to_epoch
from ctm.stream import compare
from ctm.stream.config import EngineConfig, ProcessorConfig
from ctm.stream.localsim import LocalStream, spark_like_batches
from ctm.stream.messages import decode, encode_tick
from ctm.stream.processor import KeyProcessor, build_context, initial_envelope
from ctm.stream.replayer import ListProducer, Replayer, ReplayPlan

PARTS = 4


def _offline(cfg, dataset):
    rs = load_ruleset(cfg.rules, cfg.trials, cfg.manifest)
    part = Partition(cfg, rs, load_patients(dataset / "patients"))
    part.run()
    rows = [dict(zip(ROW_COLUMNS, r)) for r in part.rows]
    return part, rows


def _stream(cfg, dataset, *, step_mode="session", max_per_batch=40, delay_s=400 * 86400, cut_bursts=False,
            seed=0, async_judge=False, stream_cls=LocalStream):
    pcfg = ProcessorConfig(engine=EngineConfig(rules=cfg.rules, trials=cfg.trials, manifest=cfg.manifest,
                                               gate=cfg.gate, lazy_text=cfg.lazy_text,
                                               untrack_at_death=cfg.untrack_at_death),
                           step_mode=step_mode, async_judge=async_judge)
    ctx = build_context(pcfg)
    proc = KeyProcessor(pcfg, ctx)
    patients = load_patients(dataset / "patients")
    hist = defaultdict(list)
    for _, rows in iter_events(cfg.events_dir, "history"):
        for r in rows:
            hist[r["patient_id"]].append(r)
    w0 = to_epoch(cfg.window_start)
    envs, boot_rows = {}, []
    for p in patients:
        env, rows = initial_envelope(ctx, pcfg, p, hist[p["patient_id"]], w0)
        envs[p["patient_id"]] = env
        boot_rows += rows
    prod = ListProducer(PARTS)
    Replayer(prod, "patient-events", PARTS, ReplayPlan(cfg.events_dir), final_tick=False,
             log=lambda s: None).run(resume=False)
    recs = []
    for i, (_, part, key, value) in enumerate(prod.records):
        m = decode(value)
        m["_kts"] = 1_000_000 + i
        recs.append((part, m))
    batches = spark_like_batches(recs, PARTS, max_per_batch)
    if cut_bursts:  # extra boundaries at random places (still in partition order)
        rng = random.Random(seed)
        out = []
        for b in batches:
            if len(b) > 4 and rng.random() < 0.5:
                rng.randint(1, len(b) - 1)  # draw kept so the seeded sequence stays the same
                # keep per-partition order: split each partition's slice at the same fraction
                by = defaultdict(list)
                for m in b:
                    by[m.get("patient_id")].append(m)
                first, second = [], []
                for pid, ms in by.items():
                    c = rng.randint(0, len(ms))
                    first += ms[:c]
                    second += ms[c:]
                out += [first, second]
            else:
                out.append(b)
        batches = out
    ls = stream_cls(proc, delay_s=delay_s)
    ls.load_initial(envs)
    if hasattr(ls, "boot_rows"):
        ls.boot_rows(boot_rows)
    for b in batches:
        ls.run_batch(b)
    # end of the replay: once the stream has read everything, one tick just past the window end
    ls.run_batch([decode(encode_tick(to_epoch(cfg.window_end) + 1)) for _ in range(PARTS)])
    ls.drain()
    return ls, boot_rows


def _counters(rows):
    c = Counter()
    import json

    for r in rows:
        if r["kind"] == "stat":
            c.update(json.loads(r["payload"])["c"])
    return c


@pytest.mark.parametrize("step_mode,cut", [("session", False), ("session", True), ("pure", False)])
def test_stream_equals_offline(stream_cfg, stream_dataset, step_mode, cut):
    cfg = stream_cfg()
    part, off_rows = _offline(cfg, stream_dataset)
    ls, boot = _stream(cfg, stream_dataset, step_mode=step_mode, cut_bursts=cut, seed=3)
    assert ls.dropped_late == 0
    rows = boot + ls.rows
    st_changes = [r for r in rows if r["kind"] == "change"]
    rep = compare.compare_all(off_rows, st_changes, None, None)
    assert rep["status_changes"]["identical"], rep["status_changes"]
    assert rep["final_pairs"]["identical"], rep["final_pairs"]
    assert rep["to_confirm"]["rows_with_other_to_confirm"] == rep["to_confirm"]["explained_by_same_day_changes"], rep["to_confirm"]
    c = _counters(rows)
    assert c.get("late_bursts", 0) == 0
    eng = part.eng_b.counters.to_dict()
    s = compare.stream_counters(c)
    for k in compare.ENGINE_KEYS:
        assert s[f"engine_{k}"] == eng.get(k, 0), k
    for k, v in eng["evaluations_by_status"].items():
        assert s[f"engine_evals_{k}"] == v, k
    for k, v in eng["evaluations_by_trigger"].items():
        assert s[f"engine_evals_trigger_{k}"] == v, k
    assert s["engine_events_received_incl_after_death"] == eng["events_received"]
    # judge requests = every text evaluation (initial, admissions, replay)
    assert sum(1 for r in rows if r["kind"] == "judge") == eng["judge_calls"]
    if cut:
        assert c.get("pending_events", 0) > 0  # some bursts really waited for their rest


def test_final_pair_view_matches_offline_candidates(stream_cfg, stream_dataset):
    """The pair rows (last one per pair) give the same candidate picture as the offline replay."""
    import json

    cfg = stream_cfg()
    part, _ = _offline(cfg, stream_dataset)
    ls, boot = _stream(cfg, stream_dataset)
    last = {}
    for r in boot + ls.rows:
        if r["kind"] == "pair":
            last[(r["patient_id"], r["nct_id"])] = json.loads(r["payload"])
    # every pair that ever had a status change has a pair row (also pairs admitted and dropped in one batch)
    assert set(last) == {(r["patient_id"], r["nct_id"]) for r in boot + ls.rows if r["kind"] == "change"}
    tracked = {k: v for k, v in last.items() if v["tracked"]}
    mine = {k: (v["status"], v["blocking"], v["to_confirm"]) for k, v in tracked.items()}
    theirs = {(pid, nct): (ts.status, ts.blocking, ts.to_confirm)
              for pid, d in part.eng_b.trial_statuses.items() for nct, ts in d.items()}
    assert mine == theirs
    kinds = Counter()
    for v in tracked.values():
        if v["status"] in ("possible", "eligible"):
            kinds.update(v["breakdown"])
    off = Counter()
    for (coh, what, k), n in part.finish()["final"].items():
        if what == "candidate_items_by_kind":
            off[k] += n
    assert kinds == off
