"""Prove the counted baselines right: really execute them on a subset of patients.

:func:`execute_strategies` replays the same patients with real engines:

* B1 / B1+cascade: ``RecheckAllEngine`` (no timers, ``lazy_text`` off / on), one
  ``process`` call per event;
* B2 / B2+cascade: the same, one ``process_burst`` call per burst;
* B3 / B3+cascade: the same; events are only applied to the state, and at
  every midnight each patient with an event that day is re-checked with
  :meth:`~ctm.match.IncrementalEngine.recheck`;
* ours_event / ours_burst: ``IncrementalEngine`` per event / per burst with the
  run's options (``lazy_text``, timers),

all with the same candidate gate and the same death handling. Each engine
counts evaluations (by status), changed results, judge calls, and judge calls
behind two real caches: a whole-record cache (key: patient, criterion, number
of facts in the record and death) and a dependency-keyed cache (key: patient,
criterion, hash of exactly the facts the criterion depends on). Only the last
key per (patient, criterion) is kept: facts only grow, so an older key can
never come back and this equals an unbounded cache, in bounded memory.
:func:`compare` puts these next to what :class:`~ctm.replay.partition.Partition`
counted for the same patients; every number must be identical.
"""

from __future__ import annotations

import hashlib
import heapq
from collections import Counter
from typing import Any

from ctm.match import DependencyIndex, IncrementalEngine, RecheckAllEngine
from ctm.match.facts import FactHasher  # noqa: F401  (moved there; re-exported for old imports)
from ctm.state import PatientState, to_epoch
from ctm.state.timeutil import DAY

from .gate import CandidateGate
from .partition import B_STRATS, EVAL_STATUSES, Partition, ReplayConfig
from .rulesets import RuleSet
from .source import iter_bursts, iter_events

ENGINES = ("B1", "B1c", "B2", "B2c", "B3", "B3c", "ours_event", "ours_burst")


def _never(state, nct) -> bool:
    return False


def execute_strategies(cfg: ReplayConfig, rs: RuleSet, patients: list[dict], end: int | None = None) -> dict:
    """Really run every strategy variant on ``patients``; returns counts per engine."""
    w0, w1 = to_epoch(cfg.window_start), to_epoch(cfg.window_end)
    end = end or w1
    index = DependencyIndex(rs.criteria)
    gate = CandidateGate(rs.trials, cfg.gate, (w0, w1))
    counts: Counter = Counter()
    # Cache: the key of the last call per (patient, criterion). Facts only grow, so a key once
    # replaced never comes back and "same as the last key" is exactly "seen before".
    last_dep: dict[str, dict] = {S: {} for S in ENGINES}
    last_rec: dict[str, dict] = {S: {} for S in ENGINES}
    hasher = FactHasher()
    crit = index.criteria

    def hook(S, ref):
        def h(pid, cid, t, trig, old, new):
            c = crit[cid]
            phase = "init" if trig == "init" else "replay"
            counts[(S, phase, "evals_" + c.status)] += 1
            if trig == "timer":
                counts[(S, phase, "timer_evals")] += 1
            if old is not None and old.status != new.status:
                counts[(S, phase, "changed")] += 1
            if c.status == "text":
                st = ref[0].states[pid]
                k = hasher(st, c.depends_on)
                if last_dep[S].get((pid, cid)) != k:
                    last_dep[S][(pid, cid)] = k
                    counts[(S, phase, "llm_dep")] += 1
                k = (st.n_events, st.death)
                if last_rec[S].get((pid, cid)) != k:
                    last_rec[S][(pid, cid)] = k
                    counts[(S, phase, "llm_record")] += 1
        return h

    engines: dict[str, Any] = {}
    for S in ENGINES:
        ref: list = [None]
        common = dict(gate=_never, ignore_after_death=True, untrack_at_death=cfg.untrack_at_death,
                      on_evaluate=hook(S, ref))
        if S.startswith("ours"):
            e = IncrementalEngine(index, use_timers=cfg.use_timers, lazy_text=cfg.lazy_text, **common)
        else:
            e = RecheckAllEngine(index, use_timers=False, lazy_text=S.endswith("c"), **common)
        ref[0] = e
        engines[S] = e
    B3s = [engines["B3"], engines["B3c"]]

    pids = sorted(p["patient_id"] for p in patients)
    recs = {p["patient_id"]: p for p in patients}
    states = {S: {pid: PatientState(recs[pid]) for pid in pids} for S in ENGINES}
    for _, rows in iter_events(cfg.events_dir, "history", pids):
        for r in rows:
            a = states["B1"][r["patient_id"]]
            if a.death_ts is not None and r["ts"] > a.death_ts:
                continue
            for S in ENGINES:
                states[S][r["patient_id"]].apply(r)

    def admit(pid, nct):
        for e in engines.values():
            e.track(pid, nct)

    gate_heap: list = []
    for pid in pids:
        for S, e in engines.items():
            e.add_patient(states[S][pid], as_of=w0)
        a, timers = gate.initial(engines["ours_burst"].states[pid], w0)
        for nct in a:
            admit(pid, nct)
        for w, nct in timers:
            heapq.heappush(gate_heap, (w, pid, nct))

    active: set[str] = set()
    cur_day = None

    def until(ts):
        nonlocal cur_day
        while True:
            cands = []
            if cur_day is not None and (cur_day + 1) * DAY <= ts:
                cands.append(((cur_day + 1) * DAY, 0))
            if gate_heap and gate_heap[0][0] <= ts:
                cands.append((gate_heap[0][0], 1))
            if not cands:
                return
            t, kind = min(cands)
            for e in engines.values():
                e.advance_time(t)
            if kind == 0:
                for pid in sorted(active):
                    for x3 in B3s:
                        x3.recheck(pid, as_of=t)
                active.clear()
                cur_day = None
            else:
                while gate_heap and gate_heap[0][0] == t:
                    _, pid, nct = heapq.heappop(gate_heap)
                    st = engines["ours_burst"].states[pid]
                    if nct not in engines["ours_burst"].tracked[pid] and gate.admits(st, nct, t):
                        admit(pid, nct)

    for _, rows in iter_events(cfg.events_dir, "replay", pids, cfg.replay_months):
        for ts, pid, evs in iter_bursts(rows):
            until(ts)
            if cur_day is None:
                cur_day = ts // DAY
            st = engines["ours_event"].states[pid]
            applied = []
            for ev in evs:
                if st.death_ts is not None and ts > st.death_ts:
                    continue
                for S in ("B1", "B1c", "ours_event"):
                    engines[S].process(ev)
                applied.append(ev)
            if not applied:
                continue
            for S in ("B2", "B2c", "ours_burst"):
                engines[S].process_burst(applied)
            for x3 in B3s:
                x3.advance_time(ts)
                for ev in applied:
                    x3.states[pid].apply(ev)
                if cfg.untrack_at_death and any(ev["kind"] == "death" for ev in applied):
                    for nct in sorted(x3.tracked[pid]):  # same death policy: dead patients' pairs dropped
                        x3.untrack(pid, nct)
            active.add(pid)
            a, timers = gate.on_burst(engines["ours_burst"].states[pid], applied, ts,
                                      engines["ours_burst"].tracked[pid])
            for nct in a:
                admit(pid, nct)
            for w, nct in timers:
                heapq.heappush(gate_heap, (w, pid, nct))
    until(end)
    for e in engines.values():
        e.advance_time(end)
    return {"counts": counts, "engines": {S: e.counters.to_dict() for S, e in engines.items()}}


def counted_strategies(cfg: ReplayConfig, rs: RuleSet, patients: list[dict]) -> tuple[Counter, Partition]:
    """Run the counting replay (Partition) on the same patients; totals by (strategy, metric)."""
    import dataclasses

    c2 = dataclasses.replace(cfg, consistency_fraction=0.0, record_status_changes=False, out_dir=None)
    p = Partition(c2, rs, patients)
    p.run()
    tot: Counter = Counter()
    for (m, coh, S, metric), n in p.acc.items():
        tot[(S, metric)] += n
    return tot, p


def compare(cfg: ReplayConfig, rs: RuleSet, patients: list[dict]) -> dict:
    """Executed vs counted, variant by variant. ``identical`` is True only if every number agrees."""
    ex = execute_strategies(cfg, rs, patients)["counts"]
    tot, p = counted_strategies(cfg, rs, patients)
    init = {s: tot[("common", "init_" + s)] + tot[("common", "admit_" + s)] for s in EVAL_STATUSES}
    init_casc = tot[("common", "init_text_cascade")] + tot[("common", "admit_text_cascade")]
    table: dict[str, dict] = {}

    def put(name, pairs):
        table[name] = {k: {"executed": a, "counted": b} for k, (a, b) in pairs.items()}

    for S in B_STRATS:
        Sc = S + "c"
        row = {f"evaluations_{s}": (ex[(S, "replay", "evals_" + s)], tot[(S, "evals_" + s)])
               for s in EVAL_STATUSES}
        row["results_changed"] = (ex[(S, "replay", "changed")], tot[(S, "changed")])
        row["llm_no_cache"] = (ex[(S, "replay", "evals_text")], tot[(S, "evals_text")])
        row["llm_record_cache"] = (ex[(S, "replay", "llm_record")], tot[(S, "evals_text")] - tot[(S, "llm_record_hit")])
        row["llm_dep_cache"] = (ex[(S, "replay", "llm_dep")], tot[(S, "llm_dep")])
        row["initial_and_admission_llm"] = (ex[(S, "init", "evals_text")], init["text"])
        put(S, row)
        rowc = {f"evaluations_{s}": (ex[(Sc, "replay", "evals_" + s)], tot[(S, "evals_" + s)])
                for s in EVAL_STATUSES if s != "text"}
        rowc["results_changed"] = (ex[(Sc, "replay", "changed")], tot[(S, "changed")])
        rowc["llm_no_cache"] = (ex[(Sc, "replay", "evals_text")], tot[(S, "llm_cascade")])
        rowc["llm_record_cache"] = (ex[(Sc, "replay", "llm_record")],
                                    tot[(S, "llm_cascade")] - tot[(S, "llm_record_hit_cascade")])
        rowc["llm_dep_cache"] = (ex[(Sc, "replay", "llm_dep")], tot[(S, "llm_dep_cascade")])
        rowc["initial_and_admission_llm"] = (ex[(Sc, "init", "evals_text")], init_casc)
        put(S + "+cascade", rowc)
    for S in ("ours_event", "ours_burst"):
        row = {f"evaluations_{s}": (ex[(S, "replay", "evals_" + s)], tot[(S, "evals_" + s)])
               for s in EVAL_STATUSES}
        row["results_changed"] = (ex[(S, "replay", "changed")], tot[(S, "changed")])
        row["timer_firings"] = (ex[(S, "replay", "timer_evals")], tot[(S, "timer_evals")])
        row["llm_dep_cache"] = (ex[(S, "replay", "llm_dep")], tot[(S, "evals_text")])
        row["initial_and_admission_llm"] = (ex[(S, "init", "evals_text")],
                                            tot[("ours", "init_judge_calls")] + tot[("ours", "admit_judge_calls")])
        put(S, row)
    ok = all(x["executed"] == x["counted"] for row in table.values() for x in row.values())
    return {"patients": len(patients), "events": tot[("common", "events")], "bursts": tot[("common", "bursts")],
            "config": {"gate": cfg.gate, "lazy_text": cfg.lazy_text, "untrack_at_death": cfg.untrack_at_death,
                       "use_timers": cfg.use_timers},
            "identical": ok, "table": table}
