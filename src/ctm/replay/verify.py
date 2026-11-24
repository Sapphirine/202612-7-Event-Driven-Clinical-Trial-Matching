"""Prove the counted baselines right: really execute them on a subset of patients.

:func:`execute_strategies` replays the same patients with five real engines,

* B1: ``RecheckAllEngine`` (no timers), one ``process`` call per event;
* B2: ``RecheckAllEngine`` (no timers), one ``process_burst`` call per burst;
* B3: ``RecheckAllEngine`` (no timers); events are only applied to the state,
  and at every midnight each patient with an event that day is re-checked
  with :meth:`~ctm.match.IncrementalEngine.recheck`;
* ours_event / ours_burst: ``IncrementalEngine`` per event / per burst,

with the same candidate gate, and counts evaluations (by status), changed
results, and LLM calls behind a real exact cache keyed by (patient,
criterion, SHA-1 of the patient facts the criterion depends on).
:func:`compare` puts these next to what :class:`~ctm.replay.partition.Partition`
counted for the same patients; every number must be identical.
"""

from __future__ import annotations

import hashlib
import heapq
from collections import Counter
from typing import Any

from ctm.match import DependencyIndex, IncrementalEngine, RecheckAllEngine
from ctm.rules.keys import key_matches
from ctm.state import PatientState, to_epoch
from ctm.state.timeutil import DAY

from .gate import CandidateGate
from .partition import EVAL_STATUSES, STRATEGIES, Partition, ReplayConfig
from .rulesets import RuleSet
from .source import iter_bursts, iter_events


def _never(state, nct) -> bool:
    return False


class FactHasher:
    """SHA-1 of the facts a criterion depends on (memoised per patient key list length)."""

    def __init__(self):
        self._key_memo: dict[tuple[str, str], tuple[int, str]] = {}
        self._set_memo: dict[tuple[str, tuple[str, ...]], tuple[int, str]] = {}

    def _key_hash(self, pid: str, key: str, facts: list) -> str:
        memo = self._key_memo.get((pid, key))
        if memo and memo[0] == len(facts):
            return memo[1]
        h = hashlib.sha1(repr(facts).encode()).hexdigest()
        self._key_memo[(pid, key)] = (len(facts), h)
        return h

    def __call__(self, st: PatientState, patterns: tuple[str, ...]) -> str:
        n = st.n_events
        memo = self._set_memo.get((st.patient_id, patterns))
        if memo and memo[0] == n:
            return memo[1]
        parts = []
        for store in (st.bounds, st.obs, st.points):
            for k in sorted(store):
                if any(key_matches(p, k) for p in patterns):
                    parts.append((k, self._key_hash(st.patient_id, k, store[k])))
        parts.append(("death", repr(st.death)))
        h = hashlib.sha1(repr(parts).encode()).hexdigest()
        self._set_memo[(st.patient_id, patterns)] = (n, h)
        return h


def execute_strategies(cfg: ReplayConfig, rs: RuleSet, patients: list[dict], end: int | None = None) -> dict:
    """Really run the five strategies on ``patients``; returns counts per strategy."""
    w0, w1 = to_epoch(cfg.window_start), to_epoch(cfg.window_end)
    end = end or w1
    index = DependencyIndex(rs.criteria)
    gate = CandidateGate(rs.trials, cfg.gate, (w0, w1))
    counts: Counter = Counter()
    seen: dict[str, set] = {S: set() for S in STRATEGIES}
    hasher = FactHasher()
    crit = index.criteria

    def hook(S, eng_ref):
        def h(pid, cid, t, trig, old, new):
            c = crit[cid]
            phase = "init" if trig == "init" else "replay"
            counts[(S, phase, "evals_" + c.status)] += 1
            if trig == "timer":
                counts[(S, phase, "timer_evals")] += 1
            if old is not None and old.status != new.status:
                counts[(S, phase, "changed")] += 1
            if c.status == "text":
                key = (pid, cid, hasher(eng_ref[0].states[pid], c.depends_on))
                if key not in seen[S]:
                    seen[S].add(key)
                    counts[(S, phase, "llm_cached")] += 1
        return h

    engines: dict[str, Any] = {}
    for S in STRATEGIES:
        ref: list = [None]
        if S.startswith("ours"):
            e = IncrementalEngine(index, gate=_never, use_timers=cfg.use_timers, ignore_after_death=True,
                                  on_evaluate=hook(S, ref))
        else:
            e = RecheckAllEngine(index, gate=_never, use_timers=False, ignore_after_death=True,
                                 on_evaluate=hook(S, ref))
        ref[0] = e
        engines[S] = e

    pids = sorted(p["patient_id"] for p in patients)
    recs = {p["patient_id"]: p for p in patients}
    states = {S: {pid: PatientState(recs[pid]) for pid in pids} for S in STRATEGIES}
    for _, rows in iter_events(cfg.events_dir, "history", pids):
        for r in rows:
            a = states["B1"][r["patient_id"]]
            if a.death_ts is not None and r["ts"] > a.death_ts:
                continue
            for S in STRATEGIES:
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
    x3 = engines["B3"]

    def close_day(mid):
        for pid in sorted(active):
            x3.recheck(pid, as_of=mid)
        active.clear()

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
                close_day(t)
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
                engines["B1"].process(ev)
                engines["ours_event"].process(ev)
                applied.append(ev)
            if not applied:
                continue
            engines["B2"].process_burst(applied)
            engines["ours_burst"].process_burst(applied)
            x3.advance_time(ts)
            for ev in applied:
                x3.states[pid].apply(ev)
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
    """Executed vs counted, strategy by strategy. ``identical`` is True only if every number agrees."""
    ex = execute_strategies(cfg, rs, patients)["counts"]
    tot, p = counted_strategies(cfg, rs, patients)
    init_text = tot[("common", "init_text")] + tot[("common", "admit_text")]
    table: dict[str, dict] = {}
    ok = True
    for S in STRATEGIES:
        row = {}
        for s in EVAL_STATUSES:
            row[f"evaluations_{s}"] = (ex[(S, "replay", "evals_" + s)], tot[(S, "evals_" + s)])
        row["results_changed"] = (ex[(S, "replay", "changed")], tot[(S, "changed")])
        row["llm_calls_exact_cache"] = (ex[(S, "replay", "llm_cached")], tot[(S, "llm_cached")])
        row["llm_calls_exact_cache_initial_and_admission"] = (ex[(S, "init", "llm_cached")], init_text)
        if S.startswith("ours"):
            row["timer_firings"] = (ex[(S, "replay", "timer_evals")], tot[(S, "timer_evals")])
        for s in EVAL_STATUSES:
            row[f"initial_and_admission_evaluations_{s}"] = (
                ex[(S, "init", "evals_" + s)], tot[("common", "init_" + s)] + tot[("common", "admit_" + s)])
        for k, (a, b) in row.items():
            if a != b:
                ok = False
        table[S] = {k: {"executed": a, "counted": b} for k, (a, b) in row.items()}
    return {"patients": len(patients), "events": tot[("common", "events")], "bursts": tot[("common", "bursts")],
            "identical": ok, "table": table}
