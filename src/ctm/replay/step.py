"""The per-patient step as a pure, serialisable function (for Spark and friends).

    blob1, changes = patient_step(ctx, blob0, burst)          # one burst of events
    blob1, changes = patient_step(ctx, blob0, None, until=t)  # timers only (no event)

``ctx`` (:class:`StepContext`) holds only immutable, shareable things: the
dependency index of the rules, the candidate gate, the engine options. The
blob is a JSON-able dict with everything about one patient: the patient state,
tracked trials, criterion results, trial statuses, pending engine timers,
pending gate (age) timers, and the patient's clock. Nothing else is kept
between calls, so a stream processor can store the blob as keyed state.

This is the same logic the local replay runs (one ``IncrementalEngine`` with
``process_burst``, ``ignore_after_death=True`` and the candidate gate); the
test ``tests/replay/test_step.py`` checks that stepping blob by blob gives the
same results and status changes as the long-running engine.

Mapping onto Spark Structured Streaming (next stage):

* events arrive from Kafka; each micro-batch is grouped by ``patient_id``
  (bursts are already contiguous per patient and second);
* stateful processing keyed by ``patient_id`` (``transformWithStateInPandas`` /
  ``applyInPandasWithState``) keeps the blob as the key's state, calls
  :func:`patient_step` for each burst in time order, and registers an
  event-time timer at :func:`next_wakeup` (the earliest criterion or gate
  timer); when the timer expires it calls ``patient_step(ctx, blob, None, until=t)``;
* ``ctx`` is built once per executor from the broadcast rules file, with the
  production flags ``lazy_text=True`` (the cascade: text criteria of ruled-out
  pairs are not sent to the LLM; their ids stay in the blob's ``stale`` list and
  are judged in the step in which the pair reopens) and ``untrack_at_death=True``
  (a death reports every pair ``ineligible`` once, then the blob keeps no pairs,
  results or timers, so the key's state shrinks to the patient facts);
* the judge (local model, cloud fallback, answer cache) is called inside the
  step, so one micro-batch makes the LLM calls of its bursts; with the cascade a
  call can also come from a timer step (a deferred criterion released when a
  time window closes);
* the returned status changes go to PostgreSQL from ``foreachBatch``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Mapping

from ctm.match import DependencyIndex, IncrementalEngine, StatusChange
from ctm.state import PatientState, to_epoch

from .gate import CandidateGate
from .rulesets import RuleSet


def _never(state, nct) -> bool:
    return False


@dataclass(frozen=True)
class StepContext:
    index: DependencyIndex
    gate: CandidateGate
    use_timers: bool = True
    lazy_text: bool = False          # engine cascade: do not judge text criteria of ruled-out pairs
    untrack_at_death: bool = False   # engine: drop a patient's pairs when they die
    async_judge: bool = False        # engine: text criteria wait for answers (requests + answer book)

    @classmethod
    def from_ruleset(cls, rs: RuleSet, gate_mode: str, window: tuple[int, int], use_timers: bool = True,
                     lazy_text: bool = False, untrack_at_death: bool = False, async_judge: bool = False):
        return cls(DependencyIndex(rs.criteria), CandidateGate(rs.trials, gate_mode, window), use_timers,
                   lazy_text, untrack_at_death, async_judge)

    def engine(self) -> IncrementalEngine:
        return IncrementalEngine(self.index, gate=_never, use_timers=self.use_timers, ignore_after_death=True,
                                 lazy_text=self.lazy_text, untrack_at_death=self.untrack_at_death,
                                 async_judge=self.async_judge)


def _load(ctx: StepContext, blob: Mapping[str, Any]) -> IncrementalEngine:
    eng = ctx.engine()
    eng.clock = int(blob["clock"])
    eng.import_patient(blob["engine"])
    return eng


def _dump(eng: IncrementalEngine, pid: str, gate_timers: Iterable) -> dict:
    return {"clock": eng.clock, "engine": eng.export_patient(pid),
            "gate_timers": sorted([int(t), n] for t, n in gate_timers)}


def new_patient(ctx: StepContext, record: Mapping[str, Any], history: Iterable[Mapping[str, Any]],
                as_of) -> tuple[dict, list[StatusChange]]:
    """Blob for a patient: history applied (events after death ignored), gate applied at ``as_of``."""
    st = PatientState(record)
    for e in history:
        d = st.death_ts
        if d is not None and to_epoch(e["ts"]) > d:
            continue
        st.apply(e)
    t = to_epoch(as_of)
    eng = ctx.engine()
    changes = eng.add_patient(st, as_of=t)
    admit, timers = ctx.gate.initial(st, t)
    for nct in admit:
        changes += eng.track(st.patient_id, nct)
    return _dump(eng, st.patient_id, timers), changes


def _fire_gate_timers(ctx, eng, pid, gate_timers, upto: int, changes: list) -> list:
    """Admit pairs whose age timer is due at or before ``upto`` (advancing the clock to each)."""
    rest = []
    for t, nct in sorted(gate_timers):
        if t > upto:
            rest.append((t, nct))
            continue
        changes += eng.advance_time(t)
        st = eng.states[pid]
        if nct not in eng.tracked[pid] and ctx.gate.admits(st, nct, t):
            changes += eng.track(pid, nct)
    return rest


def patient_step(ctx: StepContext, blob: Mapping[str, Any], burst: list[Mapping[str, Any]] | None,
                 until=None) -> tuple[dict, list[StatusChange]]:
    """Apply one burst (or, with ``burst=None``, just move the patient's clock to ``until``)."""
    eng = _load(ctx, blob)
    pid = blob["engine"]["patient_id"]
    timers = [tuple(x) for x in blob.get("gate_timers", [])]
    changes: list[StatusChange] = []
    if burst:
        ts = to_epoch(burst[0]["ts"])
        timers = _fire_gate_timers(ctx, eng, pid, timers, ts, changes)
        st = eng.states[pid]
        applied = []
        for e in burst:  # death may be inside the burst; later events of the same second still count
            if st.death_ts is not None and ts > st.death_ts:
                continue
            applied.append(e)
        if applied:
            changes += eng.process_burst(applied)
            admit, new_t = ctx.gate.on_burst(eng.states[pid], applied, ts, eng.tracked[pid])
            for nct in admit:
                changes += eng.track(pid, nct)
            timers += new_t  # age timers are always in the future
    else:
        t = to_epoch(until)
        timers = _fire_gate_timers(ctx, eng, pid, timers, t, changes)
        changes += eng.advance_time(t)
    return _dump(eng, pid, timers), changes


def patient_answers(ctx: StepContext, blob: Mapping[str, Any], answers: list[Mapping[str, Any]],
                    at=None) -> tuple[dict, list[StatusChange]]:
    """Apply judge answers (``async_judge``) at the patient's clock, or at ``at`` if later.

    Moving the clock first fires every gate and criterion timer due by then (as
    ``patient_step(..., until=at)`` would), then the answers are applied.
    """
    eng = _load(ctx, blob)
    pid = blob["engine"]["patient_id"]
    timers = [tuple(x) for x in blob.get("gate_timers", [])]
    changes: list[StatusChange] = []
    if at is not None and to_epoch(at) > eng.clock:
        t = to_epoch(at)
        timers = _fire_gate_timers(ctx, eng, pid, timers, t, changes)
        changes += eng.advance_time(t)
    changes += eng.apply_answers(pid, answers)
    return _dump(eng, pid, timers), changes


def next_wakeup(blob: Mapping[str, Any]) -> int | None:
    """Earliest time at which this patient changes without a new event (criterion or gate timer)."""
    ts = [int(t) for t in blob["engine"]["timers"].values()] + [int(t) for t, _ in blob.get("gate_timers", [])]
    return min(ts) if ts else None
