"""Matching engines: keep (patient, trial) statuses current as events arrive.

Two engines share one interface and differ only in *which* criteria they
re-check after an event:

* :class:`IncrementalEngine` - only criteria whose dependency keys match the
  event (via :class:`DependencyIndex`); this is the method of the project.
* :class:`RecheckAllEngine` - every tracked criterion of the patient (the
  baseline "re-check everything on every event").

Both keep a timer per (patient, criterion) at the result's ``next_change_at``
(unless ``use_timers=False``) so results that change with time alone are
updated by :meth:`advance_time`.

Clock
-----
The engine has one clock: the largest event time or ``advance_time`` target
seen so far. :meth:`process_batch` sorts events by time and handles each group
of equal-time events together: fire due timers up to that time, apply all the
events of the group, then re-evaluate affected criteria once at the clock. A
late event (time before the clock) is applied and its criteria re-evaluated
at the current clock, which gives the same result as if it had arrived on time
(the patient state does not depend on arrival order).

Candidate gate
--------------
``gate(state, nct_id) -> bool`` decides which pairs are tracked. It is called
when a patient is added (and for every patient when a trial is added). Use
:meth:`track` / :meth:`untrack` to change the tracked set later. Default: all pairs.

Death
-----
A ``death`` event re-evaluates every tracked criterion of the patient (results
freeze at the time of death, see :func:`ctm.match.evaluation.evaluate`) and makes
every tracked trial ``ineligible``.

With ``ignore_after_death=True`` (default False, the old behaviour), an event
whose time is strictly after the patient's recorded death is not applied and
re-evaluates nothing; it is counted in ``counters.events_after_death``.
(Results are frozen at death either way; this only avoids pointless work.)

Bursts and replay hooks (additive, opt-in)
------------------------------------------
* :meth:`process_burst` processes one *burst* (all events of one patient with
  the same timestamp): apply them all, then evaluate the union of affected
  criteria once. :meth:`process_batch` already groups equal-time events this
  way; ``process_burst`` only checks that the input really is one burst.
* :meth:`recheck` re-evaluates chosen (default: all tracked) criteria of a
  patient now (used to execute the nightly-batch baseline).
* ``on_evaluate(pid, cid, t, trigger, old_result, new_result)`` is called after
  every criterion evaluation when given (accounting, tracing).
* :meth:`export_patient` / :meth:`import_patient` / :meth:`drop_patient` move one
  patient's bookkeeping (state, tracked pairs, results, statuses, timers) in
  and out of an engine as a JSON-able dict, so a per-patient step can be a pure
  function of (patient blob, burst) -> (new blob, changes).
"""

from __future__ import annotations

import heapq
from collections import defaultdict
from dataclasses import dataclass, field
from itertools import groupby
from typing import Any, Callable, Iterable, Mapping

from ctm.rules.keys import event_key
from ctm.rules.model import Criterion
from ctm.state.patient_state import PatientState
from ctm.state.timeutil import to_epoch, to_iso

from .evaluation import DEFAULT_POLICY, Judge, Policy, Result, evaluate_criterion
from .index import DependencyIndex
from .trial import TrialStatus, trial_status

Gate = Callable[[PatientState, str], bool]
EvalHook = Callable[[str, str, int, str, "Result | None", Result], None]
"""``on_evaluate(patient_id, criterion_id, t, trigger, old_result, new_result)``."""


def all_pairs(state: PatientState, nct_id: str) -> bool:
    """Default candidate gate: track every (patient, trial) pair."""
    return True


@dataclass
class Counters:
    """Work done by an engine (the numbers experiment 1 reports)."""

    events_received: int = 0
    events_applied: int = 0
    duplicate_events: int = 0
    unknown_patient_events: int = 0
    patients_added: int = 0
    criterion_evaluations: int = 0
    evaluations_changed: int = 0
    evaluations_by_status: dict[str, int] = field(
        default_factory=lambda: {"rule": 0, "text": 0, "unobservable": 0})
    evaluations_by_trigger: dict[str, int] = field(
        default_factory=lambda: {"init": 0, "event": 0, "timer": 0})
    judge_calls: int = 0
    timers_scheduled: int = 0
    timers_fired: int = 0
    trial_status_updates: int = 0
    status_changes: int = 0
    events_after_death: int = 0

    @property
    def llm_calls_needed(self) -> int:
        """Evaluations of ``text`` criteria = LLM calls the method would make (no cache)."""
        return self.evaluations_by_status["text"]

    def to_dict(self) -> dict[str, Any]:
        d = {k: (dict(v) if isinstance(v, dict) else v) for k, v in self.__dict__.items()}
        d["llm_calls_needed"] = self.llm_calls_needed
        return d


@dataclass(frozen=True, slots=True)
class StatusChange:
    """A (patient, trial) status or blocking count changed. ``old_*`` None = newly tracked;
    ``new_*`` None = no longer tracked."""

    patient_id: str
    nct_id: str
    ts: int
    old_status: str | None
    new_status: str | None
    old_blocking: int | None
    new_blocking: int | None
    trigger: str

    def to_dict(self) -> dict[str, Any]:
        return {"patient_id": self.patient_id, "nct_id": self.nct_id, "ts": to_iso(self.ts),
                "old_status": self.old_status, "new_status": self.new_status,
                "old_blocking": self.old_blocking, "new_blocking": self.new_blocking,
                "trigger": self.trigger}


@dataclass
class Snapshot:
    """Statuses of every tracked pair: criteria[(pid, cid)] and trials[(pid, nct)] -> (status, blocking)."""

    criteria: dict[tuple[str, str], str]
    trials: dict[tuple[str, str], tuple[str, int]]

    def diff(self, other: "Snapshot") -> list[tuple[str, tuple[str, str], Any, Any]]:
        """Mismatches ``(kind, key, mine, theirs)``; empty when identical."""
        out = []
        for kind, a, b in (("criterion", self.criteria, other.criteria), ("trial", self.trials, other.trials)):
            for k in sorted(set(a) | set(b)):
                if a.get(k) != b.get(k):
                    out.append((kind, k, a.get(k), b.get(k)))
        return out


class _Engine:
    """Shared machinery; subclasses define :meth:`_affected`."""

    name = "base"

    def __init__(
        self,
        criteria: Iterable[Criterion] | DependencyIndex,
        *,
        policy: Policy = DEFAULT_POLICY,
        judge: Judge | None = None,
        gate: Gate | None = None,
        use_timers: bool = True,
        ignore_after_death: bool = False,
        on_evaluate: EvalHook | None = None,
    ):
        self.index = criteria if isinstance(criteria, DependencyIndex) else DependencyIndex(criteria)
        self.policy = policy
        self.judge = judge
        self.gate = gate or all_pairs
        self.use_timers = use_timers
        self.ignore_after_death = ignore_after_death
        self.on_evaluate = on_evaluate
        self.clock: int | None = None
        self.counters = Counters()
        self.states: dict[str, PatientState] = {}
        self.tracked: dict[str, set[str]] = {}
        self._tracked_cids: dict[str, set[str]] = {}
        self.results: dict[str, dict[str, Result]] = {}
        self.trial_statuses: dict[str, dict[str, TrialStatus]] = {}
        self._heap: list[tuple[int, str, str]] = []
        self._timer_at: dict[tuple[str, str], int] = {}

    # ------------------------------------------------------------------ API

    def add_patient(self, patient: Mapping[str, Any] | PatientState, as_of=None) -> list[StatusChange]:
        """Register a patient, choose candidate trials with the gate, evaluate them.

        ``as_of`` is required for the very first call (the engine has no clock yet).
        """
        st = patient if isinstance(patient, PatientState) else PatientState(patient)
        if st.patient_id in self.states:
            raise ValueError(f"patient {st.patient_id!r} already added")
        changes = self._advance_to(self._time(as_of))
        pid = st.patient_id
        self.states[pid] = st
        self.tracked[pid] = set()
        self._tracked_cids[pid] = set()
        self.results[pid] = {}
        self.trial_statuses[pid] = {}
        self.counters.patients_added += 1
        for nct in self.index.trials:
            if self.gate(st, nct):
                changes += self.track(pid, nct)
        return changes

    def track(self, patient_id: str, nct_id: str) -> list[StatusChange]:
        """Start tracking one pair and evaluate all its criteria now."""
        if nct_id in self.tracked[patient_id]:
            return []
        self.tracked[patient_id].add(nct_id)
        t = self._now()
        for cid in self._criteria_of(nct_id):
            self._tracked_cids[patient_id].add(cid)
            self._evaluate(patient_id, cid, t, "init")
        return self._update_trials(patient_id, [nct_id], t, "init")

    def untrack(self, patient_id: str, nct_id: str) -> list[StatusChange]:
        """Stop tracking one pair (drops its results and timers)."""
        if nct_id not in self.tracked.get(patient_id, ()):
            return []
        self.tracked[patient_id].discard(nct_id)
        for cid in self.index.criteria_of(nct_id):
            self._tracked_cids[patient_id].discard(cid)
            self.results[patient_id].pop(cid, None)
            self._timer_at.pop((patient_id, cid), None)
        old = self.trial_statuses[patient_id].pop(nct_id, None)
        if old is None:
            return []
        self.counters.status_changes += 1
        return [StatusChange(patient_id, nct_id, self._now(), old.status, None, old.blocking, None, "untrack")]

    def add_trial(self, criteria: Iterable[Criterion]) -> list[StatusChange]:
        """Add (or replace) trials; every patient passing the gate starts tracking them."""
        crits = list(criteria)
        changes: list[StatusChange] = []
        for nct in sorted({c.nct_id for c in crits}):
            if nct in self.index.by_trial:
                changes += self.remove_trial(nct)
        for c in crits:
            self.index.add(c)
        for nct in sorted({c.nct_id for c in crits}):
            for pid, st in self.states.items():
                if self.gate(st, nct):
                    changes += self.track(pid, nct)
        return changes

    def remove_trial(self, nct_id: str) -> list[StatusChange]:
        changes: list[StatusChange] = []
        for pid in self.states:
            changes += self.untrack(pid, nct_id)
        self.index.remove_trial(nct_id)
        return changes

    def process(self, event: Mapping[str, Any]) -> list[StatusChange]:
        """Apply one event; return the (patient, trial) status changes it caused."""
        return self.process_batch([event])

    def process_batch(self, events: Iterable[Mapping[str, Any]]) -> list[StatusChange]:
        """Apply many events (e.g. one micro-batch); equal-time events are handled together."""
        evs = [(to_epoch(e["ts"]), e) for e in events]
        self.counters.events_received += len(evs)
        evs.sort(key=lambda x: x[0])
        changes: list[StatusChange] = []
        for ts, group in groupby(evs, key=lambda x: x[0]):
            changes += self._advance_to(ts)
            t = self._now()
            touched: dict[str, set[str]] = defaultdict(set)
            for _, e in group:
                pid = str(e["patient_id"])
                if pid not in self.states:
                    self.counters.unknown_patient_events += 1
                    changes += self.add_patient({"patient_id": pid}, as_of=t)
                if self.ignore_after_death:
                    d = self.states[pid].death_ts
                    if d is not None and ts > d:
                        self.counters.events_after_death += 1
                        continue
                if not self.states[pid].apply(e):
                    self.counters.duplicate_events += 1
                    continue
                self.counters.events_applied += 1
                touched[pid].add(event_key(e))
            for pid, keys in touched.items():
                if "demo:death" in keys:
                    cids = set(self._tracked_cids[pid])
                else:
                    cids = self._affected(pid, keys)
                ncts = set()
                for cid in sorted(cids):
                    if self._evaluate(pid, cid, t, "event"):
                        ncts.add(self.index.criteria[cid].nct_id)
                if "demo:death" in keys:
                    ncts = set(self.tracked[pid])
                changes += self._update_trials(pid, sorted(ncts), t, "event")
        return changes

    def process_burst(self, events: Iterable[Mapping[str, Any]]) -> list[StatusChange]:
        """Process one burst: all events of one patient with one timestamp.

        All events are applied first, then the union of the criteria they
        affect is evaluated once (each criterion at most once). Raises
        ``ValueError`` if the events are not one patient / one timestamp.
        """
        evs = list(events)
        if not evs:
            return []
        pids = {str(e["patient_id"]) for e in evs}
        tss = {to_epoch(e["ts"]) for e in evs}
        if len(pids) != 1 or len(tss) != 1:
            raise ValueError(f"not one burst: {len(pids)} patients, {len(tss)} timestamps")
        return self.process_batch(evs)

    def recheck(self, patient_id: str, as_of=None, criteria: Iterable[str] | None = None,
                trigger: str = "event") -> list[StatusChange]:
        """Re-evaluate criteria of one patient now (default: all tracked ones).

        Moves the clock to ``as_of`` first (firing due timers). Used to execute
        baselines such as a nightly batch that re-checks everything.
        """
        if as_of is not None:
            self._advance_to(to_epoch(as_of))
        t = self._now()
        cids = self._tracked_cids[patient_id] if criteria is None else (
            set(criteria) & self._tracked_cids[patient_id])
        ncts = set()
        for cid in sorted(cids):
            if self._evaluate(patient_id, cid, t, trigger):
                ncts.add(self.index.criteria[cid].nct_id)
        return self._update_trials(patient_id, sorted(ncts), t, trigger)

    def advance_time(self, to) -> list[StatusChange]:
        """Move the clock forward to ``to``, firing every timer due at or before it."""
        to = to_epoch(to)
        changes: list[StatusChange] = []
        while self._heap and self._heap[0][0] <= to:
            t = self._heap[0][0]
            if self.clock is None or t > self.clock:
                self.clock = t
            due: dict[str, list[str]] = defaultdict(list)
            while self._heap and self._heap[0][0] == t:
                _, pid, cid = heapq.heappop(self._heap)
                if self._timer_at.get((pid, cid)) == t:
                    del self._timer_at[(pid, cid)]
                    due[pid].append(cid)
            for pid, cids in due.items():
                ncts = set()
                for cid in sorted(set(cids)):
                    if cid not in self._tracked_cids[pid]:
                        continue
                    self.counters.timers_fired += 1
                    if self._evaluate(pid, cid, t, "timer"):
                        ncts.add(self.index.criteria[cid].nct_id)
                changes += self._update_trials(pid, sorted(ncts), t, "timer")
        if self.clock is None or to > self.clock:
            self.clock = to
        return changes

    def full_recompute(self, as_of=None, patients: Iterable[str] | None = None) -> Snapshot:
        """Evaluate every tracked pair from scratch at ``as_of`` (default: the clock).

        ``patients`` restricts the recomputation to some patients (default all).
        Does not change the engine or its counters (the judge is still called
        for text criteria).
        """
        t = self._time(as_of)
        crit_out: dict[tuple[str, str], str] = {}
        trial_out: dict[tuple[str, str], tuple[str, int]] = {}
        pids = self.states if patients is None else [p for p in patients if p in self.states]
        for pid in pids:
            st = self.states[pid]
            deceased = st.death_ts is not None and st.death_ts <= t
            for nct in self.tracked[pid]:
                pairs = []
                for cid in self._criteria_of(nct):
                    crit = self.index.criteria[cid]
                    s = evaluate_criterion(crit, st, t, self.policy, self.judge).status
                    crit_out[(pid, cid)] = s
                    pairs.append((crit, s))
                ts = trial_status(pairs, deceased)
                trial_out[(pid, nct)] = (ts.status, ts.blocking)
        return Snapshot(crit_out, trial_out)

    def snapshot(self, patients: Iterable[str] | None = None) -> Snapshot:
        """The statuses the engine currently holds (same shape as :meth:`full_recompute`)."""
        keep = None if patients is None else set(patients)
        crit_out = {(pid, cid): r.status for pid, rs in self.results.items()
                    if keep is None or pid in keep for cid, r in rs.items()}
        trial_out = {(pid, nct): (ts.status, ts.blocking)
                     for pid, d in self.trial_statuses.items() if keep is None or pid in keep
                     for nct, ts in d.items()}
        return Snapshot(crit_out, trial_out)

    # ------------------------------------------------ per-patient bookkeeping

    def export_patient(self, patient_id: str) -> dict[str, Any]:
        """One patient's state and bookkeeping as a JSON-able dict.

        Contains the patient state, tracked trials, criterion results, trial
        statuses and pending timers. Engine-wide things (rules, policy, judge,
        gate, counters, clock) are not included.
        """
        pid = patient_id
        return {
            "patient_id": pid,
            "state": self.states[pid].to_dict(),
            "tracked": sorted(self.tracked[pid]),
            "results": {cid: r.to_dict() for cid, r in sorted(self.results[pid].items())},
            "trials": {nct: ts.to_dict() for nct, ts in sorted(self.trial_statuses[pid].items())},
            "timers": {cid: t for (p, cid), t in sorted(self._timer_at.items()) if p == pid},
        }

    def import_patient(self, blob: Mapping[str, Any]) -> None:
        """Load a patient exported by :meth:`export_patient` (no evaluation, no counters)."""
        pid = str(blob["patient_id"])
        if pid in self.states:
            raise ValueError(f"patient {pid!r} already added")
        self.states[pid] = PatientState.from_dict(blob["state"])
        self.tracked[pid] = set(blob["tracked"])
        self._tracked_cids[pid] = {cid for nct in self.tracked[pid] for cid in self._criteria_of(nct)}
        self.results[pid] = {cid: Result.from_dict(r) for cid, r in blob["results"].items()}
        self.trial_statuses[pid] = {
            nct: TrialStatus(d["status"], d["failed"], d["pending"], d["deceased"])
            for nct, d in blob["trials"].items()}
        for cid, t in blob["timers"].items():
            t = int(t)
            self._timer_at[(pid, cid)] = t
            heapq.heappush(self._heap, (t, pid, cid))

    def drop_patient(self, patient_id: str) -> None:
        """Forget a patient entirely (state, results, timers); counters are kept."""
        pid = patient_id
        for d in (self.states, self.tracked, self._tracked_cids, self.results, self.trial_statuses):
            d.pop(pid, None)
        for key in [k for k in self._timer_at if k[0] == pid]:
            del self._timer_at[key]  # heap entries become stale and are skipped

    def trial_status(self, patient_id: str, nct_id: str) -> TrialStatus | None:
        return self.trial_statuses.get(patient_id, {}).get(nct_id)

    def criterion_result(self, patient_id: str, criterion_id: str) -> Result | None:
        return self.results.get(patient_id, {}).get(criterion_id)

    @property
    def pending_timers(self) -> int:
        return len(self._timer_at)

    @property
    def next_timer_at(self) -> int | None:
        """Time of the earliest pending timer (None if none); a streaming job can sleep until then."""
        heap = self._heap
        while heap and self._timer_at.get((heap[0][1], heap[0][2])) != heap[0][0]:
            heapq.heappop(heap)  # drop superseded entries
        return heap[0][0] if heap else None

    # ------------------------------------------------------------ internals

    def _affected(self, patient_id: str, keys: set[str]) -> set[str]:
        raise NotImplementedError

    def _criteria_of(self, nct_id: str) -> list[str]:
        """Criteria of a trial that are evaluated (``not_patient`` ones are skipped)."""
        return [cid for cid in self.index.criteria_of(nct_id)
                if self.index.criteria[cid].status != "not_patient"]

    def _time(self, as_of) -> int:
        if as_of is not None:
            return to_epoch(as_of)
        if self.clock is None:
            raise ValueError("as_of is required before the engine has seen any time")
        return self.clock

    def _now(self) -> int:
        assert self.clock is not None
        return self.clock

    def _advance_to(self, t: int) -> list[StatusChange]:
        if self.clock is None:
            self.clock = t
            return []
        if t > self.clock:
            return self.advance_time(t)
        return []

    def _evaluate(self, pid: str, cid: str, t: int, trigger: str) -> bool:
        """Evaluate one criterion, store the result, (re)schedule its timer.

        Returns True if the status differs from the stored one (or is new).
        """
        crit = self.index.criteria[cid]
        c = self.counters
        if crit.status == "text":
            c.judge_calls += 1
        res = evaluate_criterion(crit, self.states[pid], t, self.policy, self.judge)
        c.criterion_evaluations += 1
        c.evaluations_by_status[crit.status] = c.evaluations_by_status.get(crit.status, 0) + 1
        c.evaluations_by_trigger[trigger] = c.evaluations_by_trigger.get(trigger, 0) + 1
        store = self.results[pid]
        old = store.get(cid)
        store[cid] = res
        key = (pid, cid)
        nxt = res.next_change_at
        if self.use_timers and nxt is not None:
            if self._timer_at.get(key) != nxt:
                self._timer_at[key] = nxt
                heapq.heappush(self._heap, (nxt, pid, cid))
                c.timers_scheduled += 1
        else:
            self._timer_at.pop(key, None)
        changed = old is None or old.status != res.status
        if changed and old is not None:
            c.evaluations_changed += 1
        if self.on_evaluate is not None:
            self.on_evaluate(pid, cid, t, trigger, old, res)
        return changed

    def _update_trials(self, pid: str, ncts: Iterable[str], t: int, trigger: str) -> list[StatusChange]:
        st = self.states[pid]
        deceased = st.death_ts is not None and st.death_ts <= t
        results = self.results[pid]
        current = self.trial_statuses[pid]
        out: list[StatusChange] = []
        for nct in ncts:
            if nct not in self.tracked[pid]:
                continue
            pairs = [(self.index.criteria[cid], results[cid].status) for cid in self._criteria_of(nct)]
            new = trial_status(pairs, deceased)
            self.counters.trial_status_updates += 1
            old = current.get(nct)
            current[nct] = new
            if old is None or (old.status, old.blocking) != (new.status, new.blocking):
                self.counters.status_changes += 1
                out.append(StatusChange(
                    pid, nct, t,
                    old.status if old else None, new.status,
                    old.blocking if old else None, new.blocking, trigger,
                ))
        return out


class IncrementalEngine(_Engine):
    """Re-checks only the criteria whose dependency keys match the event."""

    name = "incremental"

    def _affected(self, patient_id: str, keys: set[str]) -> set[str]:
        tracked = self._tracked_cids[patient_id]
        out: set[str] = set()
        for k in keys:
            out |= self.index.lookup(k)
        return out & tracked


class RecheckAllEngine(_Engine):
    """Baseline: re-checks every tracked criterion of the patient on every event."""

    name = "recheck_all"

    def _affected(self, patient_id: str, keys: set[str]) -> set[str]:
        return set(self._tracked_cids[patient_id])
