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

With ``untrack_at_death=True`` (default False), a ``death`` event first
reports every tracked pair as ``ineligible`` (deceased) as usual, then stops
tracking the patient's pairs silently (no further status change is reported;
results and timers are dropped; ``counters.pairs_dropped_at_death``), and
:meth:`track` refuses pairs of a dead patient. It composes with
``ignore_after_death``: that option decides whether later events are applied to
the patient state at all, this one whether any pair is left to evaluate.

Text cascade (``lazy_text=True``, default False)
------------------------------------------------
A text criterion is not judged while its pair is *ruled out*: the patient is
dead, or some other criterion of the pair fails with a fresh result (an
inclusion not met or an exclusion met, from a rule or from an earlier judge
answer that is not stale). A text criterion touched in that state (dependency
key, timer, init, recheck, death) is only marked *stale*; for trial status a
stale criterion counts as ``unknown``. In every evaluation round the rule-like
criteria are evaluated first; then, for each touched pair, stale text criteria
are judged one by one (criterion order of the trial) while the pair is not
ruled out, so the first failing judge answer stops the rest. A pair that stops
being ruled out (a rule result or the clock changed) gets its stale criteria
judged in that same round, before its new status is reported.

Guarantee (tested): if the judge is a deterministic function of the patient
facts its criterion depends on, every pair's trial *status* equals the status
of the non-lazy engine (and of :meth:`full_recompute`) at all times. Criterion
results differ only for stale text criteria, which exist only in ruled-out
pairs; the ``blocking`` count of a ruled-out pair counts them as pending.
Counters: ``text_touches`` (would-be judge calls), ``judge_calls`` (made),
``judge_calls_avoided`` (= touches - calls), ``stale_marks``,
``deferred_judge_calls``. ``export_patient`` adds a ``stale`` list (lazy only).

Asynchronous judging (``async_judge=True``, default False)
---------------------------------------------------------
No judge is called. A text criterion takes the answer accepted for its current
facts (``ctm.match.facts``: the hash of the facts behind its ``depends_on``),
or else is ``unknown`` ("awaiting model") and, if that (criterion, hash) has
not been asked yet, produces a request (``on_request`` hook; recorded in the
patient's open requests so it is never asked twice). :meth:`apply_answers`
delivers answers: accepted only if the answer's ``facts_hash`` is the current
one (else counted stale and dropped); the result and the pair's status are
updated at the engine clock with trigger ``"answer"``. :meth:`full_recompute`
uses the same answer book, so the guarantee below still holds given the same
accepted answers. ``judge_calls`` keeps its meaning (text evaluations, i.e.
what a synchronous judge would have been asked); new requests are
``judge_requests``. Without answers, every number is the same as before.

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

from . import evaluation as _evaluation
from .evaluation import DEFAULT_POLICY, MET, NOT_MET, UNKNOWN, Judge, Policy, Result, evaluate_criterion
from .facts import FactHasher
from .index import DependencyIndex
from .trial import FAIL, TrialStatus, criterion_outcome, trial_status

DEFERRED = Result(UNKNOWN, ({"atom": "text", "status": UNKNOWN,
                             "reason": "not judged yet: the pair is ruled out by another criterion"},))
"""lazy_text: placeholder result of a text criterion that has never been judged."""

Gate = Callable[[PatientState, str], bool]
EvalHook = Callable[[str, str, int, str, "Result | None", Result], None]
"""``on_evaluate(patient_id, criterion_id, t, trigger, old_result, new_result)``."""
RequestHook = Callable[[str, Criterion, int, str, str], None]
"""``on_request(patient_id, criterion, t, facts_hash, trigger)`` - a new judge request (``async_judge``)."""

ANSWER_VERDICTS = (MET, NOT_MET, UNKNOWN)


def awaiting_result(facts_hash: str) -> Result:
    """``async_judge``: a text criterion whose current facts have no accepted answer yet."""
    return Result(UNKNOWN, ({"atom": "text", "status": UNKNOWN, "reason": "awaiting model",
                             "facts_hash": facts_hash},))


def answer_result(answer: Mapping[str, Any]) -> Result:
    """``async_judge``: the result a text criterion takes from an accepted answer."""
    ev = {"atom": "text", "status": answer["verdict"], "reason": answer.get("evidence"),
          "facts_hash": answer["facts_hash"]}
    for k in ("tier", "model", "confidence", "prompt_version", "answered_at", "request_id"):
        if answer.get(k) is not None:
            ev[k] = answer[k]
    return Result(answer["verdict"], (ev,))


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
    text_touches: int = 0
    """Times a text criterion was due for judging (dependency touched, timer, init, recheck).
    Without ``lazy_text`` every touch is a judge call."""
    stale_marks: int = 0
    """lazy_text: touches left un-judged at the end of their round (pair ruled out)."""
    deferred_judge_calls: int = 0
    """lazy_text: judge calls for a criterion that had been left stale in an earlier round."""
    pairs_dropped_at_death: int = 0
    rule_results_shared: int = 0
    """Rule evaluations answered from another criterion with the same expression (same patient, state and
    time); they are still counted in ``criterion_evaluations``."""
    # asynchronous judging (``async_judge=True``); all 0 otherwise
    judge_requests: int = 0
    """New requests: text evaluations whose (criterion, facts hash) had neither an answer nor a request."""
    judge_requests_repeated: int = 0
    """Text evaluations whose (criterion, facts hash) was already requested and not answered yet."""
    judge_answers_reused: int = 0
    """Text evaluations answered from the patient's answer book (no request)."""
    answers_received: int = 0
    answers_applied: int = 0
    answers_stale: int = 0
    """Answers dropped because the criterion's facts changed since the request."""
    answers_duplicate: int = 0
    answers_untracked: int = 0
    """Answers for a pair no longer tracked (or a patient the engine does not know)."""
    answers_unrequested: int = 0
    """Applied answers that matched the current facts but had no open request (counted, still applied)."""

    @property
    def llm_calls_needed(self) -> int:
        """Evaluations of ``text`` criteria = LLM calls the method would make (no cache)."""
        return self.evaluations_by_status["text"]

    @property
    def judge_calls_avoided(self) -> int:
        """Touches of text criteria that did not lead to a judge call (0 without ``lazy_text``)."""
        return self.text_touches - self.judge_calls

    def to_dict(self) -> dict[str, Any]:
        d = {k: (dict(v) if isinstance(v, dict) else v) for k, v in self.__dict__.items()}
        d["llm_calls_needed"] = self.llm_calls_needed
        d["judge_calls_avoided"] = self.judge_calls_avoided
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
        lazy_text: bool = False,
        untrack_at_death: bool = False,
        async_judge: bool = False,
        on_request: RequestHook | None = None,
    ):
        self.index = criteria if isinstance(criteria, DependencyIndex) else DependencyIndex(criteria)
        self.async_judge = async_judge
        self.on_request = on_request
        self._book: dict[str, dict[str, tuple[str, dict]]] = {}   # pid -> {cid: (facts_hash, answer)}
        self._asked: dict[str, dict[str, tuple[str, int]]] = {}   # pid -> {cid: (facts_hash, asked at)}
        self.answer_outcomes: list[str] = []                       # of the last apply_answers call
        self._hasher = FactHasher() if async_judge else None
        self.policy = policy
        self.judge = judge
        self.gate = gate or all_pairs
        self.use_timers = use_timers
        self.ignore_after_death = ignore_after_death
        self.on_evaluate = on_evaluate
        self.lazy_text = lazy_text
        self.untrack_at_death = untrack_at_death
        self._stale: dict[str, dict[str, int]] = {}  # lazy_text: pid -> {cid: round it went stale}
        self._round_no = 0
        self.clock: int | None = None
        self.counters = Counters()
        self.states: dict[str, PatientState] = {}
        self.tracked: dict[str, set[str]] = {}
        self._tracked_cids: dict[str, set[str]] = {}
        self.results: dict[str, dict[str, Result]] = {}
        self.trial_statuses: dict[str, dict[str, TrialStatus]] = {}
        self._heap: list[tuple[int, str, str]] = []
        self._timer_at: dict[tuple[str, str], int] = {}
        # identical rule expressions are evaluated once per (patient, state version, time): the result of
        # ``evaluate`` depends only on (expression, state, time, policy). ``_memo`` holds the results of the
        # current (patient, state, version, time); it is reset when any of them changes.
        self._expr_id: dict[str, tuple] = {}        # cid -> (criterion, id of its expression)
        self._expr_ids: dict[Any, int] = {}
        self._state_ver: dict[str, int] = {}
        self._memo_key: tuple | None = None
        self._memo: dict[int, Result] = {}
        self._gather_cache: dict = {}
        self._hash_memo_key: tuple | None = None
        self._hash_memo: dict[tuple, str] = {}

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
        t = self._now()
        if self.untrack_at_death:
            d = self.states[patient_id].death_ts
            if d is not None and d <= t:
                return []  # dead patients' pairs are not tracked
        self.tracked[patient_id].add(nct_id)
        cids = self._criteria_of(nct_id)
        self._tracked_cids[patient_id].update(cids)
        self._round(patient_id, cids, t, "init")
        return self._update_trials(patient_id, [nct_id], t, "init")

    def untrack(self, patient_id: str, nct_id: str) -> list[StatusChange]:
        """Stop tracking one pair (drops its results and timers)."""
        if nct_id not in self.tracked.get(patient_id, ()):
            return []
        old = self._forget_pair(patient_id, nct_id)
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
                self._state_ver[pid] = self._state_ver.get(pid, 0) + 1
                self.counters.events_applied += 1
                touched[pid].add(event_key(e))
            for pid, keys in touched.items():
                death = "demo:death" in keys
                if death:
                    cids = set(self._tracked_cids[pid])
                else:
                    cids = self._affected(pid, keys)
                ncts = self._round(pid, sorted(cids), t, "event")
                if death:
                    ncts = set(self.tracked[pid])
                changes += self._update_trials(pid, sorted(ncts), t, "event")
                if death and self.untrack_at_death:
                    d = self.states[pid].death_ts
                    if d is not None and d <= t:
                        for nct in sorted(self.tracked[pid]):
                            self._forget_pair(pid, nct)
                            self.counters.pairs_dropped_at_death += 1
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
        ncts = self._round(patient_id, sorted(cids), t, trigger)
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
                live = [cid for cid in sorted(set(cids)) if cid in self._tracked_cids.get(pid, ())]
                if not live:
                    continue
                self.counters.timers_fired += len(live)
                ncts = self._round(pid, live, t, "timer")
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
                    if self.async_judge and crit.status == "text":
                        r = self._text_result(pid, crit, t, register=False)
                    else:
                        r = evaluate_criterion(crit, st, t, self.policy, self.judge)
                    crit_out[(pid, cid)] = r.status
                    pairs.append((crit, r.status, r))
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
        blob = {
            "patient_id": pid,
            "state": self.states[pid].to_dict(),
            "tracked": sorted(self.tracked[pid]),
            "results": {cid: r.to_dict() for cid, r in sorted(self.results[pid].items())},
            "trials": {nct: ts.to_dict() for nct, ts in sorted(self.trial_statuses[pid].items())},
            "timers": {cid: t for (p, cid), t in sorted(self._timer_at.items()) if p == pid},
        }
        if self.lazy_text:  # only then, so blobs of non-lazy engines are unchanged
            blob["stale"] = sorted(self._stale.get(pid, ()))
        if self._book.get(pid):
            blob["answers"] = {cid: [h, a] for cid, (h, a) in sorted(self._book[pid].items())}
        if self._asked.get(pid):
            blob["asked"] = {cid: [h, t] for cid, (h, t) in sorted(self._asked[pid].items())}
        return blob

    def import_patient(self, blob: Mapping[str, Any]) -> None:
        """Load a patient exported by :meth:`export_patient` (no evaluation, no counters)."""
        pid = str(blob["patient_id"])
        self._memo_key = None
        self._state_ver[pid] = self._state_ver.get(pid, 0) + 1
        if pid in self.states:
            raise ValueError(f"patient {pid!r} already added")
        self.states[pid] = PatientState.from_dict(blob["state"])
        self.tracked[pid] = set(blob["tracked"])
        self._tracked_cids[pid] = {cid for nct in self.tracked[pid] for cid in self._criteria_of(nct)}
        self.results[pid] = {cid: Result.from_dict(r) for cid, r in blob["results"].items()}
        self.trial_statuses[pid] = {
            nct: TrialStatus(d["status"], d["failed"], d["pending"], d["deceased"], d.get("to_confirm", 0),
                            d.get("opaque_pending", 0))
            for nct, d in blob["trials"].items()}
        for cid, t in blob["timers"].items():
            t = int(t)
            self._timer_at[(pid, cid)] = t
            heapq.heappush(self._heap, (t, pid, cid))
        stale = blob.get("stale") or ()
        if stale:
            self._stale[pid] = {cid: -1 for cid in stale}  # -1: stale since an earlier step
        if blob.get("answers"):
            self._book[pid] = {cid: (h, dict(a)) for cid, (h, a) in blob["answers"].items()}
        if blob.get("asked"):
            self._asked[pid] = {cid: (h, int(t)) for cid, (h, t) in blob["asked"].items()}

    def drop_patient(self, patient_id: str) -> None:
        """Forget a patient entirely (state, results, timers); counters are kept."""
        pid = patient_id
        self._memo_key = None
        self._state_ver[pid] = self._state_ver.get(pid, 0) + 1
        for d in (self.states, self.tracked, self._tracked_cids, self.results, self.trial_statuses,
                  self._stale, self._book, self._asked):
            d.pop(pid, None)
        if self._hasher is not None:
            self._hasher.forget(pid)
        for key in [k for k in self._timer_at if k[0] == pid]:
            del self._timer_at[key]  # heap entries become stale and are skipped

    def trial_status(self, patient_id: str, nct_id: str) -> TrialStatus | None:
        return self.trial_statuses.get(patient_id, {}).get(nct_id)

    def criterion_result(self, patient_id: str, criterion_id: str) -> Result | None:
        return self.results.get(patient_id, {}).get(criterion_id)

    def stale_text(self, patient_id: str) -> set[str]:
        """lazy_text: text criteria of this patient left un-judged (their pairs are ruled out)."""
        return set(self._stale.get(patient_id, ()))

    # ------------------------------------------------------ asynchronous judging

    def facts_hash(self, patient_id: str, criterion: Criterion) -> str:
        """The hash of the facts ``criterion`` depends on, for this patient now (``ctm.match.facts``)."""
        hasher = self._hasher or FactHasher()
        st = self.states[patient_id]
        deps = tuple(criterion.depends_on)
        # same patient, same state version: criteria with the same dependency patterns share the hash
        key = (patient_id, id(st), self._state_ver.get(patient_id, 0))
        if key != self._hash_memo_key:
            self._hash_memo_key = key
            self._hash_memo = {}
        h = self._hash_memo.get(deps)
        if h is None:
            h = self._hash_memo[deps] = hasher(st, deps)
        return h

    def _text_result(self, pid: str, crit: Criterion, t: int, register: bool, trigger: str = "event") -> Result:
        """``async_judge``: the answer for the current facts, or "awaiting model" (and a request if new)."""
        h = self.facts_hash(pid, crit)
        got = self._book.get(pid, {}).get(crit.criterion_id)
        if got is not None and got[0] == h:
            if register:
                self.counters.judge_answers_reused += 1
            return answer_result(got[1])
        if register:
            asked = self._asked.setdefault(pid, {})
            prev = asked.get(crit.criterion_id)
            if prev is not None and prev[0] == h:
                self.counters.judge_requests_repeated += 1
            else:
                asked[crit.criterion_id] = (h, t)
                self.counters.judge_requests += 1
                if self.on_request is not None:
                    self.on_request(pid, crit, t, h, trigger)
        return awaiting_result(h)

    def open_requests(self, patient_id: str) -> dict[str, tuple[str, int]]:
        """``async_judge``: {criterion_id: (facts_hash, asked at)} still waiting for an answer."""
        return dict(self._asked.get(patient_id, {}))

    def answer_book(self, patient_id: str) -> dict[str, tuple[str, dict]]:
        """``async_judge``: {criterion_id: (facts_hash, answer)} accepted for this patient."""
        return dict(self._book.get(patient_id, {}))

    def apply_answers(self, patient_id: str, answers: Iterable[Mapping[str, Any]], as_of=None
                      ) -> list[StatusChange]:
        """Apply judge answers to one patient at the engine clock (moved to ``as_of`` first if later).

        An answer is accepted only if its ``facts_hash`` equals the hash of the
        criterion's current facts; otherwise it is stale and dropped. An accepted
        answer is kept in the patient's answer book (the latest per criterion:
        facts only grow, so an earlier hash can never be current again), closes
        the open request, and sets the criterion's result (evidence, tier, model
        in ``Result.evidence``); the pair's status is updated with trigger
        ``"answer"``. Answers never re-open a pair, so the cascade needs no extra
        step: a pair an answer rules out asks nothing more until it reopens.
        """
        changes: list[StatusChange] = []
        if as_of is not None:
            changes += self._advance_to(to_epoch(as_of))
        pid = patient_id
        c = self.counters
        ncts: set[str] = set()
        t = self.clock
        out = self.answer_outcomes = []  # per answer: applied | stale | duplicate | untracked
        for a in answers:
            c.answers_received += 1
            cid = str(a["criterion_id"])
            if pid not in self.states or cid not in self._tracked_cids.get(pid, ()):
                c.answers_untracked += 1
                out.append("untracked")
                continue
            if a.get("verdict") not in ANSWER_VERDICTS:
                raise ValueError(f"answer for {cid}: bad verdict {a.get('verdict')!r}")
            crit = self.index.criteria[cid]
            h = self.facts_hash(pid, crit)
            if a.get("facts_hash") != h:
                c.answers_stale += 1
                out.append("stale")
                continue
            book = self._book.setdefault(pid, {})
            if cid in book and book[cid][0] == h:
                c.answers_duplicate += 1
                out.append("duplicate")
                continue
            out.append("applied")
            asked = self._asked.get(pid, {})
            if asked.get(cid, (None,))[0] != h:
                c.answers_unrequested += 1
            asked.pop(cid, None)
            book[cid] = (h, {k: a.get(k) for k in ("request_id", "verdict", "facts_hash", "confidence", "tier",
                                                     "model", "evidence", "prompt_version", "answered_at")
                             if a.get(k) is not None})
            self._stale.get(pid, {}).pop(cid, None)
            c.answers_applied += 1
            assert t is not None
            if self._evaluate(pid, cid, t, "answer"):
                ncts.add(crit.nct_id)
        if ncts:
            changes += self._update_trials(pid, sorted(ncts), t, "answer")
        return changes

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
        """Criteria of a trial that are evaluated (``not_patient`` ones are skipped). Cached."""
        cache = self.__dict__.get("_crit_cache")
        if cache is None or cache[0] != self.index.version:
            cache = (self.index.version, {})
            self._crit_cache = cache
        out = cache[1].get(nct_id)
        if out is None:
            out = [cid for cid in self.index.criteria_of(nct_id)
                   if self.index.criteria[cid].status != "not_patient"]
            cache[1][nct_id] = out
        return out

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

    def _round(self, pid: str, cids: Iterable[str], t: int, trigger: str) -> set[str]:
        """Evaluate ``cids`` of one patient at ``t``; return the trials whose inputs changed.

        Without ``lazy_text`` every criterion is evaluated in the given order.
        With ``lazy_text`` rule-like criteria are evaluated first; text criteria
        are only marked stale, then :meth:`_resolve` judges the stale text
        criteria of each touched pair that is not ruled out.
        """
        c = self.counters
        crits = self.index.criteria
        ncts: set[str] = set()
        if not self.lazy_text:
            for cid in cids:
                if crits[cid].status == "text":
                    c.text_touches += 1
                if self._evaluate(pid, cid, t, trigger):
                    ncts.add(crits[cid].nct_id)
            return ncts
        # Invariant after every round: a pair with stale criteria is ruled out.
        self._round_no += 1
        stale = self._stale.setdefault(pid, {})
        results = self.results[pid]
        fresh_text = []
        for cid in cids:  # 1. rule-like criteria first
            crit = crits[cid]
            if crit.status == "text":
                c.text_touches += 1
                if cid in stale:  # already stale, so its pair is ruled out: nothing to do
                    c.stale_marks += 1
                else:
                    fresh_text.append(cid)
                continue
            if self._evaluate(pid, cid, t, trigger):
                ncts.add(crit.nct_id)
        for cid in fresh_text:  # 2. touched text criteria: judge, or mark stale if ruled out
            nct = crits[cid].nct_id
            if self._ruled_out(pid, nct, t):
                stale[cid] = self._round_no
                c.stale_marks += 1
                old = results.get(cid)
                if old is None:
                    results[cid] = DEFERRED
                if old is None or old.status != UNKNOWN:
                    ncts.add(nct)  # its effective status became unknown
            elif self._evaluate(pid, cid, t, trigger):
                ncts.add(nct)
        for nct in sorted(ncts):  # 3. pairs that may have stopped being ruled out
            self._resolve(pid, nct, t, trigger)
        return ncts

    def _resolve(self, pid: str, nct: str, t: int, trigger: str) -> None:
        """lazy_text: judge the pair's stale text criteria one by one while it is not ruled out."""
        stale = self._stale.get(pid)
        if not stale:
            return
        todo = [cid for cid in self._criteria_of(nct) if cid in stale]
        if not todo or self._ruled_out(pid, nct, t):
            return
        for i, cid in enumerate(todo):
            if i and self._ruled_out(pid, nct, t):  # an earlier answer may have ruled it out
                return
            since = stale.pop(cid)
            if since != self._round_no:
                self.counters.deferred_judge_calls += 1
            self._evaluate(pid, cid, t, trigger)

    def _ruled_out(self, pid: str, nct: str, t: int) -> bool:
        """The pair is ineligible whatever the stale text criteria say (dead, or a fresh failure)."""
        d = self.states[pid].death_ts
        if d is not None and d <= t:
            return True
        stale = self._stale.get(pid, ())
        results = self.results[pid]
        for cid in self._criteria_of(nct):
            if cid in stale:
                continue
            r = results.get(cid)
            if r is not None and criterion_outcome(self.index.criteria[cid], r.status) == FAIL:
                return True
        return False

    def _forget_pair(self, pid: str, nct: str) -> TrialStatus | None:
        """Stop tracking one pair without reporting; returns its last status."""
        self.tracked[pid].discard(nct)
        stale = self._stale.get(pid, {})
        book = self._book.get(pid, {})
        asked = self._asked.get(pid, {})
        for cid in self.index.criteria_of(nct):
            self._tracked_cids[pid].discard(cid)
            self.results[pid].pop(cid, None)
            self._timer_at.pop((pid, cid), None)
            stale.pop(cid, None)
            book.pop(cid, None)
            asked.pop(cid, None)
        return self.trial_statuses[pid].pop(nct, None)

    def _rule_result(self, pid: str, crit: Criterion, t: int) -> Result:
        """``evaluate_criterion`` for a rule criterion, shared between criteria with the same expression."""
        hit = self._expr_id.get(crit.criterion_id)
        if hit is not None and hit[0] is crit:
            eid = hit[1]
        else:  # first time, or the criterion was replaced (add_trial)
            eid = self._expr_ids.setdefault(crit.expr, len(self._expr_ids))
            self._expr_id[crit.criterion_id] = (crit, eid)
        st = self.states[pid]
        key = (pid, id(st), self._state_ver.get(pid, 0), t)
        if key != self._memo_key:
            self._memo_key = key
            self._memo = {}
            self._gather_cache = {}
        res = self._memo.get(eid)
        if res is None:
            # the state does not change while the memo key holds: merged fact lists can be shared too
            _evaluation._GATHER_CACHE = self._gather_cache
            try:
                res = evaluate_criterion(crit, st, t, self.policy, self.judge)
            finally:
                _evaluation._GATHER_CACHE = None
            self._memo[eid] = res
        else:
            self.counters.rule_results_shared += 1
        return res

    def _evaluate(self, pid: str, cid: str, t: int, trigger: str) -> bool:
        """Evaluate one criterion, store the result, (re)schedule its timer.

        Returns True if the status differs from the stored one (or is new).
        """
        crit = self.index.criteria[cid]
        c = self.counters
        if crit.status == "text" and trigger != "answer":
            c.judge_calls += 1
        if self.async_judge and crit.status == "text":
            res = self._text_result(pid, crit, t, register=trigger != "answer", trigger=trigger)
        elif crit.status == "rule":
            res = self._rule_result(pid, crit, t)
        else:
            res = evaluate_criterion(crit, self.states[pid], t, self.policy, self.judge)
        c.criterion_evaluations += 1
        c.evaluations_by_status[crit.status] = c.evaluations_by_status.get(crit.status, 0) + 1
        c.evaluations_by_trigger[trigger] = c.evaluations_by_trigger.get(trigger, 0) + 1
        store = self.results[pid]
        old = store.get(cid)
        if old is not None and old == DEFERRED:
            old = None  # a lazy placeholder is not a result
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
            stale = self._stale.get(pid, ())
            pairs = [(self.index.criteria[cid], UNKNOWN if cid in stale else results[cid].status,
                      None if cid in stale else results[cid])
                     for cid in self._criteria_of(nct)]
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
