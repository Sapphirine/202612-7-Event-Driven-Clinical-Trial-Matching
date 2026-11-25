"""One patient's work in one micro-batch, on top of the pure step (``ctm.replay.step``).

:class:`PatientSession` loads the patient's blob once, applies several bursts
and time advances, and dumps the blob once. Its methods are the body of
:func:`ctm.replay.step.patient_step` (same calls, same order); the test
``tests/stream/test_session.py`` checks that a session over many bursts gives
the same blob and the same outputs as calling ``patient_step`` per burst. With
``step_mode="pure"`` the stream calls ``patient_step`` itself for every burst.

What a session records (the ``Tracer``):

* every criterion evaluation (status, trigger) -> counters by status, timer
  evaluations, judge requests (every ``text`` evaluation is a judge call);
* the criteria whose result changed, per (pair, time) -> the ``criteria`` field
  of a status change, exactly as the offline replay fills it;
* the ``to_confirm`` of the pair right after each status change;
* the engine counters of every engine it created.

The engine is the step context's engine plus two hooks (``on_evaluate`` and a
wrapper around ``_update_trials``); it is built from the same options as
``StepContext.engine()``.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Any, Mapping

from ctm.match import IncrementalEngine, StatusChange
from ctm.match.trial import FAIL, PENDING, criterion_outcome
from ctm.replay.partition import EVAL_STATUSES, item_kind
from ctm.replay.step import (StepContext, _dump, _fire_gate_timers, _load, new_patient, next_wakeup,
                             patient_answers, patient_step)
from ctm.match.facts import FactHasher, fact_view
from ctm.match.judging import request_id
from ctm.rules.keys import event_key
from ctm.state import to_epoch

_COUNTER_KEYS = ("events_applied", "duplicate_events", "criterion_evaluations", "evaluations_changed",
                 "judge_calls", "timers_scheduled", "timers_fired", "trial_status_updates", "status_changes",
                 "events_after_death", "text_touches", "stale_marks", "deferred_judge_calls",
                 "pairs_dropped_at_death", "patients_added", "events_received", "unknown_patient_events",
                 # asynchronous judging (the engine's judge_requests is the tracer's own count below)
                 "judge_requests_repeated", "judge_answers_reused", "answers_received", "answers_applied",
                 "answers_stale", "answers_duplicate", "answers_untracked", "answers_unrequested")


def judge_row(item: tuple, trigger: str) -> dict:
    """A judge-request output row from a tracer item (async items carry the request extras)."""
    pid, nct, cid, t, trig, h = item[:6]
    row = {"patient_id": pid, "nct_id": nct, "criterion_id": cid, "ts": t, "trigger": trigger, "facts_hash": h}
    if len(item) > 6:
        row.update(item[6])
    return row


def _never(state, nct) -> bool:
    return False




class Tracer:
    """Collects what the engines do during one session (reset with :meth:`begin`)."""

    def __init__(self, judge_hash: bool = True, facts_view: bool = True):
        self.judge_hash = judge_hash
        self.facts_view = facts_view
        self.begin()

    def begin(self) -> None:
        self.engines: list[IncrementalEngine] = []
        self.evals: Counter = Counter()          # (phase, status) -> n; phase init|admit|replay
        self.timer_evals = 0
        self.judge: list[tuple] = []             # (pid, nct, cid, t, trigger, facts_hash[, request extras])
        self.answer_evals = 0
        self.step: dict[tuple[str, str, int], list[str]] = defaultdict(list)
        self.to_confirm: list[int] = []          # aligned with the changes reported by _update_trials
        self.touched: set[str] = set()           # trials with an evaluated criterion
        self.phase = "replay"                    # "init" while building the initial state
        self._hasher = FactHasher() if self.judge_hash else None

    def attach(self, eng: IncrementalEngine) -> None:
        self.engines.append(eng)

    def on_request(self, eng, pid, crit, t, h, trig) -> None:
        """async_judge: a new (criterion, facts hash) request; carries what the judging service needs."""
        extra = {"request_id": request_id(pid, crit.criterion_id, h), "criterion_text": crit.text,
                 "criterion_kind": crit.polarity}
        if self.facts_view:
            extra["facts"] = fact_view(eng.states[pid], tuple(crit.depends_on), t)
        self.judge.append((pid, crit.nct_id, crit.criterion_id, t, trig, h, extra))

    def on_evaluate(self, eng, pid, cid, t, trig, old, new) -> None:
        crit = eng.index.criteria[cid]
        s = crit.status
        if trig == "answer":
            self.answer_evals += 1
            self.touched.add(crit.nct_id)
            if old is not None and old.status != new.status:
                self.step[(pid, crit.nct_id, t)].append(cid)
            return
        if trig == "init":
            phase = "init" if self.phase == "init" else "admit"
        else:
            phase = "replay"
            if trig == "timer":
                self.timer_evals += 1
        self.evals[(phase, s)] += 1
        self.touched.add(crit.nct_id)
        if s == "text" and not eng.async_judge:
            h = None
            if self._hasher is not None:
                h = self._hasher(eng.states[pid], tuple(crit.depends_on))
            self.judge.append((pid, crit.nct_id, cid, t, trig, h))
        if trig != "init" and old is not None and old.status != new.status:
            self.step[(pid, crit.nct_id, t)].append(cid)

    def counters(self) -> Counter:
        out: Counter = Counter()
        for eng in self.engines:
            c = eng.counters
            for k in _COUNTER_KEYS:
                out[k] += getattr(c, k)
            for k, v in c.evaluations_by_status.items():
                out["evals_" + k] += v
            for k, v in c.evaluations_by_trigger.items():
                out["evals_trigger_" + k] += v
        return out


class TracingEngine(IncrementalEngine):
    """``IncrementalEngine`` that reports evaluations and per-change ``to_confirm`` to a tracer."""

    def __init__(self, *a, tracer: Tracer, **kw):
        self._tracer = tracer
        super().__init__(*a, on_evaluate=lambda *x: tracer.on_evaluate(self, *x),
                         on_request=lambda *x: tracer.on_request(self, *x), **kw)

    def _update_trials(self, pid, ncts, t, trigger):
        out = super()._update_trials(pid, ncts, t, trigger)
        cur = self.trial_statuses[pid]
        for c in out:
            self._tracer.to_confirm.append(cur[c.nct_id].to_confirm)
        return out


@dataclass(frozen=True)
class TracingStepContext(StepContext):
    """A :class:`StepContext` whose engines report to ``tracer`` (one tracer per process)."""

    tracer: Tracer = field(default_factory=Tracer, compare=False)

    def engine(self) -> IncrementalEngine:  # same options as StepContext.engine()
        eng = TracingEngine(self.index, gate=_never, use_timers=self.use_timers, ignore_after_death=True,
                            lazy_text=self.lazy_text, untrack_at_death=self.untrack_at_death,
                            async_judge=self.async_judge, tracer=self.tracer)
        self.tracer.attach(eng)
        return eng

    @classmethod
    def build(cls, rs, gate_mode: str, window: tuple[int, int], *, use_timers: bool = True,
              lazy_text: bool = False, untrack_at_death: bool = False, judge_hash: bool = True,
              async_judge: bool = False, facts_view: bool = True):
        base = StepContext.from_ruleset(rs, gate_mode, window, use_timers, lazy_text, untrack_at_death)
        return cls(base.index, base.gate, base.use_timers, base.lazy_text, base.untrack_at_death,
                   async_judge=async_judge, tracer=Tracer(judge_hash, facts_view))


# ---------------------------------------------------------------- outputs


@dataclass
class Outputs:
    """What one session produced, ready for the sink."""

    changes: list[dict] = field(default_factory=list)
    judge: list[dict] = field(default_factory=list)
    counters: Counter = field(default_factory=Counter)


def change_row(c: StatusChange, to_confirm: int, cids: list[str], ev: tuple | None, cohort: str | None,
               label: str | None) -> dict:
    trig = label if (label and c.trigger == "init") else c.trigger
    ev_id, ev_kind, ev_code = ev if ev else (None, None, None)
    return {"patient_id": c.patient_id, "cohort": cohort, "nct_id": c.nct_id, "ts": c.ts,
            "from_status": c.old_status, "to_status": c.new_status, "from_blocking": c.old_blocking,
            "to_blocking": c.new_blocking, "to_confirm": to_confirm, "trigger": trig,
            "criteria": "|".join(cids), "event_id": ev_id, "event_kind": ev_kind, "event_code": ev_code}


def attribute_event(index, cids: list[str], burst: list[dict] | None, looked: list | None = None) -> tuple | None:
    """The burst event that touched the first changed criterion (as the offline replay does).

    ``looked``: the burst's ``index.lookup`` sets, computed once per burst by the caller."""
    if not burst or not cids:
        return None
    first = cids[0]
    for i, e in enumerate(burst):
        hit = looked[i] if looked is not None else index.lookup(event_key(e))
        if e["kind"] == "death" or first in hit:
            code = None if e["kind"] == "death" else f"{e['system']}:{e['code']}"
            return e["event_id"], e["kind"], code
    return None


class PatientSession:
    """Load once, step many times, dump once. Mirrors ``patient_step`` exactly."""

    def __init__(self, ctx: TracingStepContext, blob: Mapping[str, Any], *, pure: bool = False):
        self.ctx = ctx
        self.tr = ctx.tracer
        self.pure = pure
        self.pid = blob["engine"]["patient_id"]
        self.cohort = (blob["engine"]["state"].get("patient") or {}).get("cohort")
        self.out = Outputs()
        if pure:
            self._blob = dict(blob)
            self.eng = None
        else:
            self.eng = _load(ctx, blob)
            self.gate_timers = [tuple(x) for x in blob.get("gate_timers", [])]

    # -- the two kinds of step -------------------------------------------------

    def _death_ts(self) -> int | None:
        if self.eng is not None:
            return self.eng.states[self.pid].death_ts
        d = self._blob["engine"]["state"].get("death")
        return int(d[0]) if d else None

    def clock(self) -> int:
        return self.eng.clock if self.eng is not None else int(self._blob["clock"])

    def has_event(self, event_id: str) -> bool:
        if self.eng is not None:
            return self.eng.states[self.pid].has_event(event_id)
        st = self._blob["engine"]["state"]
        if st.get("death") and st["death"][1] == event_id:
            return True
        for store in ("bounds", "obs", "points"):
            for facts in st.get(store, {}).values():
                for f in facts:
                    if f[1] == event_id:
                        return True
        return False

    def burst(self, burst: list[dict]) -> int:
        """Apply one burst (one patient, one second). Returns the number of events applied."""
        ts = to_epoch(burst[0]["ts"])
        d = self._death_ts()
        applied = [e for e in burst if not (d is not None and ts > d)]
        self.out.counters["events_after_death"] += len(burst) - len(applied)
        self.tr.step.clear()
        self.tr.to_confirm = []
        if self.pure:
            self._blob, changes = patient_step(self.ctx, self._blob, burst)
        else:
            changes: list[StatusChange] = []
            eng, ctx, pid = self.eng, self.ctx, self.pid
            self.gate_timers = _fire_gate_timers(ctx, eng, pid, self.gate_timers, ts, changes)
            # report the gate admissions before the burst (as the offline replay does): otherwise criteria the
            # burst changes in the same second would be listed on the admission rows
            self._emit(changes, None, "admission")
            changes = []
            if applied:
                changes += eng.process_burst(applied)
                admit, new_t = ctx.gate.on_burst(eng.states[pid], applied, ts, eng.tracked[pid])
                for nct in admit:
                    changes += eng.track(pid, nct)
                self.gate_timers += new_t
        self._emit(changes, applied, "admission")
        return len(applied)

    def advance(self, until: int) -> None:
        """Move the patient's clock to ``until`` firing every due timer (criterion and gate)."""
        self.tr.step.clear()
        self.tr.to_confirm = []
        if self.pure:
            self._blob, changes = patient_step(self.ctx, self._blob, None, until=until)
        else:
            changes = []
            self.gate_timers = _fire_gate_timers(self.ctx, self.eng, self.pid, self.gate_timers, until, changes)
            self._emit(changes, None, "admission")
            changes = self.eng.advance_time(until)
        self._emit(changes, None, "admission")

    def answers(self, answers: list[Mapping[str, Any]], at: int | None = None) -> list[str]:
        """Apply judge answers (``async_judge``) at the patient's clock, or at ``at`` if later.

        Same calls as :func:`ctm.replay.step.patient_answers`. Returns each answer's outcome
        (applied | stale | duplicate | untracked)."""
        self.tr.step.clear()
        self.tr.to_confirm = []
        if self.pure:
            self._blob, changes = patient_answers(self.ctx, self._blob, answers, at)
            outcomes = list(self.tr.engines[-1].answer_outcomes)
        else:
            changes = []
            if at is not None and at > self.eng.clock:
                self.gate_timers = _fire_gate_timers(self.ctx, self.eng, self.pid, self.gate_timers, at, changes)
                changes += self.eng.advance_time(at)
            changes += self.eng.apply_answers(self.pid, answers)
            outcomes = list(self.eng.answer_outcomes)
        self._emit(changes, None, "admission")
        return outcomes

    def fact_view_for(self, criterion_id: str, facts_hash: str, as_of: int | None = None
                      ) -> tuple[str, dict | None]:
        """For the batch drain: the criterion's fact view if ``facts_hash`` is still its current hash.

        Returns (status, view): ``current`` with the view (as of ``as_of``, the request time), ``stale`` (the
        facts changed since; an answer would be dropped) or ``untracked``. Reads only; changes nothing."""
        eng = self.eng if self.eng is not None else _load(self.ctx, self._blob)
        crit = eng.index.criteria.get(criterion_id)
        if crit is None or criterion_id not in eng._tracked_cids.get(self.pid, ()):
            return "untracked", None
        if eng.facts_hash(self.pid, crit) != facts_hash:
            return "stale", None
        return "current", fact_view(eng.states[self.pid], tuple(crit.depends_on), as_of)

    def blob(self) -> dict:
        if self.pure:
            return self._blob
        return _dump(self.eng, self.pid, self.gate_timers)

    # -- outputs ----------------------------------------------------------------

    def _emit(self, changes: list[StatusChange], burst: list[dict] | None, label: str) -> None:
        tc = self.tr.to_confirm
        assert len(tc) == len(changes), (len(tc), len(changes))
        index = self.ctx.index
        looked = None
        for c, n in zip(changes, tc):
            # a criterion that changed twice in the same second (timer, then the burst) is listed once
            cids = list(dict.fromkeys(self.tr.step.get((c.patient_id, c.nct_id, c.ts), ())))
            ev = None
            if c.trigger == "event":
                if looked is None and burst:
                    looked = [() if e["kind"] == "death" else index.lookup(event_key(e)) for e in burst]
                ev = attribute_event(index, cids, burst, looked)
            self.out.changes.append(change_row(c, n, cids, ev, self.cohort, label))
        self.tr.step.clear()
        self.tr.to_confirm = []


def start_session(ctx: TracingStepContext, blob: Mapping[str, Any], pure: bool = False) -> PatientSession:
    ctx.tracer.begin()
    return PatientSession(ctx, blob, pure=pure)


def finish_session(s: PatientSession) -> Outputs:
    """Collect judge requests and counters of the session (call once, after the last step)."""
    tr = s.tr
    out = s.out
    for item in tr.judge:
        out.judge.append(judge_row(item, "admission" if item[4] == "init" else item[4]))
    c = tr.counters()
    c["answer_evals"] += tr.answer_evals
    for (phase, st), n in tr.evals.items():
        c[f"{phase}_evals_{st}"] += n
    c["timer_evals"] += tr.timer_evals
    c["judge_requests"] += len(tr.judge)
    c["status_changes_reported"] += sum(1 for r in out.changes if r["from_status"] is not None
                                        and r["from_status"] != r["to_status"])
    c["change_rows"] += len(out.changes)
    out.counters.update(c)
    return out


# ------------------------------------------------------------ initial state


def initial_blob(ctx: TracingStepContext, record: Mapping[str, Any], history: list[dict], as_of: int
                 ) -> tuple[dict, Outputs]:
    """``new_patient`` with the same outputs as a session (trigger ``initial_load``)."""
    tr = ctx.tracer
    tr.begin()
    tr.phase = "init"
    try:
        blob, changes = new_patient(ctx, record, history, as_of)
    finally:
        tr.phase = "replay"
    pid = blob["engine"]["patient_id"]
    cohort = (blob["engine"]["state"].get("patient") or {}).get("cohort")
    out = Outputs()
    for c, n in zip(changes, tr.to_confirm):
        out.changes.append(change_row(c, n, [], None, cohort, "initial_load"))
    assert len(tr.to_confirm) == len(changes)
    for item in tr.judge:
        out.judge.append(judge_row(item, "initial_load"))
    c = tr.counters()
    for (phase, st), n in tr.evals.items():
        c[f"{phase}_evals_{st}"] += n
    c["judge_requests"] += len(tr.judge)
    c["change_rows"] += len(out.changes)
    out.counters.update(c)
    return blob, out


# --------------------------------------------------------------- pair view


def pair_summaries(ctx: StepContext, blob: Mapping[str, Any]) -> dict[str, dict]:
    """Per tracked trial: status, the to-confirm breakdown, failing and pending criteria.

    This is what the patient page shows ("why ruled out", "what is left to
    confirm"); computed from the blob, the same way the offline replay builds
    its candidate view (stale text criteria count as unknown/pending).
    """
    e = blob["engine"]
    results = e["results"]
    stale = set(e.get("stale") or ())
    crits = ctx.index.criteria
    out = {}
    for nct, ts in e["trials"].items():
        failed, pending = [], []
        pend_ev: dict[str, list] = {}
        kinds: Counter = Counter()
        for cid in ctx.index.criteria_of(nct):
            crit = crits[cid]
            if crit.status == "not_patient":
                continue
            r = results.get(cid)
            st = "unknown" if (cid in stale or r is None) else r["status"]
            o = criterion_outcome(crit, st)
            if o == FAIL:
                ev = (r or {}).get("evidence") or []
                failed.append([cid, st, ev[:FAILED_EVIDENCE_CAP]] + ([len(ev)] if len(ev) > FAILED_EVIDENCE_CAP else []))
            elif o == PENDING:
                k = item_kind(crit)
                kinds[k] += 1
                pending.append([cid, k])
                if k in PENDING_EVIDENCE_KINDS and cid not in stale:
                    ev = (r or {}).get("evidence") or []
                    if ev:
                        pend_ev[cid] = ev[:PENDING_EVIDENCE_CAP]
        out[nct] = {"status": ts["status"], "failed": ts["failed"], "pending": ts["pending"],
                    "blocking": ts["blocking"], "to_confirm": ts.get("to_confirm", 0),
                    "opaque_pending": ts.get("opaque_pending", 0), "deceased": ts["deceased"],
                    "breakdown": dict(sorted(kinds.items())), "failed_criteria": failed,
                    "pending_criteria": pending}
        if pend_ev:
            out[nct]["pending_evidence"] = pend_ev
    return out


# pair rows: evidence kept per failed criterion ([cid, status, evidence[:cap]] plus the full count as a 4th
# element when it was cut) and per pending rule item (pending_evidence: why the rule cannot decide yet)
FAILED_EVIDENCE_CAP = 10
PENDING_EVIDENCE_CAP = 3
PENDING_EVIDENCE_KINDS = ("rule_unknown", "partial_rule")


__all__ = ["EVAL_STATUSES", "Outputs", "PatientSession", "Tracer", "TracingStepContext", "attribute_event",
           "finish_session", "initial_blob", "next_wakeup", "pair_summaries", "start_session"]
