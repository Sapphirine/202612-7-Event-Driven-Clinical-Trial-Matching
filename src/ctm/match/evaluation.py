"""Evaluate a rule expression against a patient state at a point in time.

Three-valued (Kleene) logic
---------------------------
Every node evaluates to ``met``, ``not_met`` or ``unknown``.

=========  ======================================================
``and``    not_met if any item is not_met; else unknown if any is unknown; else met
``or``     met if any item is met; else unknown if any is unknown; else not_met
``not``    swaps met and not_met; unknown stays unknown
=========  ======================================================

Missing data (:class:`Policy`)
------------------------------
* ``absent_record`` (default ``not_met``, closed world): no matching condition,
  medication or procedure record, or no lab result at all for a "has a result"
  lab atom. Set to ``unknown`` for an open-world run.
* ``absent_lab`` (default ``unknown``, open world): no lab result inside the
  window for a lab atom with a value test. Set to ``not_met`` for a closed-world run.
* A record that exists but does not satisfy the atom is always ``not_met``
  (for example a resolved condition for state ``active``).
* Unknown birth date -> age atoms ``unknown``; unknown sex -> sex atoms ``unknown``.

Lab units: a result whose unit is not one of the atom's units (compared after
trimming, case-insensitively) or has no unit gives ``unknown`` with the reason
"unit mismatch"; values are never converted.

Death: once the patient has a ``death`` event at or before the evaluation
time, the clock stops at the death time: the expression is evaluated as of
the moment of death and ``next_change_at`` is None. (Trial status for a dead
patient is always ``ineligible``, see :mod:`ctm.match.trial`.)

next_change_at
--------------
Each atom reports the earliest time after ``t`` at which its own value could
change without a new event (a birthday that crosses a bound, a record leaving
a lookback window, a minimum duration being reached). The top-level
:func:`evaluate` then steps through those candidate times in order and
re-evaluates the whole expression at each one until the status really differs,
so ``next_change_at`` is the exact time the criterion's status next changes
(given no new events), not just a bound. A safety cap
(:data:`MAX_TIMER_STEPS`) returns an earlier, conservative time if exceeded;
the timer then simply fires early and re-evaluates.

Windows are half-open: a record at time ``ts`` is inside a ``lookback_days``
window of length W at evaluation time t when ``ts <= t < ts + W`` (it leaves at
exactly ``ts + W``). Periods are ``[start, end)``: a drug stopped at ``end`` is no
longer current at ``end``.
"""

from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass
from functools import lru_cache
from heapq import merge as heap_merge
from operator import itemgetter
from typing import Any, Callable

from ctm.rules.model import (
    Age,
    And,
    Condition,
    Criterion,
    Encounter,
    Ethnicity,
    Lab,
    Medication,
    Node,
    Not,
    Opaque,
    Or,
    Procedure,
    Race,
    Sex,
    atom_keys,
)
from ctm.state.patient_state import OPEN_END, UNKNOWN_START, PatientState, merge_periods
from ctm.state.timeutil import DAY, age_months, age_years, anniversary, month_anniversary, to_epoch, to_iso

MET = "met"
NOT_MET = "not_met"
UNKNOWN = "unknown"
STATUSES = (MET, NOT_MET, UNKNOWN)

MAX_EVIDENCE = 6
MAX_TIMER_STEPS = 512

_TS = itemgetter(0)


@dataclass(frozen=True)
class Policy:
    """Missing-data policy; see module docs."""

    absent_record: str = NOT_MET
    absent_lab: str = UNKNOWN

    def __post_init__(self) -> None:
        for name in ("absent_record", "absent_lab"):
            if getattr(self, name) not in (NOT_MET, UNKNOWN):
                raise ValueError(f"Policy.{name} must be 'not_met' or 'unknown'")


DEFAULT_POLICY = Policy()
OPEN_WORLD = Policy(absent_record=UNKNOWN, absent_lab=UNKNOWN)
CLOSED_WORLD = Policy(absent_record=NOT_MET, absent_lab=NOT_MET)


@dataclass(frozen=True, slots=True)
class Result:
    """Outcome of evaluating one criterion for one patient at one time.

    ``evidence`` is a short tuple of dicts (atom, concept, status, and where
    available event_id, ts, code, value, unit, reason). ``next_change_at`` is
    epoch seconds or None.
    """

    status: str
    evidence: tuple[dict, ...] = ()
    next_change_at: int | None = None

    def to_dict(self) -> dict[str, Any]:
        ev = []
        for e in self.evidence:
            e = dict(e)
            if isinstance(e.get("ts"), int):
                e["ts"] = to_iso(e["ts"])
            ev.append(e)
        return {"status": self.status, "evidence": ev, "next_change_at": to_iso(self.next_change_at)}

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Result":
        """Inverse of :meth:`to_dict` (for results stored in a database row)."""
        ev = []
        for e in d.get("evidence", ()):
            e = dict(e)
            if isinstance(e.get("ts"), str):
                e["ts"] = to_epoch(e["ts"])
            ev.append(e)
        nxt = d.get("next_change_at")
        return cls(d["status"], tuple(ev), to_epoch(nxt) if nxt is not None else None)


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def _mn(a: int | None, b: int | None) -> int | None:
    if a is None:
        return b
    if b is None:
        return a
    return a if a < b else b


@lru_cache(maxsize=4096)
def _keys(atom) -> tuple[str, ...]:
    return atom_keys(atom)


@lru_cache(maxsize=4096)
def _folded(values: tuple[str, ...]) -> frozenset[str]:
    return frozenset(v.strip().casefold() for v in values)


_GATHER_CACHE: dict | None = None
"""Set by the engine around one evaluation while the patient's state and the time stay the same (see
``IncrementalEngine._rule_result``): merged fact lists are then reused between criteria. None = no cache."""


def _gather(store: dict, keys: tuple[str, ...]) -> list:
    """Facts of several keys merged by time (no copy for a single key)."""
    if len(keys) == 1:
        return store.get(keys[0], ())
    cache = _GATHER_CACHE
    if cache is not None:
        hit = cache.get((id(store), keys))
        if hit is not None:
            return hit
    lists = [store[k] for k in keys if k in store]
    if not lists:
        out = ()
    elif len(lists) == 1:
        out = lists[0]
    else:
        out = list(heap_merge(*lists))
    if cache is not None:
        cache[(id(store), keys)] = out
    return out


def _code_of(store: dict, keys: tuple[str, ...], eid: str | None) -> str | None:
    """Which key (code) a fact with this event id is stored under."""
    if eid is None:
        return None
    if len(keys) == 1:
        return keys[0]
    for k in keys:
        for f in store.get(k, ()):
            if f[1] == eid:
                return k
    return None


def _ev(atom, status: str, **kw) -> dict:
    d = {"atom": type(atom).__name__.lower(), "status": status}
    concept = getattr(atom, "concept", None)
    if concept:
        d["concept"] = concept
    for k, v in kw.items():
        if v is not None:
            d[k] = v
    return d


def _days(seconds: int) -> int:
    return seconds // DAY


# ---------------------------------------------------------------------------
# atoms: each returns (status, evidence list, next candidate time or None)
# ---------------------------------------------------------------------------


def _missing(atom, default: str) -> str:
    """Status for "no record": the atom's ``if_missing`` (v1.1) or the policy default."""
    return atom.if_missing or default


def _age(atom: Age, st: PatientState, t: int, pol: Policy):
    b = st.birth_date
    if b is None:
        return UNKNOWN, [_ev(atom, UNKNOWN, reason="birth date unknown")], None
    months = atom.unit == "months"
    ann = month_anniversary if months else anniversary
    ok = True
    nxt = None
    if atom.min is not None:
        a = ann(b, atom.min)
        if t < a:
            ok = False
            nxt = a
    if atom.max is not None:
        a = ann(b, atom.max + 1)
        if t >= a:
            ok = False
        else:
            nxt = _mn(nxt, a)
    status = MET if ok else NOT_MET
    value = age_months(b, t) if months else age_years(b, t)
    return status, [_ev(atom, status, value=value, unit=atom.unit)], nxt


def _opaque(atom: Opaque, st: PatientState, t: int, pol: Policy):
    return UNKNOWN, [_ev(atom, UNKNOWN, why=atom.why, reason=f"cannot be checked ({atom.why})")], None


def _sex(atom: Sex, st: PatientState, t: int, pol: Policy):
    if st.sex is None:
        return UNKNOWN, [_ev(atom, UNKNOWN, reason="sex unknown")], None
    status = MET if st.sex == atom.value else NOT_MET
    return status, [_ev(atom, status, value=st.sex)], None


def _demographic(field: str):
    def fn(atom, st: PatientState, t: int, pol: Policy):
        v = st.record.get(field)
        if not v:
            return UNKNOWN, [_ev(atom, UNKNOWN, reason=f"{field} unknown")], None
        v = str(v).strip().lower()
        status = MET if v in atom.values else NOT_MET
        return status, [_ev(atom, status, value=v)], None
    return fn


_ACTIVE_STATES = ("active", "current")
_ONSET_STATES = ("onset", "started")


def _period_atom(atom: Condition | Medication, st: PatientState, t: int, pol: Policy):
    keys = _keys(atom)
    if len(keys) == 1:
        ps = st.periods(keys[0])
    else:
        ps = []
        for k in keys:
            p = st.periods(k)
            if p:
                ps.extend(p)
        ps = merge_periods(ps)
    W = atom.lookback_days * DAY if atom.lookback_days is not None else None
    D = atom.min_duration_days * DAY if atom.min_duration_days is not None else None
    F = atom.first_before_days * DAY if atom.first_before_days is not None else None
    need = atom.min_count or 1
    mode = "active" if atom.state in _ACTIVE_STATES else "onset" if atom.state in _ONSET_STATES else "ever"

    nxt = None
    hit = None
    n_hits = 0
    any_record = None
    for p in ps:
        s, e = p[0], p[1]
        # times after t at which this period could change the atom's value
        if s > t:
            nxt = _mn(nxt, s)
            continue
        any_record = p
        if t < e < OPEN_END:
            nxt = _mn(nxt, e)
        if mode == "active":
            if s <= t < e:
                hit = p
                if D is not None and s != UNKNOWN_START and s + D > t:
                    nxt = _mn(nxt, s + D)
        elif mode == "ever":
            if W is None:
                hit = hit or p
            elif e == OPEN_END or t < e + W:
                hit = p
                if e != OPEN_END:
                    nxt = _mn(nxt, e + W)
        else:  # onset / started
            if s != UNKNOWN_START and t < s + W:
                hit = p
                n_hits += 1
                nxt = _mn(nxt, s + W)

    # first_before_days: the earliest record is old enough (known, unknown, or not yet)
    first_ok = True
    if F is not None and ps and ps[0][0] <= t:
        s0, e0 = ps[0][0], ps[0][1]
        if s0 == UNKNOWN_START:
            if e0 == OPEN_END:
                first_ok = None  # start unknown and still running: never known
            else:
                first_ok = True if e0 + F <= t else None  # started before e0, maybe long enough
                if e0 + F > t:
                    nxt = _mn(nxt, e0 + F)
        elif s0 + F > t:
            first_ok = False
            nxt = _mn(nxt, s0 + F)

    if hit is not None:
        s, e, se, ee = hit
        eid = se if se is not None else ee
        code = _code_of(st.bounds, keys, eid)
        ev_kw = dict(event_id=eid, ts=s if s != UNKNOWN_START else None, code=code,
                     display=st.labels.get(code) if code else None)
        if mode == "active" and D is not None:
            if s == UNKNOWN_START:
                return UNKNOWN, [_ev(atom, UNKNOWN, reason="start date not recorded", **ev_kw)], nxt
            if s + D > t:
                return NOT_MET, [_ev(atom, NOT_MET, reason=f"active for {_days(t - s)} days, needs {atom.min_duration_days}", **ev_kw)], nxt
        if mode == "onset" and n_hits < need:
            return NOT_MET, [_ev(atom, NOT_MET, reason=f"{n_hits} in the window, needs {need}", **ev_kw)], nxt
        if first_ok is False:
            return NOT_MET, [_ev(atom, NOT_MET, reason=f"first record less than {atom.first_before_days} days ago",
                                 **ev_kw)], nxt
        if first_ok is None:
            return UNKNOWN, [_ev(atom, UNKNOWN, reason="date of the first record not known", **ev_kw)], nxt
        return MET, [_ev(atom, MET, **ev_kw)], nxt

    if mode == "active" and any_record is not None:
        s, e, se, ee = any_record
        code = _code_of(st.bounds, keys, ee or se)
        return NOT_MET, [_ev(atom, NOT_MET, reason="ended", event_id=ee, ts=e, code=code)], nxt
    reason = "no record" if W is None else f"no record in the last {atom.lookback_days} days"
    status = _missing(atom, pol.absent_record)
    return status, [_ev(atom, status, reason=reason)], nxt


def _point_atom(atom: Procedure | Encounter, st: PatientState, t: int, pol: Policy):
    """Procedures and encounters: records (points in time) in a window, counted."""
    keys = _keys(atom)
    pts = _gather(st.points, keys)
    hi = bisect_right(pts, t, key=_TS)
    nxt = pts[hi][0] if hi < len(pts) else None
    if atom.lookback_days is not None:
        W = atom.lookback_days * DAY
        lo = bisect_right(pts, t - W, key=_TS, hi=hi)
        if lo < hi:
            nxt = _mn(nxt, pts[lo][0] + W)  # the oldest record in the window leaves first
    else:
        lo = 0
    n = hi - lo
    if n == 0:
        reason = "no record" if atom.lookback_days is None else f"no record in the last {atom.lookback_days} days"
        status = _missing(atom, pol.absent_record)
        return status, [_ev(atom, status, reason=reason)], nxt
    last = pts[hi - 1]
    code = _code_of(st.points, keys, last[1])
    ev_kw = dict(event_id=last[1], ts=last[0], code=code, display=st.labels.get(code) if code else None)
    need = atom.min_count or 1
    if n < need:
        return NOT_MET, [_ev(atom, NOT_MET, reason=f"{n} in the window, needs {need}", **ev_kw)], nxt
    if atom.first_before_days is not None:
        first = pts[0][0] + atom.first_before_days * DAY
        if first > t:
            return NOT_MET, [_ev(atom, NOT_MET, reason=f"first record less than {atom.first_before_days} days ago",
                                 **ev_kw)], _mn(nxt, first)
    return MET, [_ev(atom, MET, count=n if need > 1 else None, **ev_kw)], nxt


def _unit_ok(atom: Lab, unit: str | None) -> bool:
    return unit is not None and unit.strip().casefold() in _folded(atom.unit)


def _lab_test(atom: Lab, o) -> tuple[str, str | None]:
    """Test one result: (status, reason)."""
    if atom.text_in is not None:
        if o[3] is None:
            return UNKNOWN, "result has no text value"
        return (MET if o[3].strip().casefold() in _folded(atom.text_in) else NOT_MET), None
    v = o[2]
    if v is None:
        return UNKNOWN, "result is not numeric"
    if not _unit_ok(atom, o[4]):
        return UNKNOWN, f"unit mismatch: result in {o[4]!r}, rule expects {list(atom.unit)}"
    lo, hi = atom.min, atom.max
    if lo is not None and (v < lo or (atom.min_exclusive and v == lo)):
        return NOT_MET, None
    if hi is not None and (v > hi or (atom.max_exclusive and v == hi)):
        return NOT_MET, None
    return MET, None


def _lab_ev(atom: Lab, st: PatientState, keys, o, status: str, reason: str | None = None) -> dict:
    code = _code_of(st.obs, keys, o[1])
    value = o[2] if o[2] is not None else o[3]
    return _ev(atom, status, event_id=o[1], ts=o[0], code=code, value=value, unit=o[4], reason=reason)


def _lab(atom: Lab, st: PatientState, t: int, pol: Policy):
    keys = _keys(atom)
    obs = _gather(st.obs, keys)
    hi = bisect_right(obs, t, key=_TS)
    nxt = obs[hi][0] if hi < len(obs) else None
    if atom.lookback_days is not None:
        W = atom.lookback_days * DAY
        lo = bisect_right(obs, t - W, key=_TS, hi=hi)
        if lo < hi:
            nxt = _mn(nxt, obs[lo][0] + W)
    else:
        lo = 0
    if lo >= hi:
        status = _missing(atom, pol.absent_lab if atom.has_value_test else pol.absent_record)
        reason = "no result" if atom.lookback_days is None else f"no result in the last {atom.lookback_days} days"
        return status, [_ev(atom, status, reason=reason)], nxt
    need = atom.min_count or 1
    if not atom.has_value_test:
        if hi - lo < need:
            return NOT_MET, [_lab_ev(atom, st, keys, obs[hi - 1], NOT_MET,
                                     f"{hi - lo} results in the window, needs {need}")], nxt
        return MET, [_lab_ev(atom, st, keys, obs[hi - 1], MET)], nxt

    sel = atom.select
    if sel == "latest":
        o = obs[hi - 1]
        status, reason = _lab_test(atom, o)
        return status, [_lab_ev(atom, st, keys, o, status, reason)], nxt
    if sel == "any":
        first_unknown = None
        passed = unknown = 0
        first_pass = None
        for i in range(hi - 1, lo - 1, -1):
            o = obs[i]
            status, reason = _lab_test(atom, o)
            if status == MET:
                passed += 1
                first_pass = first_pass or o
                if passed >= need:
                    return MET, [_lab_ev(atom, st, keys, first_pass, MET)], nxt
            elif status == UNKNOWN:
                unknown += 1
                if first_unknown is None:
                    first_unknown = (o, reason)
        if first_unknown is not None and passed + unknown >= need:
            o, reason = first_unknown
            return UNKNOWN, [_lab_ev(atom, st, keys, o, UNKNOWN, reason)], nxt
        reason = f"{passed} passing results, needs {need}" if need > 1 else None
        return NOT_MET, [_lab_ev(atom, st, keys, first_pass or obs[hi - 1], NOT_MET, reason)], nxt
    # min / max: every result must be usable, then test the extreme value
    best = None
    for i in range(lo, hi):
        o = obs[i]
        if o[2] is None:
            return UNKNOWN, [_lab_ev(atom, st, keys, o, UNKNOWN, "result is not numeric")], nxt
        if not _unit_ok(atom, o[4]):
            return UNKNOWN, [_lab_ev(atom, st, keys, o, UNKNOWN,
                                     f"unit mismatch: result in {o[4]!r}, rule expects {list(atom.unit)}")], nxt
        if best is None or (o[2] < best[2] if sel == "min" else o[2] > best[2]):
            best = o
    status, reason = _lab_test(atom, best)
    return status, [_lab_ev(atom, st, keys, best, status, reason)], nxt


# ---------------------------------------------------------------------------
# tree
# ---------------------------------------------------------------------------


def _eval(node: Node, st: PatientState, t: int, pol: Policy):
    fn = _DISPATCH[type(node)]
    return fn(node, st, t, pol)


def _and_or(node: And | Or, st: PatientState, t: int, pol: Policy):
    decisive = NOT_MET if type(node) is And else MET
    other = MET if decisive == NOT_MET else NOT_MET
    nxt = None
    evidence: dict[str, list] = {MET: [], NOT_MET: [], UNKNOWN: []}
    seen: set[str] = set()
    for child in node.items:
        s, ev, n = _eval(child, st, t, pol)
        seen.add(s)
        evidence[s].extend(ev)
        if n is not None:
            nxt = _mn(nxt, n)
    if decisive in seen:
        return decisive, evidence[decisive], nxt
    if UNKNOWN in seen:
        return UNKNOWN, evidence[UNKNOWN], nxt
    return other, evidence[other], nxt


def _not(node: Not, st: PatientState, t: int, pol: Policy):
    s, ev, n = _eval(node.item, st, t, pol)
    return (NOT_MET if s == MET else MET if s == NOT_MET else UNKNOWN), ev, n


_DISPATCH: dict[type, Callable] = {
    And: _and_or,
    Or: _and_or,
    Not: _not,
    Age: _age,
    Sex: _sex,
    Condition: _period_atom,
    Medication: _period_atom,
    Procedure: _point_atom,
    Encounter: _point_atom,
    Race: _demographic("race"),
    Ethnicity: _demographic("ethnicity"),
    Lab: _lab,
    Opaque: _opaque,
}


def _opaque_first(ev: list) -> list:
    """Keep opaque evidence when the list is trimmed (it explains a partial rule)."""
    return [e for e in ev if e.get("atom") == "opaque"] + [e for e in ev if e.get("atom") != "opaque"]


def is_opaque_unknown(result: "Result") -> bool:
    """True if an ``unknown`` result is (at least partly) due to an ``opaque`` part."""
    return result.status == UNKNOWN and any(e.get("atom") == "opaque" for e in result.evidence)


def evaluate(expr: Node, state: PatientState, as_of, policy: Policy = DEFAULT_POLICY) -> Result:
    """Evaluate an expression for a patient at ``as_of`` (any time-like value).

    Returns the status, a short evidence list, and the exact time at which the
    status would next change if no new event arrived (None if never).
    """
    t0 = to_epoch(as_of)
    death = state.death_ts
    if death is not None and death <= t0:
        status, ev, _ = _eval(expr, state, death, policy)
        note = {"atom": "death", "status": status, "ts": death,
                "reason": "patient died; evaluated as of the time of death"}
        return Result(status, (note, *ev[: MAX_EVIDENCE - 1]), None)

    status, ev, nxt = _eval(expr, state, t0, policy)
    if status == UNKNOWN and len(ev) > MAX_EVIDENCE:
        ev = _opaque_first(ev)
    steps = 0
    while nxt is not None:
        if death is not None and nxt > death:
            nxt = None  # frozen at death; nothing changes between here and death
            break
        s2, _, n2 = _eval(expr, state, nxt, policy)
        if s2 != status:
            break
        if death is not None and nxt == death:
            nxt = None
            break
        steps += 1
        if steps >= MAX_TIMER_STEPS:
            break  # conservative: the timer fires early and re-evaluates
        nxt = n2
    return Result(status, tuple(ev[:MAX_EVIDENCE]), nxt)


# ---------------------------------------------------------------------------
# criteria
# ---------------------------------------------------------------------------

Judge = Callable[[Criterion, PatientState, int], "Result | str"]
"""A judge for ``text`` criteria: (criterion, state, as_of epoch) -> Result or status string."""

NOT_JUDGED = Result(UNKNOWN, ({"atom": "text", "status": UNKNOWN, "reason": "free-text criterion, not judged"},))
UNOBSERVABLE = Result(UNKNOWN, ({"atom": "unobservable", "status": UNKNOWN, "reason": "data not available in patient records"},))
HUMAN = Result(UNKNOWN, ({"atom": "human", "status": UNKNOWN, "reason": "to be confirmed by a person"},))
NOT_PATIENT = Result(UNKNOWN, ({"atom": "not_patient", "status": UNKNOWN, "reason": "not about the patient"},))


def default_judge(criterion: Criterion, state: PatientState, as_of: int) -> Result:
    """The default judge for text criteria: always ``unknown``."""
    return NOT_JUDGED


def evaluate_criterion(
    criterion: Criterion,
    state: PatientState,
    as_of,
    policy: Policy = DEFAULT_POLICY,
    judge: Judge | None = None,
) -> Result:
    """Evaluate one criterion of any status (``text`` goes to ``judge``)."""
    if criterion.status == "rule":
        return evaluate(criterion.expr, state, as_of, policy)
    if criterion.status == "text":
        r = (judge or default_judge)(criterion, state, to_epoch(as_of))
        if isinstance(r, str):
            r = Result(r)
        if r.status not in STATUSES:
            raise ValueError(f"judge returned invalid status {r.status!r}")
        return r
    if criterion.status == "unobservable":
        return UNOBSERVABLE
    if criterion.status == "human":
        return HUMAN
    return NOT_PATIENT
