"""Evaluate trial versions against patient states at one simulated time; pair differences.

For every patient and trial version this does what ``IncrementalEngine.add_trial``
does for one patient: the candidate gate (mode ``now``) decides at time ``as_of``
whether the pair is tracked, and a tracked pair has all its criteria evaluated
at ``as_of`` (``IncrementalEngine.track``: the cascade on, untracked at death,
no judge answers, so a text criterion is pending). The engine is the one of the
patient stream; only its input differs (a few trials, every patient).

The gate needs only sex, birth date, death time and which focus-disease condition
codes the patient ever had, so a :class:`GateView` with those fields is checked
first and the full state is decoded only for patients admitted to at least one
of the trials.
"""

from __future__ import annotations

import zlib
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Iterator, Mapping

from ctm.match import DependencyIndex, IncrementalEngine
from ctm.match.trial import PENDING, criterion_outcome
from ctm.replay.gate import CandidateGate
from ctm.replay.rulesets import TrialMeta, trial_meta
from ctm.rules import parse_criteria
from ctm.state import PatientState
from ctm.state.timeutil import parse_date, to_epoch

from .resolve import is_unconverted

PAIR_FIELDS = ("status", "blocking", "failed", "pending", "to_confirm", "opaque_pending", "unconverted")
"""A pair's value; two pairs with the same value are the same result."""


@dataclass(frozen=True)
class GateView:
    """What the candidate gate reads from a patient (duck-typed like ``PatientState``)."""

    patient_id: str
    sex: str | None
    birth_date: Any
    death_ts: int | None
    bounds: frozenset[str]


def gate_view(st: PatientState, keys: Iterable[str] | None = None) -> GateView:
    """Gate fields of a state; ``keys`` restricts the condition keys kept (e.g. to the focus code sets)."""
    b = st.bounds.keys() if keys is None else (k for k in st.bounds if k in keys)
    return GateView(st.patient_id, st.sex, st.birth_date, st.death_ts, frozenset(b))


def pack_state(st: PatientState) -> bytes:
    return zlib.compress(st.to_json().encode("utf-8"), 1)


def unpack_state(data: bytes) -> PatientState:
    return PatientState.from_json(zlib.decompress(bytes(data)).decode("utf-8"))


class _Group:
    """Trial versions with distinct trial ids: one rule index, one gate."""

    def __init__(self, bundles: list[Mapping[str, Any]], code_sets, window: tuple[int, int]):
        self.bundles = list(bundles)
        crits = []
        self.metas: dict[str, TrialMeta] = {}
        self.hash: dict[str, str] = {}
        self.unconverted: dict[str, frozenset[str]] = {}
        for b in self.bundles:
            nct = b["nct_id"]
            crits += parse_criteria(b["criteria"])
            self.metas[nct] = trial_meta({**b["trial"], "nct_id": nct}, code_sets)
            self.hash[nct] = b["hash"]
            self.unconverted[nct] = frozenset(c["criterion_id"] for c in b["criteria"] if is_unconverted(c))
        self.index = DependencyIndex(crits)
        self.gate = CandidateGate(self.metas, "now", window)

    def engine(self) -> IncrementalEngine:
        return IncrementalEngine(self.index, gate=lambda st, nct: False, use_timers=True, ignore_after_death=True,
                                 lazy_text=True, untrack_at_death=True)


class TrialEvaluator:
    """Evaluates a list of trial versions (bundles of ``Version.to_bundle``) at ``as_of``.

    Two versions of the same trial (the version before and after an update) may be
    evaluated together; they go into different groups.
    """

    def __init__(self, bundles: Iterable[Mapping[str, Any]], code_sets: Mapping[str, frozenset[str]], as_of,
                 window: tuple[Any, Any]):
        self.as_of = to_epoch(as_of)
        w = (to_epoch(window[0]), to_epoch(window[1]))
        groups: list[list[Mapping[str, Any]]] = []
        for b in bundles:
            for g in groups:
                if all(x["nct_id"] != b["nct_id"] for x in g):
                    g.append(b)
                    break
            else:
                groups.append([b])
        self.groups = [_Group(g, code_sets, w) for g in groups]
        self.focus_keys = frozenset().union(*(frozenset(v) for v in code_sets.values())) if code_sets else frozenset()

    def admitted(self, view) -> list[tuple[_Group, str]]:
        t = self.as_of
        return [(g, nct) for g in self.groups for nct in g.metas if g.gate.admits(view, nct, t)]

    def evaluate(self, st: PatientState, only: list[tuple[_Group, str]] | None = None) -> list[dict]:
        """Pair rows of one patient (admitted pairs only)."""
        todo = self.admitted(st) if only is None else only
        out = []
        by_group: dict[int, list[str]] = {}
        for g, nct in todo:
            by_group.setdefault(id(g), []).append(nct)
        for g in self.groups:
            ncts = by_group.get(id(g))
            if not ncts:
                continue
            eng = g.engine()
            pid = st.patient_id
            eng.add_patient(st, as_of=self.as_of)
            for nct in ncts:
                eng.track(pid, nct)
                ts = eng.trial_statuses[pid].get(nct)
                if ts is None:  # not tracked (dead at as_of): the gate already refuses these
                    continue
                unconv = 0
                for cid in g.unconverted[nct]:
                    r = eng.results[pid].get(cid)
                    crit = g.index.criteria[cid]
                    if r is not None and criterion_outcome(crit, r.status) == PENDING:
                        unconv += 1
                out.append({"patient_id": pid, "nct_id": nct, "version": g.hash[nct],
                            "cohort": st.record.get("cohort"), "status": ts.status, "blocking": ts.blocking,
                            "failed": ts.failed, "pending": ts.pending, "to_confirm": ts.to_confirm,
                            "opaque_pending": ts.opaque_pending, "unconverted": unconv, "deceased": ts.deceased})
            eng.drop_patient(pid)
        return out

    def evaluate_rows(self, rows: Iterable[Mapping[str, Any]], load: Callable[[Mapping[str, Any]], PatientState]
                      ) -> Iterator[dict]:
        """Rows of a patient snapshot (gate fields + packed state); states are decoded only when needed."""
        for r in rows:
            keys = r.get("keys")
            view = GateView(r["patient_id"], r.get("sex"), parse_date(r.get("birth_date")),
                            None if r.get("death_ts") is None else int(r["death_ts"]),
                            frozenset(() if keys is None else keys))
            todo = self.admitted(view)
            if todo:
                yield from self.evaluate(load(r), todo)


def pair_value(r: Mapping[str, Any]) -> tuple:
    return tuple(r.get(k) for k in PAIR_FIELDS)


def diff_pairs(nct_id: str, old: Mapping[str, Mapping[str, Any]], new: Mapping[str, Mapping[str, Any]]
               ) -> list[dict]:
    """Changes of one trial's pairs: ``new`` (now tracked), ``changed`` (value differs), ``removed``.

    ``old`` / ``new``: patient_id -> pair row. Unchanged pairs give no row.
    """
    out = []
    for pid in sorted(set(old) | set(new)):
        a, b = old.get(pid), new.get(pid)
        if a is None:
            kind = "new"
        elif b is None:
            kind = "removed"
        elif pair_value(a) != pair_value(b):
            kind = "changed"
        else:
            continue
        out.append({"nct_id": nct_id, "patient_id": pid, "change": kind,
                    "from_status": a and a["status"], "to_status": b and b["status"],
                    "from_blocking": a and a["blocking"], "to_blocking": b and b["blocking"],
                    "from_version": a and a.get("version"), "to_version": b and b.get("version")})
    return out


def snapshot_row(st: PatientState, focus_keys: frozenset[str]) -> dict:
    """One row of the patient snapshot (gate fields + packed state)."""
    return {"patient_id": st.patient_id, "sex": st.sex,
            "birth_date": None if st.birth_date is None else st.birth_date.isoformat(),
            "death_ts": st.death_ts, "keys": sorted(k for k in st.bounds if k in focus_keys),
            "cohort": st.record.get("cohort"), "state": pack_state(st)}


def build_state(record: Mapping[str, Any], events: Iterable[Mapping[str, Any]], as_of) -> PatientState:
    """A patient's state at ``as_of``: events up to that time, none after the patient's death (as the stream)."""
    t = to_epoch(as_of)
    st = PatientState(record)
    for e in sorted(events, key=lambda e: (to_epoch(e["ts"]), str(e["event_id"]))):
        ts = to_epoch(e["ts"])
        if ts > t:
            continue
        d = st.death_ts
        if d is not None and ts > d:
            continue
        st.apply(e)
    return st


__all__ = ["GateView", "PAIR_FIELDS", "TrialEvaluator", "build_state", "diff_pairs", "gate_view", "pack_state",
           "pair_value", "snapshot_row", "unpack_state"]
