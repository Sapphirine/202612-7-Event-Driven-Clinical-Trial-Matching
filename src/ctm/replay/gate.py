"""Candidate gate: which (patient, trial) pairs are tracked at all.

A pair is tracked (its criteria are evaluated and kept current) once the gate
admits it; it then stays tracked (the criteria themselves make it ineligible
when, for example, the patient ages out or dies).

Modes
-----
``window`` (default)
    sex compatible with the trial, AND the trial's age range overlaps the
    patient's ages during the replay window, AND the patient has (now or
    earlier) a condition in the trial's disease code set, AND the patient is
    alive when the pair is admitted.
``now``
    as ``window`` but the age range must hold *at admission time*. A patient
    who has the disease but is too young gets an age timer at the birthday
    when the trial's minimum age is reached.
``none``
    every pair is tracked from the start (for small runs that measure the gate).

The gate is event driven: it is indexed by the disease code keys
(``cond:SYSTEM:code`` -> trials). Only a ``condition_onset`` event whose key is
in the index can admit new pairs, and only for the trials of that disease;
age timers (mode ``now``) are the only other way in.

A trial with no recognised disease is gated by sex and age only.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Iterable

from ctm.rules.keys import event_key
from ctm.state import PatientState
from ctm.state.timeutil import age_years, anniversary

from .rulesets import TrialMeta

MODES = ("window", "now", "none")


class CandidateGate:
    def __init__(self, trials: dict[str, TrialMeta], mode: str, window: tuple[int, int]):
        if mode not in MODES:
            raise ValueError(f"gate mode must be one of {MODES}")
        self.trials = trials
        self.mode = mode
        self.w0, self.w1 = window
        self.by_key: dict[str, set[str]] = defaultdict(set)
        self.no_disease: list[str] = []
        for nct, t in trials.items():
            if t.disease_keys:
                for k in t.disease_keys:
                    self.by_key[k].add(nct)
            else:
                self.no_disease.append(nct)

    # -- pieces -------------------------------------------------------------

    @staticmethod
    def sex_ok(st: PatientState, t: TrialMeta) -> bool:
        if t.sex == "ALL" or st.sex is None:
            return True
        return (t.sex == "FEMALE") == (st.sex == "F")

    @staticmethod
    def _bounds(t: TrialMeta) -> tuple[int, float]:
        lo = int(t.min_age) if t.min_age is not None else 0
        hi = t.max_age if t.max_age is not None else float("inf")
        return lo, hi

    def age_ok_window(self, st: PatientState, t: TrialMeta) -> bool:
        b = st.birth_date
        if b is None:
            return True
        a0 = max(0, age_years(b, self.w0))
        a1 = age_years(b, self.w1 - 1)
        lo, hi = self._bounds(t)
        return max(a0, lo) <= min(a1, hi)

    def age_ok_now(self, st: PatientState, t: TrialMeta, ts: int) -> bool:
        b = st.birth_date
        if b is None:
            return True
        lo, hi = self._bounds(t)
        return lo <= age_years(b, ts) <= hi

    def has_disease(self, st: PatientState, t: TrialMeta) -> bool:
        if not t.disease_keys:
            return True
        bounds = st.bounds
        return any(k in bounds for k in t.disease_keys)

    @staticmethod
    def alive(st: PatientState, ts: int) -> bool:
        return st.death_ts is None or st.death_ts > ts

    # -- decisions ------------------------------------------------------------

    def admits(self, st: PatientState, nct: str, ts: int) -> bool:
        if self.mode == "none":
            return True
        t = self.trials[nct]
        if not (self.alive(st, ts) and self.sex_ok(st, t) and self.has_disease(st, t)):
            return False
        if self.mode == "window":
            return self.age_ok_window(st, t)
        return self.age_ok_now(st, t, ts)

    def age_timer(self, st: PatientState, nct: str, ts: int) -> int | None:
        """Mode ``now``: when a not-yet-admitted pair could be admitted by age alone (else None)."""
        if self.mode != "now" or st.birth_date is None:
            return None
        t = self.trials[nct]
        if not (self.alive(st, ts) and self.sex_ok(st, t) and self.has_disease(st, t)):
            return None
        lo, hi = self._bounds(t)
        if age_years(st.birth_date, ts) >= lo:
            return None
        when = anniversary(st.birth_date, lo)
        if when >= self.w1 or lo > hi:
            return None
        return when

    def initial(self, st: PatientState, ts: int) -> tuple[list[str], list[tuple[int, str]]]:
        """At replay start: (trials admitted now, age timers [(time, nct)])."""
        admit, timers = [], []
        for nct in sorted(self.trials):
            if self.admits(st, nct, ts):
                admit.append(nct)
            else:
                w = self.age_timer(st, nct, ts)
                if w is not None:
                    timers.append((w, nct))
        return admit, timers

    def candidates(self, events: Iterable[dict]) -> set[str]:
        """Trials whose gate may have opened because of these events (disease index lookup)."""
        out: set[str] = set()
        if self.mode == "none":
            return out
        for e in events:
            if e["kind"] == "condition_onset":
                hit = self.by_key.get(event_key(e))
                if hit:
                    out |= hit
        return out

    def on_burst(self, st: PatientState, events: Iterable[dict], ts: int, tracked: set[str]
                 ) -> tuple[list[str], list[tuple[int, str]]]:
        """After a burst: (newly admitted trials, new age timers)."""
        admit, timers = [], []
        for nct in sorted(self.candidates(events) - tracked):
            if self.admits(st, nct, ts):
                admit.append(nct)
            else:
                w = self.age_timer(st, nct, ts)
                if w is not None:
                    timers.append((w, nct))
        return admit, timers
