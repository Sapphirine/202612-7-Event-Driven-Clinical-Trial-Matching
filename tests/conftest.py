"""Shared test helpers for tests/rules, tests/state and tests/match.

The ``f`` fixture is a small factory for events, patients, criteria and states
so each test states only what matters to it.
"""

from __future__ import annotations

import itertools
from typing import Any

import pytest

from ctm.rules import parse_criterion
from ctm.state import PatientState

DEFAULT_PATIENT = {
    "patient_id": "p1",
    "birth_date": "1960-05-01",
    "death_date": None,
    "sex": "F",
    "race": "white",
    "ethnicity": "nonhispanic",
    "cohort": "base",
}


class Factory:
    """Builds contract-shaped test data with unique event ids."""

    def __init__(self) -> None:
        self._ids = itertools.count(1)

    def patient(self, **kw: Any) -> dict:
        return {**DEFAULT_PATIENT, **kw}

    def state(self, *events: dict, **patient_kw: Any) -> PatientState:
        st = PatientState(self.patient(**patient_kw))
        for e in events:
            st.apply(e)
        return st

    def event(self, kind: str, ts: str, system: str | None = None, code: str | None = None, *,
              patient_id: str = "p1", event_id: str | None = None, value_num: float | None = None,
              value_text: str | None = None, unit: str | None = None, display: str | None = None,
              phase: str = "replay") -> dict:
        return {
            "event_id": event_id or f"e{next(self._ids):05d}",
            "patient_id": patient_id,
            "ts": ts,
            "kind": kind,
            "system": system,
            "code": code,
            "display": display if display is not None else (f"{system}:{code}" if code else "death"),
            "value_num": value_num,
            "value_text": value_text,
            "unit": unit,
            "encounter_id": None,
            "phase": phase,
        }

    # shorthands -----------------------------------------------------------
    def onset(self, ts, code="44054006", system="SNOMED", **kw):
        return self.event("condition_onset", ts, system, code, **kw)

    def resolved(self, ts, code="44054006", system="SNOMED", **kw):
        return self.event("condition_resolved", ts, system, code, **kw)

    def med_start(self, ts, code="106892", system="RXNORM", **kw):
        return self.event("medication_start", ts, system, code, **kw)

    def med_stop(self, ts, code="106892", system="RXNORM", **kw):
        return self.event("medication_stop", ts, system, code, **kw)

    def obs(self, ts, value=None, unit="%", code="4548-4", system="LOINC", text=None, **kw):
        return self.event("observation", ts, system, code, value_num=value, value_text=text,
                          unit=unit, **kw)

    def proc(self, ts, code="265764009", system="SNOMED", **kw):
        return self.event("procedure", ts, system, code, **kw)

    def enc(self, ts, code="185349003", system="SNOMED", **kw):
        return self.event("encounter", ts, system, code, **kw)

    def death(self, ts, **kw):
        return self.event("death", ts, None, None, **kw)

    def criterion(self, expr: dict | None = None, *, cid: str = "NCT00000001:inc:1",
                  status: str = "rule", text: str = "test criterion", **kw) -> Any:
        rec = {"criterion_id": cid, "text": text, "status": status, **kw}
        if expr is not None:
            rec["expr"] = expr
        return parse_criterion(rec)


@pytest.fixture
def f() -> Factory:
    return Factory()
