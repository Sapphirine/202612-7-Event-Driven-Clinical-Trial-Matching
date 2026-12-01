"""Fixture trials and patients for the trial update consumer.

Two focus diseases with one condition code each; a base rule set with one trial
(``NCT00000001``, type 2 diabetes) and a conversion cache that knows a few texts.
"""

from __future__ import annotations

import pytest

from ctm.state import PatientState
from ctm.trials.split import text_hash
from ctm.trialupd.resolve import ConversionCache, Resolver

T2D = "cond:SNOMED:44054006"
HTN = "cond:SNOMED:38341003"
CODE_SETS = {"type2_diabetes": frozenset({T2D}), "hypertension": frozenset({HTN})}
AS_OF = "2026-11-01T00:00:00Z"
WINDOW = ("2016-11-01T00:00:00Z", "2026-11-01T00:00:00Z")

HBA1C = {"type": "lab", "select": "latest", "min": 7.0, "concept": "HbA1c", "codes": ["LOINC:4548-4"], "unit": ["%"]}
CKD = {"type": "condition", "concept": "CKD", "codes": ["SNOMED:431855005"], "state": "ever"}

TEXTS = {
    "inc1": "HbA1c of 7.0% or higher in the last year",
    "exc1": "History of chronic kidney disease",
    "exc2": "Pregnant or breastfeeding",
    "new": "Participation in another interventional study within 30 days",
}
CACHE = {
    text_hash(TEXTS["inc1"]): {"status": "rule", "expr": HBA1C, "model": "m", "prompt_version": "p",
                               "catalogue_version": "c", "reason": "r", "missing_concepts": [], "fallback": False,
                               "opaque": []},
    text_hash(TEXTS["exc1"]): {"status": "rule", "expr": CKD, "model": "m", "prompt_version": "p",
                               "catalogue_version": "c", "reason": "r", "missing_concepts": [], "fallback": False,
                               "opaque": []},
    text_hash(TEXTS["exc2"]): {"status": "human", "model": "m", "prompt_version": "p", "catalogue_version": "c",
                               "reason": "r", "missing_concepts": [], "fallback": False, "opaque": []},
}


def eligibility(inc: list[str], exc: list[str]) -> str:
    return ("Inclusion Criteria:\n\n" + "\n".join(f"* {t}" for t in inc)
            + "\n\nExclusion Criteria:\n\n" + "\n".join(f"* {t}" for t in exc))


def study(nct: str = "NCT00000001", *, inc=None, exc=None, status="RECRUITING", stype="INTERVENTIONAL",
          conditions=("Type 2 Diabetes",), min_age="18 Years", max_age="75 Years", sex="ALL") -> dict:
    """A trial record as ``ctm.trialupd.study.study_record`` gives it."""
    from ctm.trialupd.study import age_years

    inc = [TEXTS["inc1"]] if inc is None else inc
    exc = [TEXTS["exc1"], TEXTS["exc2"]] if exc is None else exc
    return {"nct_id": nct, "brief_title": f"Trial {nct}", "overall_status": status, "study_type": stype,
            "conditions": list(conditions), "condition_mesh_terms": [], "sex": sex, "min_age_raw": min_age,
            "max_age_raw": max_age, "min_age_years": age_years(min_age), "max_age_years": age_years(max_age),
            "eligibility_text": eligibility(inc, exc), "last_update_post_date": "2026-11-25"}


def message(rec: dict, source: str = "ctgov:2026-11-25", op: str = "upsert") -> dict:
    from ctm.trialupd.study import update_message

    return update_message(rec, source, op)


def base_records() -> tuple[list[dict], list[dict]]:
    """The base rule set: NCT00000001 as converted from ``study()``."""
    from ctm.trials.split import split_study
    from ctm.trialupd.resolve import POLARITY_ORDER, assemble_record

    s = study()
    rows = sorted(split_study(s["nct_id"], s["eligibility_text"]),
                  key=lambda r: (POLARITY_ORDER[r["polarity"]], r["seq"]))
    crits = [assemble_record(r, CACHE[r["text_hash"]]) for r in rows]
    trial = {"nct_id": "NCT00000001", "title": "Trial NCT00000001", "conditions": ["Type 2 Diabetes"],
             "disease": "type2_diabetes", "diseases": ["type2_diabetes"], "min_age_years": 18.0,
             "max_age_years": 75.0, "sex": "ALL"}
    return crits, [trial]


@pytest.fixture
def resolver() -> Resolver:
    crits, trials = base_records()
    return Resolver(crits, trials, ConversionCache(CACHE), CODE_SETS)


def _ev(pid, i, kind, ts, system=None, code=None, value=None, unit=None):
    return {"event_id": f"{pid}-{i}", "patient_id": pid, "ts": ts, "kind": kind, "system": system, "code": code,
            "display": code, "value_num": value, "value_text": None, "unit": unit, "encounter_id": None}


def patient_data() -> list[tuple[dict, list[dict]]]:
    """(record, events): diabetic with high HbA1c, diabetic with CKD, diabetic too old, hypertensive only,
    diabetic who died, diabetic without labs, and one event after the snapshot time."""
    out = []

    def add(pid, birth, sex, events, death=None):
        out.append(({"patient_id": pid, "birth_date": birth, "death_date": death, "sex": sex, "cohort": "base"},
                    [_ev(pid, i, *e) for i, e in enumerate(events)]))

    add("p1", "1970-01-01", "F", [("condition_onset", "2015-03-01T00:00:00Z", "SNOMED", "44054006"),
                                  ("observation", "2026-06-01T00:00:00Z", "LOINC", "4548-4", 8.1, "%")])
    add("p2", "1965-05-05", "M", [("condition_onset", "2012-03-01T00:00:00Z", "SNOMED", "44054006"),
                                  ("condition_onset", "2020-03-01T00:00:00Z", "SNOMED", "431855005"),
                                  ("observation", "2026-02-01T00:00:00Z", "LOINC", "4548-4", 7.5, "%")])
    add("p3", "1940-01-01", "M", [("condition_onset", "2010-01-01T00:00:00Z", "SNOMED", "44054006")])
    add("p4", "1980-01-01", "F", [("condition_onset", "2018-01-01T00:00:00Z", "SNOMED", "38341003")])
    add("p5", "1960-01-01", "F", [("condition_onset", "2011-01-01T00:00:00Z", "SNOMED", "44054006"),
                                  ("death", "2024-01-01T00:00:00Z")], death="2024-01-01")
    add("p6", "1990-07-07", "M", [("condition_onset", "2021-01-01T00:00:00Z", "SNOMED", "44054006"),
                                  ("observation", "2026-12-01T00:00:00Z", "LOINC", "4548-4", 9.0, "%")])
    return out


@pytest.fixture
def states() -> list[PatientState]:
    from ctm.trialupd.match import build_state

    return [build_state(rec, evs, AS_OF) for rec, evs in patient_data()]
