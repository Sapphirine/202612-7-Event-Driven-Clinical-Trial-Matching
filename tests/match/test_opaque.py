"""opaque atoms in evaluation: three-valued tables, evidence, timers, trial-level counting."""

from __future__ import annotations

import itertools

import pytest

from ctm.match import (
    INELIGIBLE,
    MET,
    NOT_MET,
    POSSIBLE,
    UNKNOWN,
    IncrementalEngine,
    evaluate,
    is_opaque_unknown,
    trial_status,
)
from ctm.rules import parse_criteria, parse_expr
from ctm.state import PatientState

ST = PatientState({"patient_id": "p1", "sex": "F", "birth_date": "1960-01-01"})
LEAF = {MET: {"type": "sex", "value": "F"}, NOT_MET: {"type": "sex", "value": "M"}}
OPQ = {"type": "opaque", "concept": "Unlisted condition", "why": "data"}
AT = "2026-01-01T00:00:00Z"


def run(expr):
    return evaluate(parse_expr(expr), ST, AT)


@pytest.mark.parametrize("a,want", [(MET, MET), (NOT_MET, UNKNOWN)])
def test_or_with_opaque(a, want):
    """'any of A, opaque': met as soon as A is met, otherwise unknown (never wrongly not met)."""
    r = run({"type": "or", "items": [LEAF[a], OPQ]})
    assert r.status == want
    assert is_opaque_unknown(r) == (want == UNKNOWN)


@pytest.mark.parametrize("a,want", [(MET, UNKNOWN), (NOT_MET, NOT_MET)])
def test_and_with_opaque(a, want):
    """'A and opaque': not met as soon as A is not met, otherwise unknown (never wrongly met)."""
    assert run({"type": "and", "items": [LEAF[a], OPQ]}).status == want


@pytest.mark.parametrize("a,b", list(itertools.product([MET, NOT_MET], repeat=2)))
def test_three_items(a, b):
    o = run({"type": "or", "items": [LEAF[a], LEAF[b], OPQ]}).status
    n = run({"type": "and", "items": [LEAF[a], LEAF[b], OPQ]}).status
    assert o == (MET if MET in (a, b) else UNKNOWN)
    assert n == (NOT_MET if NOT_MET in (a, b) else UNKNOWN)


def test_not_opaque_and_evidence():
    r = run({"type": "and", "items": [LEAF[MET], {"type": "not", "item": {**OPQ, "why": "human"}}]})
    assert r.status == UNKNOWN
    e = [x for x in r.evidence if x["atom"] == "opaque"][0]
    assert e == {"atom": "opaque", "status": UNKNOWN, "concept": "Unlisted condition", "why": "human",
                 "reason": "cannot be checked (human)"}
    assert r.next_change_at is None


def test_opaque_evidence_survives_trimming():
    labs = [{"type": "lab", "concept": f"L{i}", "codes": [f"LOINC:{i}"], "min": 1, "unit": "u"} for i in range(8)]
    r = run({"type": "and", "items": labs + [OPQ]})  # 8 missing labs + 1 opaque -> 9 unknown evidence lines
    assert r.status == UNKNOWN and len(r.evidence) == 6 and r.evidence[0]["atom"] == "opaque"
    assert not is_opaque_unknown(run({"type": "and", "items": labs}))


def test_opaque_does_not_hide_timers(f):
    st = f.state(f.obs("2026-01-01T00:00:00Z", 8.0), birth_date="1960-01-01")
    lab = {"type": "lab", "concept": "HbA1c", "codes": ["LOINC:4548-4"], "min": 7, "unit": "%", "lookback_days": 30}
    r = evaluate(parse_expr({"type": "or", "items": [lab, OPQ]}), st, AT)
    assert r.status == MET and r.next_change_at is not None  # becomes unknown when the result ages out
    assert evaluate(parse_expr({"type": "or", "items": [lab, OPQ]}), st, r.next_change_at).status == UNKNOWN


RULES = [
    {"criterion_id": "NCT00000001:inc:1", "text": "Women", "status": "rule", "expr": {"type": "sex", "value": "F"}},
    {"criterion_id": "NCT00000001:exc:1", "text": "eGFR < 30, or cirrhosis", "status": "rule",
     "expr": {"type": "or", "items": [
         {"type": "lab", "concept": "eGFR", "codes": ["LOINC:33914-3"], "max": 30, "max_exclusive": True,
          "unit": "mL/min"}, OPQ]}},
    {"criterion_id": "NCT00000001:exc:2", "text": "HbA1c > 10", "status": "rule",
     "expr": {"type": "lab", "concept": "HbA1c", "codes": ["LOINC:4548-4"], "min": 10, "min_exclusive": True,
              "unit": "%"}},
]


def test_trial_counts_opaque_unknown_separately(f):
    crits = parse_criteria(RULES)
    e = IncrementalEngine(crits)
    e.add_patient(f.patient(sex="F"), as_of=AT)
    ts = e.trial_status("p1", "NCT00000001")
    # exc:1 unknown because of the opaque part AND the missing eGFR; exc:2 unknown only because HbA1c is missing
    assert (ts.status, ts.pending, ts.opaque_pending) == (POSSIBLE, 2, 1)
    assert ts.to_dict()["opaque_pending"] == 1
    e.process(f.obs("2026-02-01T00:00:00Z", 45, unit="mL/min", code="33914-3"))
    ts = e.trial_status("p1", "NCT00000001")
    assert (ts.pending, ts.opaque_pending) == (2, 1)  # eGFR fine, cirrhosis still unchecked
    e.process(f.obs("2026-03-01T00:00:00Z", 25, unit="mL/min", code="33914-3"))
    ts = e.trial_status("p1", "NCT00000001")
    assert ts.status == INELIGIBLE and ts.opaque_pending == 0  # partial exclusion still rules out
    blob = e.export_patient("p1")
    e2 = IncrementalEngine(crits)
    e2.clock = e.clock
    e2.import_patient(blob)
    assert e2.trial_status("p1", "NCT00000001") == ts


def test_trial_status_without_results_still_works():
    crits = parse_criteria(RULES)
    ts = trial_status([(crits[0], MET), (crits[1], UNKNOWN)])
    assert (ts.pending, ts.opaque_pending) == (1, 0)
