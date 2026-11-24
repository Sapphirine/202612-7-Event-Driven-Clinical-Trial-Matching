"""Three-valued (Kleene) logic tables for and / or / not, and evidence selection."""

from __future__ import annotations

import itertools

import pytest

from ctm.match import MET, NOT_MET, UNKNOWN, evaluate
from ctm.rules import parse_expr
from ctm.state import PatientState

# Atoms with a fixed status for the test patient (sex F, no birth date known).
LEAF = {
    MET: {"type": "sex", "value": "F"},
    NOT_MET: {"type": "sex", "value": "M"},
    UNKNOWN: {"type": "age", "min": 18},
}
ST = PatientState({"patient_id": "p1", "sex": "F"})
V = (MET, NOT_MET, UNKNOWN)


def kleene_and(a, b):
    if NOT_MET in (a, b):
        return NOT_MET
    if UNKNOWN in (a, b):
        return UNKNOWN
    return MET


def kleene_or(a, b):
    if MET in (a, b):
        return MET
    if UNKNOWN in (a, b):
        return UNKNOWN
    return NOT_MET


def run(expr):
    return evaluate(parse_expr(expr), ST, "2026-01-01T00:00:00Z")


@pytest.mark.parametrize("a,b", list(itertools.product(V, V)))
def test_and_table(a, b):
    assert run({"type": "and", "items": [LEAF[a], LEAF[b]]}).status == kleene_and(a, b)


@pytest.mark.parametrize("a,b", list(itertools.product(V, V)))
def test_or_table(a, b):
    assert run({"type": "or", "items": [LEAF[a], LEAF[b]]}).status == kleene_or(a, b)


@pytest.mark.parametrize("a,want", [(MET, NOT_MET), (NOT_MET, MET), (UNKNOWN, UNKNOWN)])
def test_not_table(a, want):
    assert run({"type": "not", "item": LEAF[a]}).status == want


@pytest.mark.parametrize("vals", list(itertools.product(V, repeat=3)))
def test_three_way_and_or_and_de_morgan(vals):
    items = [LEAF[v] for v in vals]
    want_and = kleene_and(kleene_and(vals[0], vals[1]), vals[2])
    want_or = kleene_or(kleene_or(vals[0], vals[1]), vals[2])
    assert run({"type": "and", "items": items}).status == want_and
    assert run({"type": "or", "items": items}).status == want_or
    # not(and(x...)) == or(not x...)
    neg = [{"type": "not", "item": i} for i in items]
    assert run({"type": "not", "item": {"type": "and", "items": items}}).status == \
        run({"type": "or", "items": neg}).status


def test_single_item_and_or():
    for v in V:
        assert run({"type": "and", "items": [LEAF[v]]}).status == v
        assert run({"type": "or", "items": [LEAF[v]]}).status == v


def test_evidence_comes_from_deciding_children():
    r = run({"type": "and", "items": [LEAF[MET], LEAF[NOT_MET], LEAF[UNKNOWN]]})
    assert r.status == NOT_MET and [e["status"] for e in r.evidence] == [NOT_MET]
    r = run({"type": "and", "items": [LEAF[MET], LEAF[UNKNOWN]]})
    assert [e["status"] for e in r.evidence] == [UNKNOWN]
    r = run({"type": "or", "items": [LEAF[NOT_MET], LEAF[MET]]})
    assert [e["status"] for e in r.evidence] == [MET]
    r = run({"type": "and", "items": [LEAF[MET]] * 10})
    assert len(r.evidence) <= 6  # trimmed
