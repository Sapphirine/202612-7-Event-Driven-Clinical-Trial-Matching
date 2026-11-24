"""The opaque atom (v1.1): parsing, validation, canonical form, the partial-rule helper."""

from __future__ import annotations

import json

import pytest

from ctm.rules import (
    Opaque,
    RuleError,
    canonical_json,
    has_opaque,
    load_schema,
    opaque_parts,
    parse_criterion,
    parse_expr,
    validate_criterion,
)

LAB = {"type": "lab", "concept": "eGFR", "codes": ["LOINC:33914-3"], "max": 30, "unit": "mL/min"}
OPQ = {"type": "opaque", "concept": "Liver cirrhosis (Child-Pugh B/C)", "why": "data"}


def rec(expr, **kw):
    return {"criterion_id": "NCT01234567:exc:1", "text": "x", "status": "rule", "expr": expr, **kw}


def test_parse_and_derived_fields():
    c = parse_criterion(rec({"type": "or", "items": [LAB, OPQ]}))
    assert c.expr.items[1] == Opaque("Liver cirrhosis (Child-Pugh B/C)", "data")
    assert c.depends_on == ("lab:LOINC:33914-3",)  # opaque adds no keys
    assert c.time_sensitive is False
    assert opaque_parts(c) == [("Liver cirrhosis (Child-Pugh B/C)", "data")] and has_opaque(c)
    plain = parse_criterion(rec(LAB))
    assert opaque_parts(plain) == [] and not has_opaque(plain)
    assert opaque_parts(parse_criterion({"criterion_id": "NCT01234567:exc:2", "text": "t", "status": "text"})) == []
    deep = parse_expr({"type": "and", "items": [LAB, {"type": "not", "item": {**OPQ, "why": "human"}},
                                                {"type": "or", "items": [LAB, {**OPQ, "concept": "x", "why": "text"}]}]})
    assert [w for _, w in opaque_parts(deep)] == ["human", "text"]


def test_canonical_roundtrip():
    c = parse_criterion(rec({"type": "and", "items": [{**OPQ, "concept": "  Investigator judgement  ", "why": "human"}, LAB]}))
    d = json.loads(canonical_json(c))
    assert {"type": "opaque", "concept": "Investigator judgement", "why": "human"} in d["expr"]["items"]
    assert canonical_json(parse_criterion(d)) == canonical_json(c)


@pytest.mark.parametrize("expr,fragment", [
    (OPQ, "only 'opaque' parts"),
    ({"type": "or", "items": [OPQ, {**OPQ, "concept": "y"}]}, "only 'opaque' parts"),
    ({"type": "not", "item": OPQ}, "status 'text', 'unobservable' or 'human'"),
    ({"type": "and", "items": [LAB, {"type": "opaque", "why": "data"}]}, "concept"),
    ({"type": "and", "items": [LAB, {"type": "opaque", "concept": " ", "why": "data"}]}, "concept"),
    ({"type": "and", "items": [LAB, {"type": "opaque", "concept": "x"}]}, "why"),
    ({"type": "and", "items": [LAB, {"type": "opaque", "concept": "x", "why": "unknown"}]}, "must be one of"),
    ({"type": "and", "items": [LAB, {**OPQ, "codes": ["SNOMED:1"]}]}, "unknown field"),
    ({"type": "and", "items": [LAB, {**OPQ, "reason": "not in data"}]}, "unknown field"),
])
def test_rejections(expr, fragment):
    errors = validate_criterion(rec(expr))
    assert any(fragment in e for e in errors), errors
    with pytest.raises(RuleError):
        parse_expr(expr)


def test_schema_has_opaque():
    s = load_schema()
    assert s["$defs"]["opaque"]["properties"]["why"]["enum"] == ["data", "human", "text"]
    assert {"$ref": "#/$defs/opaque"} in s["$defs"]["node"]["oneOf"]
