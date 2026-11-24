"""Validator, parser and canonical serialisation of rule format v1."""

from __future__ import annotations

import json

import pytest

from ctm.rules import (
    Age,
    And,
    Condition,
    Lab,
    Medication,
    Not,
    Or,
    Procedure,
    RuleError,
    Sex,
    canonical_json,
    criterion_to_dict,
    load_schema,
    parse_criteria,
    parse_criterion,
    parse_expr,
    validate_criterion,
)
from ctm.rules.validate import CRITERION_FIELDS, NODE_FIELDS

HBA1C = {"type": "lab", "concept": "HbA1c", "codes": ["LOINC:4548-4"],
         "min": 7, "max": 10, "unit": "%", "lookback_days": 180}


def rec(expr=None, **kw):
    d = {"criterion_id": "NCT01234567:inc:1", "text": "x", "status": "rule"}
    if expr is not None:
        d["expr"] = expr
    d.update(kw)
    return d


# ---------------------------------------------------------------- valid input

def test_parse_every_atom():
    expr = {"type": "and", "items": [
        {"type": "age", "min": 18, "max": 75},
        {"type": "sex", "value": "F"},
        {"type": "condition", "concept": "T2D", "codes": ["SNOMED:44054006"], "state": "active",
         "min_duration_days": 180},
        {"type": "condition", "concept": "MI", "codes": ["SNOMED:22298006"], "state": "ever", "lookback_days": 180},
        {"type": "condition", "concept": "T2D", "codes": ["SNOMED:44054006"], "state": "onset", "lookback_days": 365},
        {"type": "medication", "concept": "Metformin", "codes": ["RXNORM:860975"], "state": "current",
         "min_duration_days": 90},
        {"type": "medication", "concept": "Insulin", "codes": ["RXNORM:106892"], "state": "ever", "lookback_days": 90},
        {"type": "medication", "concept": "Insulin", "codes": ["RXNORM:106892"], "state": "started", "lookback_days": 30},
        {"type": "procedure", "concept": "Dialysis", "codes": ["SNOMED:265764009"], "lookback_days": 30},
        HBA1C,
        {"type": "lab", "concept": "eGFR", "codes": ["LOINC:33914-3"], "select": "min", "min": 30,
         "unit": ["mL/min/{1.73_m2}", "mL/min"], "lookback_days": 365},
        {"type": "lab", "concept": "Smoking", "codes": ["LOINC:72166-2"], "text_in": ["Never smoked tobacco (finding)"]},
        {"type": "lab", "concept": "BMI measured", "codes": ["LOINC:39156-5"], "select": "any", "lookback_days": 365},
        {"type": "not", "item": {"type": "or", "items": [{"type": "sex", "value": "M"}]}},
    ]}
    c = parse_criterion(rec(expr))
    assert isinstance(c.expr, And) and len(c.expr.items) == 14
    kinds = [type(n) for n in c.expr.items]
    assert kinds[:3] == [Age, Sex, Condition]
    assert Medication in kinds and Procedure in kinds and Lab in kinds and Not in kinds
    assert isinstance(c.expr.items[-1].item, Or)
    assert c.nct_id == "NCT01234567" and c.polarity == "inclusion"
    assert c.time_sensitive is True
    assert "demo:age" in c.depends_on and "demo:sex" in c.depends_on
    assert "lab:LOINC:4548-4" in c.depends_on and "med:RXNORM:106892" in c.depends_on
    assert "proc:SNOMED:265764009" in c.depends_on and "cond:SNOMED:22298006" in c.depends_on


def test_defaults_and_normalisation():
    c = parse_criterion(rec({"type": "condition", "concept": " T2D ", "codes": ["snomed-ct:44054006", "SNOMED:44054006",
                                                                               "SNOMED:90781000119102"]}))
    assert c.expr == Condition("T2D", ("SNOMED:44054006", "SNOMED:90781000119102"), "active", None, None)
    m = parse_criterion(rec({"type": "medication", "concept": "x", "codes": "RxNorm:106892"})).expr
    assert m.state == "current" and m.codes == ("RXNORM:106892",)
    lab = parse_criterion(rec({"type": "lab", "concept": "a", "codes": ["LOINC:1"], "min": 1.0, "unit": "%"})).expr
    assert lab.select == "latest" and lab.unit == ("%",) and lab.min == 1.0
    s = parse_criterion(rec({"type": "sex", "value": "female"})).expr
    assert s == Sex("F")
    d = parse_criterion(rec({"type": "procedure", "concept": "p", "codes": ["CDT:D0120"], "lookback_days": 30.0})).expr
    assert d.lookback_days == 30 and isinstance(d.lookback_days, int)


def test_polarity_and_nct_derived_from_id():
    c = parse_criterion({"criterion_id": "NCT00000002:exc:4", "text": "t", "status": "unobservable"})
    assert c.polarity == "exclusion" and c.nct_id == "NCT00000002"
    assert c.depends_on == () and c.time_sensitive is False and c.expr is None
    u = parse_criterion({"criterion_id": "NCT00000002:unk:1", "text": "t", "status": "not_patient"})
    assert u.polarity == "unknown"


def test_depends_on_and_time_sensitive_are_derived_not_trusted():
    c = parse_criterion(rec({"type": "sex", "value": "M"}, depends_on=["lab:LOINC:9999-9"], time_sensitive=True))
    assert c.depends_on == ("demo:sex",)
    assert c.time_sensitive is False


@pytest.mark.parametrize("expr,ts", [
    ({"type": "sex", "value": "M"}, False),
    ({"type": "age", "min": 18}, True),
    ({"type": "condition", "concept": "c", "codes": ["SNOMED:1"]}, False),
    ({"type": "condition", "concept": "c", "codes": ["SNOMED:1"], "state": "ever"}, False),
    ({"type": "condition", "concept": "c", "codes": ["SNOMED:1"], "state": "ever", "lookback_days": 5}, True),
    ({"type": "condition", "concept": "c", "codes": ["SNOMED:1"], "min_duration_days": 5}, True),
    ({"type": "medication", "concept": "c", "codes": ["RXNORM:1"]}, False),
    ({"type": "procedure", "concept": "c", "codes": ["SNOMED:1"]}, False),
    ({"type": "procedure", "concept": "c", "codes": ["SNOMED:1"], "lookback_days": 9}, True),
    ({"type": "lab", "concept": "c", "codes": ["LOINC:1"]}, False),
    ({"type": "lab", "concept": "c", "codes": ["LOINC:1"], "lookback_days": 9}, True),
    ({"type": "not", "item": {"type": "age", "max": 65}}, True),
])
def test_time_sensitive_derivation(expr, ts):
    assert parse_criterion(rec(expr)).time_sensitive is ts


def test_text_criterion_key_patterns():
    c = parse_criterion({"criterion_id": "NCT00000001:exc:2", "text": "no serious illness", "status": "text",
                         "text_depends_on": ["cond:*", "med:*", "lab:snomed-ct:*", "lab:LOINC:4548-4", "demo:age"]})
    assert c.depends_on == ("cond:*", "demo:age", "lab:LOINC:4548-4", "lab:SNOMED:*", "med:*")
    d = parse_criterion({"criterion_id": "NCT00000001:exc:3", "text": "t", "status": "text"})
    assert d.depends_on == ("*",)


# ---------------------------------------------------------------- rejections

BAD = [
    # (record, expected message fragment)
    ("not a dict", "must be a JSON object"),
    (rec({"type": "sex", "value": "M"}, criterion_id="NCT123:inc:1"), "criterion_id"),
    (rec({"type": "sex", "value": "M"}, criterion_id="NCT01234567:foo:1"), "criterion_id"),
    (rec({"type": "sex", "value": "M"}, polarity="exclusion"), "does not match"),
    (rec({"type": "sex", "value": "M"}, nct_id="NCT99999999"), "does not match"),
    (rec({"type": "sex", "value": "M"}, polarity="maybe"), "polarity"),
    (rec({"type": "sex", "value": "M"}, status="rules"), "status"),
    (rec(None), "expr: required"),
    (rec({"type": "sex", "value": "M"}, status="text"), "only allowed when status is 'rule'"),
    (rec({"type": "sex", "value": "M"}, text_depends_on=["*"]), "only allowed when status is 'text'"),
    ({"criterion_id": "NCT01234567:inc:1", "text": "t", "status": "text", "text_depends_on": ["labs:*"]}, "bad key pattern"),
    ({"criterion_id": "NCT01234567:inc:1", "text": "t", "status": "text", "text_depends_on": []}, "non-empty"),
    (rec({"type": "sex", "value": "M"}, extra_field=1), "unknown top-level field"),
    ({"criterion_id": "NCT01234567:inc:1", "status": "unobservable"}, "text: required"),
    (rec({"type": "sex", "value": "M"}, meta="x"), "meta"),
    (rec([]), "must be an object"),
    (rec({"type": "lab_value"}), "expr.type"),
    (rec({"kind": "lab"}), "expr.type"),
    (rec({"type": "and", "items": []}), "non-empty list"),
    (rec({"type": "and", "items": {"type": "sex", "value": "M"}}), "non-empty list"),
    (rec({"type": "not"}), "expr.item"),
    (rec({"type": "age"}), "needs 'min' and/or 'max'"),
    (rec({"type": "age", "min": 70, "max": 18}), "greater than"),
    (rec({"type": "age", "min": 17.5}), "whole number"),
    (rec({"type": "age", "min": -1}), "between"),
    (rec({"type": "age", "min": True}), "whole number"),
    (rec({"type": "sex", "value": "X"}), "'M' or 'F'"),
    (rec({"type": "condition", "codes": ["SNOMED:1"]}), "concept"),
    (rec({"type": "condition", "concept": "c"}), "codes"),
    (rec({"type": "condition", "concept": "c", "codes": []}), "codes"),
    (rec({"type": "condition", "concept": "c", "codes": ["44054006"]}), "'SYSTEM:code'"),
    (rec({"type": "condition", "concept": "c", "codes": ["SNOMED:"]}), "bad code"),
    (rec({"type": "condition", "concept": "c", "codes": ["SNOMED:4405 4006"]}), "bad code"),
    (rec({"type": "condition", "concept": "c", "codes": ["9X:1"]}), "bad code system"),
    (rec({"type": "condition", "concept": "c", "codes": ["SNOMED:1"], "state": "current"}), "conditions use"),
    (rec({"type": "condition", "concept": "c", "codes": ["SNOMED:1"], "state": "recent"}), "must be one of"),
    (rec({"type": "condition", "concept": "c", "codes": ["SNOMED:1"], "lookback_days": 30}), "does not apply"),
    (rec({"type": "condition", "concept": "c", "codes": ["SNOMED:1"], "state": "onset"}), "needs 'lookback_days'"),
    (rec({"type": "condition", "concept": "c", "codes": ["SNOMED:1"], "state": "ever", "min_duration_days": 3}), "only applies"),
    (rec({"type": "condition", "concept": "c", "codes": ["SNOMED:1"], "lookback_day": 30}), "unknown field"),
    (rec({"type": "condition", "concept": "c", "codes": ["SNOMED:1"], "state": "ever", "lookback_days": 0}), "between"),
    (rec({"type": "condition", "concept": "c", "codes": ["SNOMED:1"], "state": "ever", "lookback_days": "180"}), "whole number"),
    (rec({"type": "medication", "concept": "c", "codes": ["RXNORM:1"], "state": "active"}), "medications use"),
    (rec({"type": "medication", "concept": "c", "codes": ["RXNORM:1"], "state": "started"}), "needs 'lookback_days'"),
    (rec({"type": "procedure", "concept": "c", "codes": ["SNOMED:1"], "state": "ever"}), "unknown field"),
    (rec({"type": "lab", "concept": "c", "codes": ["LOINC:1"], "min": 5}), "unit"),
    (rec({"type": "lab", "concept": "c", "codes": ["LOINC:1"], "min": 5, "max": 1, "unit": "%"}), "greater than"),
    (rec({"type": "lab", "concept": "c", "codes": ["LOINC:1"], "min": "5", "unit": "%"}), "must be a number"),
    (rec({"type": "lab", "concept": "c", "codes": ["LOINC:1"], "min": float("nan"), "unit": "%"}), "must be a number"),
    (rec({"type": "lab", "concept": "c", "codes": ["LOINC:1"], "unit": "%"}), "only meaningful"),
    (rec({"type": "lab", "concept": "c", "codes": ["LOINC:1"], "min": 1, "unit": ""}), "unit"),
    (rec({"type": "lab", "concept": "c", "codes": ["LOINC:1"], "min": 1, "unit": "%", "text_in": ["a"]}), "not both"),
    (rec({"type": "lab", "concept": "c", "codes": ["LOINC:1"], "select": "max"}), "needs numeric"),
    (rec({"type": "lab", "concept": "c", "codes": ["LOINC:1"], "select": "median", "min": 1, "unit": "%"}), "must be one of"),
    (rec({"type": "lab", "concept": "c", "codes": ["LOINC:1"], "text_in": []}), "non-empty list of strings"),
    (rec({"type": "lab", "concept": "c", "codes": ["LOINC:1"], "value": 5}), "unknown field"),
]


@pytest.mark.parametrize("record,fragment", BAD, ids=[f"bad{i}" for i in range(len(BAD))])
def test_rejections(record, fragment):
    errors = validate_criterion(record)
    assert errors, "expected the record to be rejected"
    assert any(fragment in e for e in errors), errors
    with pytest.raises(RuleError):
        parse_criterion(record)


def test_all_errors_reported_with_paths():
    bad = rec({"type": "and", "items": [
        {"type": "age", "min": 80, "max": 20},
        {"type": "lab", "concept": "", "codes": ["LOINC:1"], "min": 1},
        {"type": "medication", "concept": "m", "codes": ["RXNORM:1"], "state": "x"},
    ]})
    errors = validate_criterion(bad)
    assert len(errors) >= 4
    assert any(e.startswith("expr.items[0]") for e in errors)
    assert any(e.startswith("expr.items[1].concept") for e in errors)
    assert any(e.startswith("expr.items[1].unit") for e in errors)
    assert any(e.startswith("expr.items[2].state") for e in errors)


def test_depth_and_size_limits():
    node = {"type": "sex", "value": "M"}
    for _ in range(9):
        node = {"type": "not", "item": node}
    assert any("nested too deeply" in e for e in validate_criterion(rec(node)))
    wide = {"type": "or", "items": [{"type": "sex", "value": "M"}] * 70}
    assert any("too large" in e for e in validate_criterion(rec(wide)))


def test_parse_expr_and_parse_criteria():
    assert parse_expr({"type": "age", "min": 18}) == Age(18, None)
    with pytest.raises(RuleError) as ei:
        parse_expr({"type": "age"})
    assert "needs" in str(ei.value)
    good = [rec({"type": "sex", "value": "M"}), rec({"type": "sex", "value": "F"}, criterion_id="NCT01234567:exc:1")]
    assert len(parse_criteria(good)) == 2
    with pytest.raises(RuleError, match="duplicate"):
        parse_criteria([good[0], good[0]])
    with pytest.raises(RuleError, match=r"\[NCT01234567:inc:9\]"):
        parse_criteria([rec({"type": "age"}, criterion_id="NCT01234567:inc:9")])


# ---------------------------------------------------------------- canonical form

def test_canonical_is_stable_and_order_insensitive():
    a = rec({"type": "and", "items": [HBA1C, {"type": "sex", "value": "F"}]})
    b = rec({"type": "and", "items": [{"type": "sex", "value": "female"},
                                      dict(reversed(list(HBA1C.items())))]})
    ca, cb = canonical_json(parse_criterion(a)), canonical_json(parse_criterion(b))
    assert ca == cb
    assert " " not in ca.replace("x\"", "")  # compact separators


def test_canonical_roundtrip():
    c = parse_criterion(rec({"type": "or", "items": [
        HBA1C,
        {"type": "condition", "concept": "T2D", "codes": ["SNOMED:90781000119102", "SNOMED:44054006"]},
        {"type": "not", "item": {"type": "medication", "concept": "Insulin", "codes": ["RXNORM:106892"],
                                 "state": "ever", "lookback_days": 90}},
    ]}, meta={"model": "test"}))
    d = criterion_to_dict(c)
    assert d["depends_on"] == list(c.depends_on) and d["time_sensitive"] is True
    again = parse_criterion(json.loads(canonical_json(c)))
    assert canonical_json(again) == canonical_json(c)
    assert again.expr == c.expr
    lab = [i for i in d["expr"]["items"] if i["type"] == "lab"][0]
    assert lab == {"type": "lab", "concept": "HbA1c", "codes": ["LOINC:4548-4"], "select": "latest",
                   "lookback_days": 180, "min": 7, "max": 10, "unit": ["%"]}
    assert "depends_on" not in criterion_to_dict(c, include_derived=False)


# ---------------------------------------------------------------- schema

def test_schema_matches_validator():
    schema = load_schema()
    assert schema["$schema"].startswith("https://json-schema.org/draft/2020-12")
    node_refs = {r["$ref"].split("/")[-1] for r in schema["$defs"]["node"]["oneOf"]}
    assert node_refs == set(NODE_FIELDS)
    for t, fields in NODE_FIELDS.items():
        props = set(schema["$defs"][t]["properties"]) - {"type"}
        assert props == set(fields), t
        assert schema["$defs"][t]["additionalProperties"] is False
    assert set(schema["properties"]) - {"depends_on", "time_sensitive"} == set(CRITERION_FIELDS)
    assert schema["$defs"]["condition"]["properties"]["state"]["enum"] == ["active", "ever", "onset"]
    assert schema["$defs"]["medication"]["properties"]["state"]["enum"] == ["current", "ever", "started"]
    assert schema["$defs"]["lab"]["properties"]["select"]["enum"] == ["latest", "any", "min", "max"]
