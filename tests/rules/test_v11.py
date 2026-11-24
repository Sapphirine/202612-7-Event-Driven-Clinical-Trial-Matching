"""Rule format v1.1: new fields, new atoms, the human status, warnings, compatibility."""

from __future__ import annotations

import json

import pytest

from ctm.rules import (
    FORMAT_VERSION,
    Age,
    Encounter,
    Ethnicity,
    Lab,
    Procedure,
    Race,
    RuleError,
    canonical_json,
    check_criterion,
    criterion_warnings,
    load_schema,
    parse_criteria,
    parse_criterion,
    validate_criterion,
)
from ctm.rules.validate import NEW_IN_V11, NODE_FIELDS


def rec(expr=None, **kw):
    d = {"criterion_id": "NCT01234567:inc:1", "text": "x", "status": "rule"}
    if expr is not None:
        d["expr"] = expr
    d.update(kw)
    return d


def test_format_version():
    assert FORMAT_VERSION == "1.1"
    assert parse_criterion(rec({"type": "sex", "value": "M"}, format_version="1.1"))
    assert parse_criterion(rec({"type": "sex", "value": "M"}, format_version="1"))
    assert validate_criterion(rec({"type": "sex", "value": "M"}, format_version="2"))


def test_lab_exclusive_bounds():
    c = parse_criterion(rec({"type": "lab", "concept": "eGFR", "codes": ["LOINC:33914-3"], "min": 15,
                             "min_exclusive": True, "max": 60, "max_exclusive": True, "unit": "mL/min"}))
    assert c.expr.min_exclusive and c.expr.max_exclusive
    d = json.loads(canonical_json(c.expr))
    assert d["min_exclusive"] is True and d["max_exclusive"] is True
    # false is the default and is dropped from the canonical form
    f = parse_criterion(rec({"type": "lab", "concept": "a", "codes": ["LOINC:1"], "min": 1, "unit": "%",
                             "min_exclusive": False}))
    assert "min_exclusive" not in json.loads(canonical_json(f.expr))


def test_procedure_encounter_counts():
    p = parse_criterion(rec({"type": "procedure", "concept": "Dialysis", "codes": ["SNOMED:265764009"],
                             "lookback_days": 30, "first_before_days": 90})).expr
    assert p == Procedure("Dialysis", ("SNOMED:265764009",), 30, None, 90, None)
    e = parse_criterion(rec({"type": "encounter", "concept": "Hospital admission",
                             "codes": ["SNOMED:32485007"], "lookback_days": 365, "min_count": 2})).expr
    assert isinstance(e, Encounter) and e.min_count == 2
    c = parse_criterion(rec(e and {"type": "encounter", "concept": "x", "codes": ["SNOMED:1"]}))
    assert c.depends_on == ("enc:SNOMED:1",) and c.time_sensitive is False
    one = parse_criterion(rec({"type": "procedure", "concept": "p", "codes": ["SNOMED:1"], "min_count": 1})).expr
    assert one.min_count is None  # 1 is the default


def test_condition_medication_counts_and_first_before():
    c = parse_criterion(rec({"type": "condition", "concept": "COPD exacerbation", "codes": ["SNOMED:195951007"],
                             "state": "onset", "lookback_days": 365, "min_count": 2}))
    assert c.expr.min_count == 2 and c.time_sensitive
    f = parse_criterion(rec({"type": "condition", "concept": "T2D", "codes": ["SNOMED:44054006"],
                             "first_before_days": 365}))
    assert f.expr.first_before_days == 365 and f.time_sensitive
    m = parse_criterion(rec({"type": "medication", "concept": "steroid", "codes": ["RXNORM:1"],
                             "state": "started", "lookback_days": 365, "min_count": 2}))
    assert m.expr.min_count == 2


def test_lab_counts_and_if_missing():
    lab = parse_criterion(rec({"type": "lab", "concept": "HbA1c", "codes": ["LOINC:4548-4"], "select": "any",
                               "min": 7, "unit": "%", "lookback_days": 365, "min_count": 2,
                               "if_missing": "not_met"})).expr
    assert lab.min_count == 2 and lab.if_missing == "not_met"
    presence = parse_criterion(rec({"type": "lab", "concept": "x", "codes": ["LOINC:1"], "min_count": 3})).expr
    assert presence.min_count == 3


def test_age_months_race_ethnicity():
    a = parse_criterion(rec({"type": "age", "min": 6, "max": 23, "unit": "months"})).expr
    assert a == Age(6, 23, "months")
    assert json.loads(canonical_json(a)) == {"type": "age", "min": 6, "max": 23, "unit": "months"}
    assert json.loads(canonical_json(Age(18, None))) == {"type": "age", "min": 18}
    r = parse_criterion(rec({"type": "race", "values": ["Black or African American", "asian"]}))
    assert r.expr == Race(("asian", "black")) and r.depends_on == ("demo:race",) and not r.time_sensitive
    e = parse_criterion(rec({"type": "ethnicity", "values": ["Hispanic or Latino"]})).expr
    assert e == Ethnicity(("hispanic",))


def test_human_status():
    c = parse_criterion({"criterion_id": "NCT01234567:inc:2", "text": "Willing to comply", "status": "human"})
    assert c.status == "human" and c.depends_on == () and c.expr is None
    assert validate_criterion({"criterion_id": "NCT01234567:inc:2", "text": "t", "status": "human",
                               "text_depends_on": ["*"]})


BAD_V11 = [
    (rec({"type": "lab", "concept": "a", "codes": ["LOINC:1"], "min_exclusive": True}), "needs 'min'"),
    (rec({"type": "lab", "concept": "a", "codes": ["LOINC:1"], "max": 3, "unit": "%", "max_exclusive": "yes"}),
     "true or false"),
    (rec({"type": "lab", "concept": "a", "codes": ["LOINC:1"], "min": 3, "max": 3, "unit": "%",
          "max_exclusive": True}), "no value can pass"),
    (rec({"type": "lab", "concept": "a", "codes": ["LOINC:1"], "min": 3, "unit": "%", "min_count": 2}),
     "needs select 'any'"),
    (rec({"type": "lab", "concept": "a", "codes": ["LOINC:1"], "if_missing": "met"}), "if_missing"),
    (rec({"type": "procedure", "concept": "p", "codes": ["SNOMED:1"], "min_count": 0}), "between"),
    (rec({"type": "procedure", "concept": "p", "codes": ["SNOMED:1"], "min_count": 2.5}), "whole number"),
    (rec({"type": "encounter", "concept": "p", "codes": ["SNOMED:1"], "state": "ever"}), "unknown field"),
    (rec({"type": "encounter", "codes": ["SNOMED:1"]}), "concept"),
    (rec({"type": "condition", "concept": "c", "codes": ["SNOMED:1"], "min_count": 2}), "only applies to state 'onset'"),
    (rec({"type": "condition", "concept": "c", "codes": ["SNOMED:1"], "state": "onset", "lookback_days": 9,
          "first_before_days": 3}), "does not apply to state 'onset'"),
    (rec({"type": "medication", "concept": "c", "codes": ["RXNORM:1"], "state": "ever", "min_count": 2}),
     "only applies to state 'started'"),
    (rec({"type": "age", "min": 6, "unit": "weeks"}), "must be one of"),
    (rec({"type": "age", "min": 200}), "between"),
    (rec({"type": "race", "values": ["martian"]}), "must be one of"),
    (rec({"type": "race", "values": []}), "non-empty"),
    (rec({"type": "ethnicity", "values": ["white"]}), "must be one of"),
    (rec({"type": "race", "value": "black"}), "unknown field"),
]


@pytest.mark.parametrize("record,fragment", BAD_V11, ids=[f"bad{i}" for i in range(len(BAD_V11))])
def test_v11_rejections(record, fragment):
    errors = validate_criterion(record)
    assert any(fragment in e for e in errors), errors
    with pytest.raises(RuleError):
        parse_criterion(record)


def test_age_months_range_allows_large_values():
    assert parse_criterion(rec({"type": "age", "max": 1200, "unit": "months"}))


def test_warnings_channel():
    star = {"criterion_id": "NCT01234567:exc:1", "text": "t", "status": "text", "text_depends_on": ["*"]}
    default = {"criterion_id": "NCT01234567:exc:2", "text": "t", "status": "text"}
    family = {"criterion_id": "NCT01234567:exc:3", "text": "t", "status": "text",
              "text_depends_on": ["cond:*", "med:RXNORM:1"]}
    exact = {"criterion_id": "NCT01234567:exc:4", "text": "t", "status": "text",
             "text_depends_on": [f"cond:SNOMED:{i}" for i in range(400)]}
    assert criterion_warnings(star)[0].startswith("[text_star]")
    assert criterion_warnings(default)[0].startswith("[text_star_default]")
    assert criterion_warnings(family)[0].startswith("[text_family]")
    assert criterion_warnings(exact) == []
    assert criterion_warnings({"bad": 1}) == []
    w: list[str] = []
    parse_criterion(star, warnings=w)
    assert len(w) == 1
    w2: list[str] = []
    parse_criteria([star, default, exact], warnings=w2)
    codes = [x.split("]")[0] + "]" for x in w2]
    assert codes == ["[text_star]", "[text_star_default]"]
    assert "[NCT01234567:exc:2]" in w2[1]
    crit, errors, warns = check_criterion(default)
    assert crit is not None and errors == [] and warns
    assert len(parse_criterion(exact).depends_on) == 400


def test_v1_records_unchanged():
    """A v1 rule parses to the same canonical JSON as before v1.1 (string pinned)."""
    c = parse_criterion(rec({"type": "and", "items": [
        {"type": "age", "min": 18, "max": 75},
        {"type": "lab", "concept": "HbA1c", "codes": ["LOINC:4548-4"], "min": 7, "max": 10, "unit": "%",
         "lookback_days": 180},
        {"type": "procedure", "concept": "Dialysis", "codes": ["SNOMED:265764009"], "lookback_days": 30}]}))
    assert canonical_json(c, include_derived=False) == (
        '{"criterion_id":"NCT01234567:inc:1","expr":{"items":['
        '{"codes":["LOINC:4548-4"],"concept":"HbA1c","lookback_days":180,"max":10,"min":7,"select":"latest",'
        '"type":"lab","unit":["%"]},{"codes":["SNOMED:265764009"],"concept":"Dialysis","lookback_days":30,'
        '"type":"procedure"},{"max":75,"min":18,"type":"age"}],"type":"and"},"nct_id":"NCT01234567","polarity":"inclusion","status":"rule",'
        '"text":"x"}')
    assert c.expr.items[1] == Lab("HbA1c", ("LOINC:4548-4",), "latest", 180, 7.0, 10.0, ("%",))


def test_canonical_roundtrip_v11():
    c = parse_criterion(rec({"type": "or", "items": [
        {"type": "encounter", "concept": "ED visit", "codes": ["SNOMED:50849002"], "lookback_days": 365,
         "min_count": 2, "if_missing": "not_met"},
        {"type": "lab", "concept": "x", "codes": ["LOINC:1"], "select": "any", "min": 1, "min_exclusive": True,
         "unit": "u", "min_count": 2, "if_missing": "unknown"},
        {"type": "race", "values": ["black"]},
        {"type": "age", "max": 23, "unit": "months"},
        {"type": "procedure", "concept": "p", "codes": ["SNOMED:2"], "first_before_days": 90}]}))
    again = parse_criterion(json.loads(canonical_json(c)))
    assert canonical_json(again) == canonical_json(c)


def test_schema_lists_v11_fields():
    schema = load_schema()
    assert "v1.1" in schema["$id"]
    assert "human" in schema["properties"]["status"]["enum"]
    for t, fields in NEW_IN_V11.items():
        assert fields <= set(schema["$defs"][t]["properties"]), t
        assert fields <= NODE_FIELDS[t], t
