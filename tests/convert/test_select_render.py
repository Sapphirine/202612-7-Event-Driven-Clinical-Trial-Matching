from __future__ import annotations

from ctm.convert.render import render
from ctm.convert.select import compile_rules, diseases_of, load_disease_rules


def test_disease_rules_are_read_from_job03():
    rules = load_disease_rules()
    assert set(rules) == {"type2_diabetes", "hypertension", "chronic_kidney_disease", "asthma", "copd",
                          "breast_cancer", "colorectal_cancer", "lung_cancer"}
    comp = compile_rules(rules)
    assert diseases_of(["Type 2 Diabetes Mellitus"], [], comp) == ["type2_diabetes"]
    assert diseases_of(["Pulmonary Hypertension"], [], comp) == []
    assert diseases_of([], ["Hypertension"], comp) == ["hypertension"]
    assert diseases_of([], ["Hypertension, Pulmonary"], comp) == []  # MeSH is a whole-term match
    assert "lung_cancer" in diseases_of(["NSCLC"], [], comp)


def test_render_plain_english():
    e = {"type": "and", "items": [
        {"type": "age", "min": 18, "max": 75},
        {"type": "not", "item": {"type": "lab", "concept": "eGFR", "codes": ["LOINC:33914-3"], "select": "latest",
                                 "min": 30, "unit": ["mL/min/{1.73_m2}"]}},
        {"type": "condition", "concept": "Stroke", "codes": ["SNOMED:230690007"], "state": "ever",
         "lookback_days": 180}]}
    s = render(e)
    assert "age 18 to 75 years" in s
    assert "NOT [the most recent eGFR value is >= 30 mL/min/{1.73_m2}]" in s
    assert "has had Stroke at some time in the last 6 months" in s
