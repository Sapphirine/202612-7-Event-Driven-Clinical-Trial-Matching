from __future__ import annotations

from ctm.convert.expand import expand_item, to_record
from ctm.rules import parse_criterion



def test_rule_ref_expands_to_codes_and_validates(cat):
    t2 = cat.find("cond", "Type 2 diabetes")
    r = expand_item({"status": "rule", "expr": {"type": "condition", "ref": t2, "name": "Type 2 diabetes mellitus",
                                                "state": "active", "min_duration_days": 180}}, cat)
    assert r.ok, r.errors
    assert r.expr["codes"] == ["SNOMED:44054006", "SNOMED:90781000119102"]
    assert r.expr["concept"].startswith("Type 2 diabetes")
    assert "ref" not in r.expr
    crit = parse_criterion(to_record("NCT01234567:inc:1", "T2DM >= 6 months", r))
    assert crit.depends_on == ("cond:SNOMED:44054006", "cond:SNOMED:90781000119102")


def test_ref_list_is_a_union(cat):
    a, b = cat.find("cond", "Hypertension"), cat.find("cond", "Stroke")
    r = expand_item({"status": "rule", "expr": {"type": "condition", "ref": [a, b], "name": "Hypertension | Stroke", "state": "ever"}}, cat)
    assert r.ok
    assert r.expr["codes"] == ["SNOMED:230690007", "SNOMED:59621000"]
    assert " or " in r.expr["concept"]


def test_lab_unit_is_filled_from_catalogue(cat):
    egfr = cat.find("lab", "eGFR")
    r = expand_item({"status": "rule", "expr": {"type": "not", "item": {"type": "lab", "ref": egfr, "name": "eGFR", "min": 30}}}, cat)
    assert r.ok, r.errors
    assert r.expr["item"]["unit"] == ["mL/min/{1.73_m2}", "mL/min"]


def test_lab_wrong_unit_is_an_error(cat):
    crea = cat.find("lab", "Creatinine")
    r = expand_item({"status": "rule", "expr": {"type": "lab", "ref": crea, "max": 133, "unit": "umol/L"}}, cat)
    assert not r.ok
    assert any("catalogue unit" in e for e in r.errors)


def test_text_in_is_normalised_and_checked(cat):
    sm = cat.find("lab", "Tobacco")
    ok = expand_item({"status": "rule", "expr": {"type": "lab", "ref": sm, "name": "Tobacco smoking status", "text_in": ["smokes tobacco daily (finding)"]}}, cat)
    assert ok.ok and ok.expr["text_in"] == ["Smokes tobacco daily (finding)"]
    bad = expand_item({"status": "rule", "expr": {"type": "lab", "ref": sm, "name": "Tobacco smoking status", "text_in": ["Current smoker"]}}, cat)
    assert not bad.ok and any("is not a value" in e for e in bad.errors)
    num = expand_item({"status": "rule", "expr": {"type": "lab", "ref": sm, "name": "Tobacco smoking status", "min": 1}}, cat)
    assert not num.ok


def test_unknown_and_wrong_kind_refs(cat):
    r = expand_item({"status": "rule", "expr": {"type": "condition", "ref": "C999"}}, cat)
    assert any("unknown catalogue id" in e for e in r.errors)
    lab = cat.find("lab", "eGFR")
    r = expand_item({"status": "rule", "expr": {"type": "condition", "ref": lab}}, cat)
    assert any("is a lab entry" in e for e in r.errors)


def test_llm_written_codes_are_rejected(cat):
    r = expand_item({"status": "rule", "expr": {"type": "condition", "codes": ["SNOMED:123"], "concept": "x"}}, cat)
    assert any("do not write 'codes'" in e for e in r.errors)


def test_validator_errors_are_reported(cat):
    t2 = cat.find("cond", "Type 2 diabetes")
    r = expand_item({"status": "rule", "expr": {"type": "condition", "ref": t2, "state": "active",
                                                "lookback_days": 90}}, cat)
    assert any("lookback_days' does not apply" in e for e in r.errors)


def test_text_depends_on_ids_become_exact_keys(cat):
    met = cat.find("med", "metformin")
    r = expand_item({"status": "text", "text_depends_on": [met, "demo:age"]}, cat)
    assert r.ok, r.errors
    assert r.text_depends_on == ["demo:age", "med:RXNORM:860975"]
    bad = expand_item({"status": "text", "text_depends_on": ["labs please"]}, cat)
    assert not bad.ok


def test_other_statuses(cat):
    assert expand_item({"status": "not_patient"}, cat).ok
    u = expand_item({"status": "unobservable", "missing": ["ECOG performance status"]}, cat)
    assert u.ok and u.missing == ["ECOG performance status"]
    assert not expand_item({"status": "maybe"}, cat).ok
    assert not expand_item({"status": "rule"}, cat).ok
    stray = expand_item({"status": "text", "expr": {"type": "age", "min": 18}}, cat)
    assert stray.ok and stray.expr is None  # a stray expr on a non-rule item is dropped


def test_name_must_match_the_referenced_entry(cat):
    egfr = cat.find("lab", "eGFR")
    r = expand_item({"status": "rule", "expr": {"type": "lab", "ref": egfr, "name": "Hemoglobin A1c", "min": 7}}, cat)
    assert any("does not match the name you wrote" in e for e in r.errors)
    r = expand_item({"status": "rule", "expr": {"type": "lab", "ref": egfr, "min": 7}}, cat)
    assert any(".name: required" in e for e in r.errors)
    ins = cat.find("med", "CLASS insulin")
    ok = expand_item({"status": "rule", "expr": {"type": "medication", "ref": ins, "name": "insulin"}}, cat)
    assert ok.ok, ok.errors
