"""Converter v2 (rule format v1.1): encounters, new fields, opaque parts, human status,
strict text dependencies, repair id handling. No network."""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from ctm.convert.catalogue import build_catalogue
from ctm.convert.expand import expand_item, to_record
from ctm.convert.llm import SpendGuard
from ctm.convert.pipeline import Converter, RunConfig, WorkItem, read_done
from ctm.convert.prompt_v2 import PROMPT_VERSION_V2, system_prompt_v2
from ctm.convert.render import render
from ctm.rules import has_opaque, parse_criterion, validate_criterion

ENC = """kind_group,system,code,display,n_patients,n_events,first_year,last_year
enc,SNOMED,32485007,Hospital admission (procedure),100,200,2000,2026
enc,SNOMED,183452005,Emergency hospital admission (procedure),50,60,2000,2026
enc,SNOMED,50849002,Emergency room admission (procedure),300,500,2000,2026
enc,SNOMED,308646001,Death Certification,30,30,2000,2026
enc,SNOMED,185349003,Encounter for check up (procedure),900,2000,2000,2026
"""
HIV_LAB = "lab,LOINC,7917-8,HIV 1 Ab [Presence] in Serum,30,30,2000,2026,text,0,30,{nominal},,,\n"


@pytest.fixture
def cat2(vocab_dir: Path, profile):
    (vocab_dir / "vocab_enc.csv").write_text(ENC, encoding="utf-8")
    lab = vocab_dir / "vocab_lab.csv"
    lab.write_text(lab.read_text(encoding="utf-8") + HIV_LAB, encoding="utf-8")
    prof = dict(profile)
    prof["7917-8"] = {"units": {}, "texts": {"Human immunodeficiency virus detected (finding)": 30}}
    return build_catalogue(vocab_dir, prof, min_patients=1, encounters=True)


def test_encounter_section_and_v1_ids_unchanged(cat, cat2):
    assert cat2.version == "cat-v2" and cat.version == "cat-v1"
    inpatient = cat2[cat2.find("enc", "Hospital admission, any inpatient")]
    assert inpatient.codes == ("SNOMED:183452005", "SNOMED:32485007")
    assert not any("Death" in e.name for e in cat2.by_kind("enc"))
    for e in cat.entries.values():  # the v1 sections keep their ids
        assert cat2[e.id].codes == e.codes
    assert "## ENCOUNTERS" in cat2.render() and "## ENCOUNTERS" not in cat.render()


def _rule(cat2, expr):
    return expand_item({"status": "rule", "expr": expr}, cat2, v2=True)


def test_new_fields_expand_and_validate(cat2):
    inp = cat2.find("enc", "Hospital admission, any")
    r = _rule(cat2, {"type": "encounter", "ref": inp, "name": "Hospital admission", "lookback_days": 365,
                     "min_count": 2})
    assert r.ok, r.errors
    assert r.expr["codes"] == ["SNOMED:183452005", "SNOMED:32485007"]
    egfr = cat2.find("lab", "eGFR")
    r = _rule(cat2, {"type": "lab", "ref": egfr, "name": "eGFR", "min": 15, "min_exclusive": True, "max": 60,
                     "max_exclusive": True})
    assert r.ok, r.errors
    assert "> 15 and < 60" in render(r.expr)
    r = _rule(cat2, {"type": "and", "items": [{"type": "race", "values": ["Black or African American"]},
                                              {"type": "age", "min": 6, "max": 23, "unit": "months"}]})
    assert r.ok, r.errors


def test_if_missing_on_lab_in_or(cat2):
    hiv_lab = cat2.find("lab", "HIV-1 antibody")
    t2 = cat2.find("cond", "Type 2 diabetes")
    r = _rule(cat2, {"type": "or", "items": [
        {"type": "condition", "ref": t2, "name": "Type 2 diabetes", "state": "ever"},
        {"type": "lab", "ref": hiv_lab, "name": "HIV-1 antibody", "text_in": ["Human immunodeficiency virus detected (finding)"],
         "if_missing": "not_met"}]})
    assert r.ok, r.errors
    assert r.expr["items"][1]["if_missing"] == "not_met"


def test_opaque_parts_are_recorded_and_all_opaque_is_invalid(cat2):
    ins = cat2.find("med", "CLASS insulin")
    r = _rule(cat2, {"type": "or", "items": [
        {"type": "medication", "ref": ins, "name": "CLASS insulin", "state": "ever", "lookback_days": 60},
        {"type": "opaque", "concept": "probiotic supplements", "why": "data"}]})
    assert r.ok, r.errors
    assert r.opaque == [{"why": "data", "concept": "probiotic supplements"}]
    rec = to_record("NCT00000001:exc:1", "t", r)
    assert has_opaque(parse_criterion(rec))
    bad = _rule(cat2, {"type": "opaque", "concept": "breastfeeding", "why": "data"})
    assert not bad.ok and any("only 'opaque'" in e for e in bad.errors)


def test_human_status_and_strict_text_dependencies(cat2):
    assert expand_item({"status": "human"}, cat2, v2=True).ok
    assert not expand_item({"status": "human"}, cat2).ok  # v1 mode keeps four statuses
    star = expand_item({"status": "text", "text_depends_on": ["*"]}, cat2, v2=True)
    assert any("'*' is not allowed" in e for e in star.errors)
    none = expand_item({"status": "text"}, cat2, v2=True)
    assert any("required" in e for e in none.errors)
    hyp = cat2.find("cond", "Hypertension")
    ok = expand_item({"status": "text", "text_depends_on": [hyp, "demo:age"]}, cat2, v2=True)
    assert ok.ok and ok.text_depends_on == ["cond:SNOMED:59621000", "demo:age"] and ok.dep_refs == [hyp]
    assert ok.warnings == []
    fam = expand_item({"status": "text", "text_depends_on": ["cond:*"]}, cat2, v2=True)
    assert fam.ok and any(w.startswith("[text_family]") for w in fam.warnings)
    assert not expand_item({"status": "unobservable"}, cat2, v2=True).ok  # must name the missing concept


def test_render_v11():
    s = render({"type": "procedure", "concept": "Dialysis", "codes": ["SNOMED:265764009"], "lookback_days": 30,
                "first_before_days": 90})
    assert s == "had procedure Dialysis in the last 1 month with the first record at least 3 months ago"
    assert render({"type": "opaque", "concept": "breastfeeding", "why": "data"}) == "[UNCHECKABLE: breastfeeding]"


def _msg(text):
    return SimpleNamespace(content=[SimpleNamespace(type="text", text=text)], stop_reason="end_turn",
                           usage={"input_tokens": 10, "output_tokens": 10, "cache_read_input_tokens": 0,
                                  "cache_creation_input_tokens": 0})


def test_v2_run_repair_strips_old_ids(cat2, tmp_path):
    hyp = cat2.find("cond", "Hypertension")
    seen_repair = []

    def answer(params):
        user = params["messages"][0]["content"]
        if user.startswith("Your earlier answers"):
            seen_repair.append(user)
            # the model echoes the ORIGINAL id (7): the pipeline must still match it by order
            return _msg(json.dumps({"results": [{"id": 7, "status": "text", "text_depends_on": [hyp]}]}))
        return _msg(json.dumps({"results": [{"id": 1, "status": "text", "text_depends_on": ["*"]},
                                            {"id": 2, "status": "human"}]}))

    client = SimpleNamespace(messages=SimpleNamespace(create=lambda **p: answer(p)))
    cfg = RunConfig(model="claude-sonnet-5-5", system_text=system_prompt_v2(cat2.render()), prefix_tokens=5000,
                    workers=1, v2=True, prompt_version=PROMPT_VERSION_V2)
    out = tmp_path / "c.jsonl"
    conv = Converter(cat2, cfg, SpendGuard(tmp_path / "l.jsonl", 1.0), out, lambda: client, log=lambda m: None)
    items = [WorkItem(f"h{i}", f"criterion {i}", "exclusion", "NCT00000001", "t", [], ["pilot"]) for i in range(2)]
    conv.run_ordinary(items)
    done = read_done(out)
    assert '"id"' not in seen_repair[0].split("previous:")[1].split("\n")[0]
    assert done["h0"]["status"] == "text" and not done["h0"]["fallback"]
    assert done["h0"]["text_depends_on"] == ["cond:SNOMED:59621000"]
    assert done["h0"]["format_version"] == "1.1" and done["h0"]["prompt_version"] == PROMPT_VERSION_V2
    assert done["h1"]["status"] == "human"
    for i, h in enumerate(("h0", "h1"), 1):
        rec = {"criterion_id": f"NCT00000001:exc:{i}", "text": "t", "status": done[h]["status"]}
        if done[h]["status"] == "text":
            rec["text_depends_on"] = done[h]["text_depends_on"]
        assert validate_criterion(rec) == []


def test_opaque_under_not_is_counted():
    from ctm.convert.checks import _opaque_under_not
    op = {"type": "opaque", "concept": "x", "why": "data"}
    c = {"type": "condition", "concept": "c", "codes": ["SNOMED:1"]}
    assert _opaque_under_not({"type": "not", "item": {"type": "or", "items": [c, op]}}) == 1
    assert _opaque_under_not({"type": "or", "items": [c, op]}) == 0
    assert _opaque_under_not({"type": "and", "items": [{"type": "not", "item": op}, op, c]}) == 1
