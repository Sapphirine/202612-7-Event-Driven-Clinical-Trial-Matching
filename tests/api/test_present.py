"""Labels, evidence and rule text of the web API (no database)."""

from __future__ import annotations

import re
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from ctm.api import present as P
from ctm.api.queries import monthly_counts
from ctm.api.settings import Settings, check_schema

WEB = Path(__file__).resolve().parents[2] / "web"


@pytest.mark.parametrize("status,pending,label", [
    ("ineligible", 4, "Ruled out"),
    ("possible", 3, "Candidate — 3 items left to confirm"),
    ("possible", 1, "Candidate — 1 item left to confirm"),
    ("eligible", 0, "Candidate — 0 items left to confirm"),   # an engine "eligible" is shown as a candidate
    (None, None, "Not tracked"),
])
def test_pair_label(status, pending, label):
    assert P.pair_label(status, pending) == label


def test_no_label_says_eligible():
    words = [P.pair_label(s, n) for s in ("eligible", "possible", "ineligible", None) for n in (0, 1, 5)]
    words += list(P.CHANGE_LABELS.values()) + list(P.KIND_LABELS.values()) + list(P.TRIGGER_LABELS.values())
    for w in words:
        assert not re.search(r"\beligib", w, re.I), w


def test_pages_never_say_eligible():
    for f in list(WEB.glob("*.html")) + list((WEB / "static").glob("*.js")):
        text = f.read_text(encoding="utf-8")
        assert not re.search(r"\beligib", text, re.I), f.name
        if f.suffix == ".html":
            assert "common.js" in text  # the header with the notice comes from common.js
    assert "not medical advice" in (WEB / "static" / "common.js").read_text(encoding="utf-8")


@pytest.mark.parametrize("a,b,kind", [
    (None, "possible", "admitted_candidate"),
    (None, "ineligible", "admitted_ruled_out"),
    ("possible", "ineligible", "ruled_out"),
    ("eligible", "ineligible", "ruled_out"),
    ("ineligible", "possible", "back_to_candidate"),
    ("possible", "eligible", "items_changed"),
    ("ineligible", "ineligible", "reasons_changed"),
])
def test_change_kind(a, b, kind):
    assert P.change_kind(a, b) == kind


def test_bucket():
    assert [P.bucket(x) for x in (0, 1, 2, 3, 17, None)] == ["0", "1", "2", "3+", "3+", "0"]


def test_lab_evidence_and_threshold():
    expr = {"type": "or", "items": [
        {"type": "lab", "concept": "Hemoglobin A1c", "codes": ["LOINC:4548-4"], "select": "latest",
         "min": 7, "unit": "%"},
        {"type": "lab", "concept": "LDL cholesterol", "codes": ["LOINC:18262-6"], "select": "latest",
         "min": 180, "unit": "mg/dL"}]}
    ev = {"atom": "lab", "concept": "LDL cholesterol", "status": "met", "value": 200.9, "unit": "mg/dL",
          "ts": 1791358771, "code": "lab:LOINC:18262-6"}
    e = P.evidence_text(ev)
    assert e["fact"] == "LDL cholesterol"
    assert e["value"] == "200.9 mg/dL"
    assert e["when"].startswith("2026-10-07")
    th = P.threshold_for(expr, ev)
    assert "LDL cholesterol" in th and ">= 180 mg/dL" in th   # the unit string is not cut to "m"


def test_other_evidence_shapes():
    assert P.evidence_text({"atom": "age", "unit": "years", "value": 50, "status": "met"})["value"] == "50 years"
    e = P.evidence_text({"atom": "condition", "reason": "no record", "status": "not_met", "concept": "Asthma"})
    assert e["fact"] == "Asthma" and e["note"] == "no record" and e["value"] is None
    assert P.evidence_text({"atom": "race", "value": "asian", "status": "not_met"})["fact"] == "Race"


def test_render_expr_tolerates_unknown():
    assert P.render_expr(None) is None
    assert "age 18 to 65" in P.render_expr({"type": "age", "min": 18, "max": 65})
    assert P.render_expr({"type": "mystery"})  # falls back to a string, never raises


def test_event_text():
    assert P.event_text("observation", "HbA1c", 8.25, None, "%") == "Lab / observation: HbA1c = 8.25 %"
    assert P.event_text("condition_onset", "Asthma") == "Diagnosis: Asthma"
    assert P.event_text("observation", "Smoking", None, "Never smoked") == "Lab / observation: Smoking = Never smoked"


def test_age_and_iso():
    assert P.age_years(date(1960, 5, 1), datetime(2026, 4, 30, tzinfo=timezone.utc)) == 65
    assert P.age_years(date(1960, 5, 1), date(2026, 5, 1)) == 66
    assert P.iso(datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)) == "2026-01-02T03:04:05Z"
    assert P.iso(date(2026, 1, 2)) == "2026-01-02"


def _ts(s):
    return datetime.fromisoformat(s).replace(tzinfo=timezone.utc)


def test_monthly_counts():
    # a: candidate (Nov) -> ruled out (Jan); b: ruled out (Nov) -> candidate (Jan); c: candidate (Mar)
    deltas = [
        {"month": "2016-11", "d_cand": 1, "d_out": 1},
        {"month": "2017-01", "d_cand": 0, "d_out": 0},
        {"month": "2017-03", "d_cand": 1, "d_out": 0},
    ]
    out = monthly_counts(deltas, _ts("2017-04-10"))
    assert [r["month"] for r in out] == ["2016-11", "2016-12", "2017-01", "2017-02", "2017-03", "2017-04"]
    assert [(r["candidates"], r["ruled_out"]) for r in out] == [(1, 1), (1, 1), (1, 1), (1, 1), (2, 1), (2, 1)]
    assert monthly_counts([], None) == []
    assert monthly_counts([{"month": "2016-12", "d_cand": 2, "d_out": 0}], _ts("2017-01-01"))[-1] ==         {"month": "2017-01", "candidates": 2, "ruled_out": 0}


def test_settings_guard():
    assert check_schema("web_dev") == "web_dev"
    for bad in ("Stream", "a;drop", "", "x" * 70, "a-b"):
        with pytest.raises(ValueError):
            check_schema(bad)
    with pytest.raises(ValueError):
        Settings(host="0.0.0.0")
    s = Settings.from_env(schema="stream_demo", port=9000)
    assert (s.schema, s.port, s.host) == ("stream_demo", 9000, "127.0.0.1")


@pytest.mark.parametrize("raw,plain", [
    ("Obesity &Amp; Overweight", "Obesity & Overweight"),          # entity name title-cased upstream
    ("Heart &amp; lung", "Heart & lung"),
    ("the patient&amp;#39;s participation", "the patient's participation"),   # encoded twice
    ("&lt;18 years &#8805; 2 &#x3b1;", "<18 years ≥ 2 α"),
    ("A & B; C&D", "A & B; C&D"),                                    # a bare ampersand stays
    ("&Eacute;tude", "Étude"),                                  # a real upper-case name is kept as such
    ("&notanentity;", "&notanentity;"),
    ("no entities", "no entities"),
])
def test_plain_text_decodes_registry_entities(raw, plain):
    assert P.plain_text(raw) == plain
    assert P.plain_text(plain) == plain                              # decoding is idempotent on clean text


def test_plain_text_leaves_non_strings():
    assert P.plain_text(None) is None
    assert P.plain_text(["x"]) == ["x"]


def test_reference_decodes_trial_and_criterion_text(tmp_path):
    import json

    from ctm.api.reference import Reference

    trials = tmp_path / "trials.json"
    trials.write_text(json.dumps([{"nct_id": "NCT1", "title": "Diet &amp; exercise",
                                   "conditions": ["Obesity &Amp; Overweight", "Hypertension"]}]), encoding="utf-8")
    rules = tmp_path / "criteria_rules.jsonl"
    rules.write_text(json.dumps({"criterion_id": "NCT1:exc:1", "status": "text",
                                 "text": "the patient&amp;#39;s consent"}) + "\n", encoding="utf-8")
    ref = Reference(tmp_path, rules, trials)
    t = ref.trials["NCT1"]
    assert t["title"] == "Diet & exercise"
    assert t["conditions"] == ["Obesity & Overweight", "Hypertension"]
    assert ref.rules["NCT1:exc:1"]["text"] == "the patient's consent"
