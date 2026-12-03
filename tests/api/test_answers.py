"""Model answers, the stub marker and the newer stream columns (no database)."""

from __future__ import annotations

from pathlib import Path

from ctm.api import present as P
from ctm.api.queries import Store
from ctm.api.settings import Settings

WEB = Path(__file__).resolve().parents[2] / "web"


class _Ref:
    rules: dict = {}


def _store():
    return Store(pool=None, settings=Settings(), ref=_Ref())


def test_is_stub():
    assert P.is_stub("stub-v1") and P.is_stub("STUB-v2")
    assert not P.is_stub("qwen3-8b-ctm") and not P.is_stub(None) and not P.is_stub("")


def test_text_evidence_is_flagged_as_stub():
    e = P.evidence_text({"atom": "text", "status": "not_met", "model": "stub-v1", "tier": "cache",
                         "reason": "stub verdict not_met", "answered_at": "2026-11-25T02:16:18Z"})
    assert e["stub"] is True and e["value"] == "not met" and e["when"] is None   # wall-clock time is not shown
    assert e["model_answer"] is True and e["note"] == "stub verdict not_met"
    assert P.evidence_text({"atom": "text", "status": "met", "model": "claude-x"})["stub"] is False


def test_real_answer_evidence_shows_verdict_and_reason():
    e = P.evidence_text({"atom": "text", "status": "not_met", "model": "claude-haiku-5-5", "tier": "cloud",
                         "reason": "No HbA1c result in the last 3 months.", "confidence": 0.8})
    assert e["fact"] == "Model answer (claude-haiku-5-5, cloud)"
    assert e["value"] == "not met" and e["note"] == "No HbA1c result in the last 3 months." and e["stub"] is False
    # a text item nobody answered yet is not dressed up as a model answer
    w = P.evidence_text({"atom": "text", "status": "unknown", "reason": "awaiting model"})
    assert w["model_answer"] is False and w["value"] is None and w["fact"] == "Free-text criterion"


def test_change_uses_answer_grp_and_request_ids():
    s = _store()
    row = {"batch_id": 50, "patient_id": "p", "nct_id": "NCT1", "ts": None, "from_status": "possible",
           "to_status": "ineligible", "from_blocking": 7, "to_blocking": 7, "trigger": "answer",
           "criteria": "NCT1:exc:5", "event_id": None, "answer_grp": 683, "answer_requests": "r2"}
    answers = {("grp", "p", 683): [
        {"request_id": "r1", "criterion_id": "NCT1:inc:1", "verdict": "met", "model": "stub-v1", "tier": "cache"},
        {"request_id": "r2", "criterion_id": "NCT1:exc:5", "verdict": "met", "model": "stub-v1", "tier": "cache"}]}
    c = s._change(row, None, answers)
    assert c["event"]["kind"] == "answer" and c["event"]["stub"] is True
    assert c["event"]["text"] == "Model answer: met [stub-v1, cache]"      # only r2, named in answer_requests
    assert [a["criterion_id"] for a in c["event"]["answers"]] == ["NCT1:exc:5"]
    assert c["change"] == "ruled_out" and c["to"] == "Ruled out"


def test_change_by_a_real_answer_carries_the_short_reason():
    s = _store()
    row = {"batch_id": 9, "patient_id": "p", "nct_id": "NCT1", "ts": None, "from_status": "possible",
           "to_status": "ineligible", "trigger": "answer", "criteria": "NCT1:inc:3", "event_id": None,
           "answer_grp": 7, "answer_requests": "q1"}
    answers = {("grp", "p", 7): [{"request_id": "q1", "criterion_id": "NCT1:inc:3", "verdict": "not_met",
                                  "model": "claude-haiku-5-5", "tier": "cloud",
                                  "reason": "Patient is a current smoker per 2019 record."}]}
    c = s._change(row, None, answers)
    ev = c["event"]
    assert ev["stub"] is False
    assert ev["text"] == ("Model answer: not met (Patient is a current smoker per 2019 record.) "
                          "[claude-haiku-5-5, cloud]")
    assert ev["answers"][0]["reason"].startswith("Patient is a current smoker")
    long = dict(answers[("grp", "p", 7)][0], reason="x " * 400)
    assert len(s._change(row, None, {("grp", "p", 7): [long]})["event"]["text"]) < 200   # kept short for the feed


def test_answers_without_a_model_call_are_not_called_model_answers():
    # stream_judge_1000: 67,612 answers with model "none", tier "rule" (no recorded facts behind the criterion)
    assert P.answer_source("none", "rule") == "no_facts" and P.answer_source("claude-haiku-5-5", "cloud") == "model"
    assert P.answer_source("stub-v1", "cache") == "stub"
    e = P.evidence_text({"atom": "text", "status": "not_met", "model": "none", "tier": "rule",
                         "reason": "no recorded facts behind the criterion's dependencies"})
    assert e["fact"] == "Answer without model (no recorded facts, no model call)" and e["model_answer"] is False
    s = _store()
    row = {"batch_id": 9, "patient_id": "p", "nct_id": "NCT1", "ts": None, "from_status": "possible",
           "to_status": "ineligible", "trigger": "answer", "criteria": "NCT1:inc:3", "event_id": None,
           "answer_grp": 7, "answer_requests": "q1"}
    ans = {("grp", "p", 7): [{"request_id": "q1", "criterion_id": "NCT1:inc:3", "verdict": "not_met", "model": "none",
                              "tier": "rule", "reason": "no recorded facts behind the criterion's dependencies"}]}
    t = s._change(row, None, ans)["event"]["text"]
    assert t.startswith("Answer without model: not met") and "no model call" in t and "none" not in t.split("[")[1]


def test_latest_answers_prefers_the_applied_one():
    from ctm.api.queries import latest_answers

    rows = [
        {"criterion_id": "c1", "outcome": "applied", "verdict": "unknown", "model": "claude-haiku-5-5", "tier": "cloud",
         "answer": {"evidence": "No record of the allergen test.", "confidence": 0.30000001192092896}},
        {"criterion_id": "c1", "outcome": "untracked", "verdict": "met", "model": "claude-haiku-5-5", "answer": {}},
        {"criterion_id": "c2", "outcome": "stale", "verdict": "met", "model": "stub-v1", "answer": {}},
    ]
    out = latest_answers(rows)
    assert out["c1"]["outcome"] == "applied" and out["c1"]["verdict_label"] == "cannot tell"
    assert out["c1"]["confidence"] == 0.3 and out["c1"]["evidence"] == "No record of the allergen test."
    assert out["c1"]["stub"] is False
    assert out["c2"]["outcome"] == "stale" and out["c2"]["stub"] is True   # shown only because nothing applied
    # a later applied answer replaces an earlier applied one
    rows.append({"criterion_id": "c1", "outcome": "applied", "verdict": "met", "model": "m", "answer": {}})
    assert latest_answers(rows)["c1"]["verdict"] == "met"


def test_text_items_answered_unknown_are_not_shown_as_awaiting():
    s = _store()
    r = {"patient_id": "p", "nct_id": "NCT1", "status": "possible", "pending": 3, "failed": 0,
         "failed_criteria": [], "pending_criteria": [["NCT1:inc:1", "text"], ["NCT1:inc:2", "text"],
                                                     ["NCT1:exc:1", "text"]],
         "breakdown": {"text": 3}, "deceased": False, "tracked": True}
    answers = {"NCT1:inc:1": {"verdict": "unknown", "outcome": "applied", "model": "claude-haiku-5-5"},
               "NCT1:exc:1": {"verdict": "met", "outcome": "applied", "model": "claude-haiku-5-5"}}
    p = s._pair(r, {}, {}, [], None, answers)
    groups = {g["kind"]: [i["criterion_id"] for i in g["items"]] for g in p["pending_groups"]}
    # inc:2 never answered; exc:1 answered "met" earlier but still open = the facts changed, a new answer is awaited
    assert groups == {"text": ["NCT1:inc:2", "NCT1:exc:1"], "text_unknown": ["NCT1:inc:1"]}
    assert [g["label"] for g in p["pending_groups"]] == ["Awaiting model answer", "Answered: cannot tell"]
    assert p["label"] == "Candidate — 3 items left to confirm"
    assert p["judge"] == {"requests": 0, "last": None, "latest_only": False}


def test_partial_rule_category():
    class Ref:
        rules = {"N:exc:1": {"status": "rule", "opaque": [{"concept": "nursing", "why": "data"}], "rule_text": "x"},
                 "N:inc:1": {"status": "rule", "opaque": [], "rule_text": "age 18 to 65"},
                 "N:inc:2": {"status": "human"}}
    s = Store(pool=None, settings=Settings(), ref=Ref())
    assert s._criterion("N:exc:1", {})["category_label"] == "Partial rule"
    assert s._criterion("N:inc:1", {})["category_label"] == "Executable rule"
    assert s._criterion("N:inc:2", {})["category"] == "human"
    assert s._criterion("N:inc:9", {})["in_rule_file"] is False


def test_change_falls_back_for_old_schemas():
    s = _store()
    row = {"batch_id": 3, "patient_id": "p", "nct_id": "NCT1", "ts": None, "from_status": "possible",
           "to_status": "possible", "from_blocking": 5, "to_blocking": 4, "trigger": "answer",
           "criteria": "NCT1:inc:2", "event_id": None}
    hit = {(3, "p", "NCT1:inc:2"): [{"criterion_id": "NCT1:inc:2", "verdict": "met", "model": "qwen3", "tier": "local"}]}
    c = s._change(row, None, hit)
    assert c["event"]["stub"] is False and "met" in c["event"]["text"]
    c2 = s._change(row, None, {})
    assert c2["event"]["text"] == "Model answer" and c2["event"]["stub"] is None


def test_pair_reads_evidence_total_and_pending_evidence():
    s = _store()
    r = {"patient_id": "p", "nct_id": "NCT1", "status": "ineligible", "pending": 1, "failed": 1,
         "failed_criteria": [["NCT1:inc:1", "not_met",
                              [{"atom": "lab", "concept": "HbA1c", "status": "not_met", "value": 6.1, "unit": "%"}], 14]],
         "pending_criteria": [["NCT1:inc:2", "rule_unknown"]],
         "pending_evidence": {"NCT1:inc:2": [{"atom": "lab", "concept": "eGFR", "status": "unknown",
                                              "reason": "no result in the last 180 days"}]},
         "breakdown": {"rule_unknown": 1}, "deceased": False, "tracked": True}
    p = s._pair(r, {}, {}, [], None, None)
    assert p["failed"][0]["evidence_total"] == 14 and len(p["failed"][0]["evidence"]) == 1
    item = p["pending_groups"][0]["items"][0]
    assert p["pending_groups"][0]["kind"] == "rule_unknown"
    assert item["evidence"][0]["fact"] == "eGFR" and "180 days" in item["evidence"][0]["note"]
    # an older row without the new column still works
    del r["pending_evidence"]
    r["failed_criteria"][0] = r["failed_criteria"][0][:3]
    p = s._pair(r, {}, {}, [], None, None)
    assert p["failed"][0]["evidence_total"] == 1 and p["pending_groups"][0]["items"][0]["evidence"] == []


def test_pages_carry_the_stub_marker():
    common = (WEB / "static" / "common.js").read_text(encoding="utf-8")
    assert "stub-v1" in common and "not a language model" in common and "/api/meta" in common
    for js in ("dashboard.js", "patient.js", "query.js"):
        assert "stubTag(" in (WEB / "static" / js).read_text(encoding="utf-8") or \
            "STUB_TAG" in (WEB / "static" / js).read_text(encoding="utf-8"), js
