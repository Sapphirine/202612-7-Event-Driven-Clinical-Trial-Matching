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
    assert e["stub"] is True and e["value"] == "not_met" and e["when"] is None   # wall-clock time is not shown
    assert P.evidence_text({"atom": "text", "status": "met", "model": "claude-x"})["stub"] is False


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
    assert c["event"]["text"] == "Model answer: met (stub-v1, cache)"      # only r2, named in answer_requests
    assert c["change"] == "ruled_out" and c["to"] == "Ruled out"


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
    assert "TEST ANSWER" in common and "not a model" in common and "/api/meta" in common
    for js in ("dashboard.js", "patient.js", "query.js"):
        assert "stubTag(" in (WEB / "static" / js).read_text(encoding="utf-8") or \
            "STUB_TAG" in (WEB / "static" / js).read_text(encoding="utf-8"), js
