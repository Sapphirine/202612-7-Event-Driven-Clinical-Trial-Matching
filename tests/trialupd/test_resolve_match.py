"""Trial update consumer without a database: study records, scope, rules from existing conversions,
version hashes, evaluation against patients (same as a from-scratch evaluation) and pair diffs."""

from __future__ import annotations

import json

import pytest

from ctm.trialupd.match import TrialEvaluator, diff_pairs, gate_view, snapshot_row, unpack_state
from ctm.trialupd.reference import evaluate_from_scratch
from ctm.trialupd.study import age_years, decode, encode, study_record, update_message

from .conftest import AS_OF, CODE_SETS, TEXTS, WINDOW, message, study

# ------------------------------------------------------------------ study records and messages


def test_age_years_matches_job01_units():
    assert age_years("18 Years") == 18.0
    assert age_years("6 Months") == 0.5
    assert age_years("2 Weeks") == pytest.approx(14 / 365.25)
    assert age_years("N/A") is None and age_years(None) is None


def test_study_record_and_message_round_trip():
    s = {"protocolSection": {
        "identificationModule": {"nctId": "NCT09999999", "briefTitle": "T"},
        "statusModule": {"overallStatus": "RECRUITING", "lastUpdatePostDateStruct": {"date": "2026-11-25"}},
        "designModule": {"studyType": "INTERVENTIONAL"},
        "conditionsModule": {"conditions": ["Asthma"]},
        "eligibilityModule": {"eligibilityCriteria": "Inclusion Criteria:\n\n* Adults", "sex": "ALL",
                              "minimumAge": "18 Years"}},
        "derivedSection": {"conditionBrowseModule": {"meshes": [{"id": "D001249", "term": "Asthma"}]}}}
    r = study_record(s)
    assert r["nct_id"] == "NCT09999999" and r["min_age_years"] == 18.0 and r["max_age_years"] is None
    assert r["condition_mesh_terms"] == ["Asthma"]
    m = update_message(r, "ctgov:2026-11-25")
    assert m["ts"] == "2026-11-25T00:00:00Z" and m["op"] == "upsert"
    assert decode(encode(m)) == json.loads(json.dumps(m))
    with pytest.raises(ValueError):
        update_message(r, "x", op="delete")


# ------------------------------------------------------------------ scope and rules


def test_unchanged_text_reuses_base_rules_and_hash(resolver):
    v = resolver.resolve(message(study()))
    assert v.in_scope and v.reason == "ok"
    assert v.counts == {"criteria": 3, "base": 3, "cache": 0, "unconverted": 0}
    assert v.hash == resolver.base_version("NCT00000001").hash


def test_new_text_is_marked_not_yet_converted_and_counted(resolver):
    v = resolver.resolve(message(study(exc=[TEXTS["exc1"], TEXTS["exc2"], TEXTS["new"]])))
    assert v.counts == {"criteria": 4, "base": 3, "cache": 0, "unconverted": 1}
    (u,) = v.unconverted()
    assert u["status"] == "text" and u["text_depends_on"] == ["*"] and u["meta"]["unconverted"] is True
    assert v.hash != resolver.base_version("NCT00000001").hash


def test_moved_criterion_comes_from_the_cache(resolver):
    # the exclusions swap places: same texts, other criterion ids -> assembled from the conversion cache
    v = resolver.resolve(message(study(exc=[TEXTS["exc2"], TEXTS["exc1"]])))
    assert v.counts == {"criteria": 3, "base": 1, "cache": 2, "unconverted": 0}
    assert v.hash != resolver.base_version("NCT00000001").hash   # criterion ids changed


def test_new_trial_with_cached_texts(resolver):
    v = resolver.resolve(message(study("NCT00000002", conditions=["Essential hypertension"])))
    assert v.in_scope and not resolver.in_base("NCT00000002")
    assert v.counts["cache"] == 3
    assert "hypertension" in v.trial["diseases"] and v.trial["disease"] == "hypertension"


@pytest.mark.parametrize("kw,reason", [({"status": "COMPLETED"}, "not_recruiting"),
                                       ({"stype": "OBSERVATIONAL"}, "not_interventional"),
                                       ({"conditions": ["Breast Cancer"]}, "no_focus_disease"),
                                       ({"inc": [], "exc": []}, "no_criteria")])
def test_out_of_scope_reasons(resolver, kw, reason):
    rec = study(**kw)
    if reason == "no_criteria":
        rec["eligibility_text"] = ""
    v = resolver.resolve(message(rec))
    assert not v.in_scope and v.reason == reason and v.hash is None


def test_withdraw(resolver):
    v = resolver.resolve(message(study(), op="withdraw"))
    assert not v.in_scope and v.reason == "withdrawn"


def test_hash_ignores_provenance_and_title(resolver):
    a = resolver.resolve(message(study()))
    rec = study()
    rec["brief_title"] = "Another title"
    b = resolver.resolve(message(rec, source="ctgov:2026-11-26"))
    assert a.hash == b.hash
    rec = study(max_age="70 Years")
    assert resolver.resolve(message(rec)).hash != a.hash


# ------------------------------------------------------------------ evaluation


def _bundles(resolver, *recs):
    return [resolver.resolve(message(r)).to_bundle() for r in recs]


def _key(rows):
    return {(r["nct_id"], r["patient_id"]): tuple(r[k] for k in ("version", "status", "blocking", "failed", "pending",
                                                                  "to_confirm", "opaque_pending", "unconverted"))
            for r in rows}


def test_evaluator_equals_from_scratch(resolver, states):
    bundles = _bundles(resolver, study(), study("NCT00000002", conditions=["Hypertension"],
                                                exc=[TEXTS["exc1"], TEXTS["new"]]))
    ev = TrialEvaluator(bundles, CODE_SETS, AS_OF, WINDOW)
    got = [r for st in states for r in ev.evaluate(st)]
    ref = list(evaluate_from_scratch(bundles, states, CODE_SETS, AS_OF, WINDOW))
    assert _key(got) == _key(ref)
    by = {(r["nct_id"], r["patient_id"]): r for r in got}
    # gate: p3 too old, p4 has no diabetes, p5 dead -> not tracked; p6's later lab is not seen
    assert {p for n, p in by if n == "NCT00000001"} == {"p1", "p2", "p6"}
    assert by[("NCT00000001", "p1")]["status"] == "possible"        # the human criterion is pending
    assert by[("NCT00000001", "p2")]["status"] == "ineligible"      # CKD exclusion
    assert by[("NCT00000001", "p6")]["failed"] == 0 and by[("NCT00000001", "p6")]["pending"] == 2
    assert {p for n, p in by if n == "NCT00000002"} == {"p4"}
    assert by[("NCT00000002", "p4")]["unconverted"] == 1


def test_snapshot_rows_give_the_same_pairs(resolver, states):
    bundles = _bundles(resolver, study())
    ev = TrialEvaluator(bundles, CODE_SETS, AS_OF, WINDOW)
    rows = [snapshot_row(st, ev.focus_keys) for st in states]
    decoded = []
    got = list(ev.evaluate_rows(rows, lambda r: decoded.append(r["patient_id"]) or unpack_state(r["state"])))
    assert _key(got) == _key([r for st in states for r in ev.evaluate(st)])
    assert sorted(decoded) == ["p1", "p2", "p6"]                   # only admitted patients are decoded


def test_two_versions_of_one_trial_evaluate_separately(resolver, states):
    old, new = _bundles(resolver, study(), study(max_age="50 Years"))
    ev = TrialEvaluator([old, new], CODE_SETS, AS_OF, WINDOW)
    rows = [r for st in states for r in ev.evaluate(st)]
    assert {r["patient_id"] for r in rows if r["version"] == old["hash"]} == {"p1", "p2", "p6"}
    assert {r["patient_id"] for r in rows if r["version"] == new["hash"]} == {"p6"}


def test_gate_view_has_only_focus_keys(states):
    v = gate_view(states[1], frozenset(CODE_SETS["type2_diabetes"]))
    assert v.bounds == frozenset({"cond:SNOMED:44054006"})


def test_diff_pairs():
    a = {"p1": {"status": "possible", "blocking": 1, "failed": 0, "pending": 1, "to_confirm": 1, "version": "a"},
         "p2": {"status": "possible", "blocking": 2, "failed": 0, "pending": 2, "to_confirm": 1, "version": "a"},
         "p3": {"status": "ineligible", "blocking": 1, "failed": 1, "pending": 0, "to_confirm": 0, "version": "a"}}
    b = {"p1": dict(a["p1"], version="b"), "p2": dict(a["p2"], status="ineligible", failed=1, blocking=3,
                                                       version="b"),
         "p4": {"status": "eligible", "blocking": 0, "failed": 0, "pending": 0, "to_confirm": 0, "version": "b"}}
    d = {(c["patient_id"], c["change"]) for c in diff_pairs("N", a, b)}
    assert d == {("p2", "changed"), ("p3", "removed"), ("p4", "new")}
