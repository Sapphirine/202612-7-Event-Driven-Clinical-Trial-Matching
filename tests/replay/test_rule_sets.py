"""Named rule sets (full conversion) and the per-trial / per-disease accounting used for them."""

from __future__ import annotations

import importlib.util
from collections import Counter
from pathlib import Path

import pytest

from ctm.replay.partition import Partition, failure_kind, pattern_class
from ctm.replay.rulesets import load_ruleset
from ctm.replay.runner import build_metrics, merge
from ctm.replay.source import load_patients
from ctm.rules import parse_criterion

REPO = Path(__file__).resolve().parents[2]
MANIFEST = REPO / "data" / "processed" / "events" / "_MANIFEST.json"


def _job():
    spec = importlib.util.spec_from_file_location("job06", REPO / "jobs" / "06_local_replay.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_named_rule_sets_point_at_rules_and_trials():
    job = _job()
    assert set(job.RULE_SETS) >= {"pilot", "pilot_v2", "full_a_conv3", "full_a_cancer", "handwritten"}
    rules, trials = job.RULE_SETS["full_a_cancer"]
    assert rules.name == "criteria_rules_cancer_sample.jsonl" and trials.name == "trials_cancer_sample.json"
    rules, trials = job.RULE_SETS["handwritten"]
    assert rules.is_file() and trials.is_file()


@pytest.mark.parametrize("name,n_trials,n_crit", [("full_a_conv3", 1795, 27331), ("full_a_cancer", 150, 2812)])
def test_full_conversion_loads(name, n_trials, n_crit):
    rules, trials = _job().RULE_SETS[name]
    if not (rules.is_file() and trials.is_file() and MANIFEST.is_file()):
        pytest.skip("full conversion or events manifest not present")
    rs = load_ruleset(rules, trials, MANIFEST)
    assert rs.info["criteria"] == n_crit and rs.info["trials_with_criteria"] == n_trials
    assert not rs.info["trials_missing_from_file"] and not rs.info["trials_without_disease"]


def test_pattern_and_failure_kinds():
    many = [f"lab:LOINC:{i}-0" for i in range(101)]
    assert pattern_class(parse_criterion({"criterion_id": "NCT00000001:exc:1", "text": "x", "status": "text",
                                          "text_depends_on": many})) == "exact_over100"
    assert pattern_class(parse_criterion({"criterion_id": "NCT00000001:exc:2", "text": "x", "status": "text",
                                          "text_depends_on": many[:3]})) == "exact"
    assert pattern_class(parse_criterion({"criterion_id": "NCT00000001:exc:3", "text": "x", "status": "text",
                                          "text_depends_on": ["cond:*"]})) == "family"
    age = parse_criterion({"criterion_id": "NCT00000001:inc:1", "text": "x", "status": "rule",
                           "expr": {"type": "and", "items": [{"type": "age", "min": 18}, {"type": "sex", "value": "F"}]}})
    lab = parse_criterion({"criterion_id": "NCT00000001:inc:2", "text": "x", "status": "rule",
                           "expr": {"type": "lab", "concept": "A1c", "codes": ["LOINC:4548-4"], "min": 7,
                                    "unit": "%", "lookback_days": 90}})
    cond = parse_criterion({"criterion_id": "NCT00000001:inc:3", "text": "x", "status": "rule",
                            "expr": {"type": "condition", "concept": "T2D", "codes": ["SNOMED:44054006"]}})
    assert (failure_kind(age), failure_kind(lab), failure_kind(cond)) == ("demographic", "time", "clinical")


def test_full_rule_set_report_adds_up(make_cfg, dataset):
    cfg = make_cfg(lazy_text=True, untrack_at_death=True)
    rs = load_ruleset(cfg.rules, cfg.trials, cfg.manifest)
    patients = load_patients(dataset / "patients")
    m = merge([Partition(cfg, rs, patients).run()])
    met = build_metrics(m, rs, cfg, run_name="t", n_patients=len(patients), workers=1, wall_s=1.0)
    f = met["full_rule_set"]
    ov = f["overall"]
    el = met["eligibility"]["all"]
    assert ov["candidates"] == el["candidates"] and ov["ruled_out"] == el["ruled_out"]
    assert ov["candidates_by_items_left"] == el["candidates_by_items_left"]
    assert sum(ov["ruled_out_by_failing_kinds"].values()) == ov["ruled_out"]
    # every ours (per burst) judge call is counted once per criterion; latest <= all requests
    strat = met["strategies"]["all"]
    asked = strat["ours_burst"]["llm_calls"] + strat["initial_and_admission"]["ours_judge_calls"]
    assert f["concentration"]["requests"] == asked == ov["llm_requests"]
    lat = ov["latest_requests"]
    assert 0 <= lat["le2_end"] <= lat["tracked_end"] <= lat["all"] <= asked and lat["all"] > 0
    assert sum(f["concentration"]["by_pattern_class"].values()) == asked
    # per disease blocks cover the trials; a trial with several diseases counts in each
    per = f["per_disease"]
    assert sum(d["trials"] for d in per.values()) >= ov["trials"]
    assert all(d["tracked_patient_years"] >= 0 for d in per.values())
    ch = f["criteria_changing_value"]["rule"]
    assert 0 < ch["ever_changed"] <= ch["evaluated_in_replay"] <= ch["in_tracked_trials"]
    assert "max_kb" in f["blob_size"]  # 10% of patients by id hash; may be none of 16
    assert Counter(r["pattern_class"] for r in f["concentration"]["top"])
