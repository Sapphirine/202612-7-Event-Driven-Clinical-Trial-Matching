"""Experiment 2 breakdowns: kind of time dependence of a wrong result, kind of a wrong pair status,
and the request log of the counted baselines (for the experiment 1 segment estimate)."""

from __future__ import annotations

from collections import Counter

import pyarrow.parquet as pq
import pytest

from ctm.replay.partition import (CAUSE_COUNTERS, TIME_CAUSES, Partition, time_cause,
                                  trial_mismatch_kind)
from ctm.replay.rulesets import load_ruleset
from ctm.replay.runner import consistency_summary, merge
from ctm.replay.source import load_patients
from ctm.rules.model import (Age, And, Condition, Criterion, Lab, Medication, Not, Opaque, Procedure,
                             Sex)


def rule(expr) -> Criterion:
    return Criterion("NCT0:inc:1", "NCT0", "inclusion", "x", "rule", expr=expr)


@pytest.mark.parametrize("expr,want", [
    (Age(min=18), "age"),
    (And((Age(min=18, max=75), Sex("F"))), "age"),
    (Lab("hba1c", ("LOINC:4548-4",), lookback_days=90, min=7.0), "window"),
    (Procedure("dialysis", ("SNOMED:265764009",), lookback_days=365), "window"),
    (Condition("t2d", ("SNOMED:44054006",), min_duration_days=180), "min_days"),
    (Medication("metformin", ("RXNORM:860975",), first_before_days=90), "min_days"),
    (Not(Condition("t2d", ("SNOMED:44054006",), state="ever", lookback_days=30, min_duration_days=10)), "mixed"),
    (And((Age(min=18), Lab("egfr", ("LOINC:33914-3",), lookback_days=30, max=60.0))), "mixed"),
    (Condition("t2d", ("SNOMED:44054006",)), "other"),
    (And((Sex("M"), Opaque("ecog", "not in the data"))), "other"),
])
def test_time_cause_of_rules(expr, want):
    c = rule(expr)
    assert time_cause(c) == want
    assert (want != "other") == c.time_sensitive
    assert want in TIME_CAUSES


def test_time_cause_of_non_rules():
    assert time_cause(Criterion("NCT0:exc:1", "NCT0", "exclusion", "t", "text",
                                text_depends_on=("cond:*",))) == "other"
    assert time_cause(Criterion("NCT0:exc:2", "NCT0", "exclusion", "t", "unobservable")) == "other"


def test_trial_mismatch_kind():
    assert trial_mismatch_kind(("possible", 3), ("ineligible", 3)) == "possible->ineligible"
    assert trial_mismatch_kind(("ineligible", 2), ("eligible", 0)) == "ineligible->eligible"
    assert trial_mismatch_kind(("possible", 3), ("possible", 2)) == "blocking_only"
    assert trial_mismatch_kind(None, ("possible", 2)) == "untracked"


@pytest.fixture
def patients(dataset):
    return load_patients(dataset / "patients")


def _run(cfg, patients):
    rs = load_ruleset(cfg.rules, cfg.trials, cfg.manifest)
    return merge([Partition(cfg, rs, patients).run()])


@pytest.mark.parametrize("lazy", [False, True])
def test_breakdowns_add_up_with_and_without_timers(make_cfg, patients, lazy):
    on = consistency_summary(_run(make_cfg(lazy_text=lazy), patients))
    assert on["criterion_mismatches"] == {} and on["trial_mismatches"] == 0
    assert not on["mismatches_by_cause"] and not on["trial_mismatch_kinds"]
    assert sum(on["compared_by_cause"].values()) == sum(on["criterion_results_compared"].values())
    assert sum(v for k, v in on["compared_by_cause"].items() if k != "other") == \
        on["criterion_results_compared"]["rule_time"]

    off = consistency_summary(_run(make_cfg(use_timers=False, lazy_text=lazy), patients))
    by = off["mismatches_by_cause"]
    assert sum(by.values()) == sum(off["criterion_mismatches"].values()) == off["criterion_mismatches"]["rule_time"]
    assert by.get("other", 0) == 0 and sum(by.values()) > 0
    assert sum(off["trial_mismatch_kinds"].values()) == off["trial_mismatches"] > 0
    assert sum(off["trial_mismatches_by_cause"].values()) == off["trial_mismatches"]
    # every checkpoint carries the same breakdowns, and they add up to the totals
    for k in CAUSE_COUNTERS:
        tot = Counter()
        for c in off["per_checkpoint"]:
            tot.update(c[k])
        assert dict(tot) == off[k]


def test_baseline_request_log_matches_counts(make_cfg, patients, tmp_path):
    cfg = make_cfg(lazy_text=True, judge="none", request_log="basic", out_dir=str(tmp_path))
    m = _run(cfg, patients)
    rows = pq.read_table(tmp_path / "_requests" / "baseline-requests-0000.parquet").to_pylist()
    got = Counter(r["strategy"] for r in rows)
    # the logged requests at the samples are exactly the counted "cascade + dependency cache" calls
    for S in ("B1", "B2", "B3"):
        want = sum(v for (mo, coh, s, k), v in m["acc"].items() if s == S and k == "llm_dep_cascade")
        assert got.get(S, 0) == want
    assert got["B2"] > 0 and got["B3"] > 0
    assert all(len(r["facts_hash"]) > 0 and r["n_facts"] >= 0 for r in rows)
    ours = pq.read_table(tmp_path / "_requests" / "requests-0000.parquet").to_pylist()
    # B2 asks at every burst that touched the criterion's facts, ours at the same bursts: same keys
    # except for the moments when a pair stops being ruled out (ours asks at once, B2 at its next burst)
    b2 = {(r["patient_id"], r["criterion_id"], r["facts_hash"]) for r in rows if r["strategy"] == "B2"}
    ok = {(r["patient_id"], r["criterion_id"], r["facts_hash"]) for r in ours}
    assert len(b2 & ok) >= 0.9 * len(b2)
