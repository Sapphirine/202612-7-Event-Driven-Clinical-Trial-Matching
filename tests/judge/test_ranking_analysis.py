"""Paired comparison, lexicographic scorings and tie diagnostics (ctm.judge.ranking_analysis), small inputs."""
from __future__ import annotations

import pytest

from ctm.judge.ranking import evaluate, ours_score, per_topic, trialgpt_linear_score
from ctm.judge.ranking_analysis import (KEYS, auroc_cross, auroc_gap_decomposition, keys_to_scores, mean_ci,
                                        pair_counts, paired_test, sign_flip_p, sign_test_p, tie_profile)


def test_pair_counts_status_fields():
    v = [("inclusion", "met"), ("inclusion", "unknown"), ("exclusion", "unknown"), ("exclusion", "not_met")]
    c = pair_counts(v)
    assert (c["tier"], c["failed"], c["pending"], c["blocking"]) == (1, 0, 2, 2)
    assert c["frac"] == 0.5 and c["ours"] == ours_score(v) and c["linear"] == trialgpt_linear_score(v)
    r = pair_counts(v + [("exclusion", "met"), ("inclusion", "not_met")])
    assert (r["tier"], r["failed"], r["blocking"], r["ours"]) == (0, 2, 4, -1.0)
    e = pair_counts([("inclusion", "met"), ("exclusion", "not_met")])
    assert e["tier"] == 2 and e["blocking"] == 0
    assert pair_counts([("inclusion", "garbled")])["inc_unk"] == 1          # anything else counts as unknown


def test_keys_to_scores_keeps_lexicographic_order_and_ties_across_topics():
    keys = {"t1": {"A": (-1.0, -1.5), "B": (-1.0, -0.5), "C": (0.5, 0.5)}, "t2": {"D": (-1.0, -0.5), "E": (0.5, 0.5)}}
    s = keys_to_scores(keys)
    assert s["t1"]["A"] < s["t1"]["B"] < s["t1"]["C"]
    assert s["t1"]["B"] == s["t2"]["D"] and s["t1"]["C"] == s["t2"]["E"]       # equal keys stay tied (pooled AUROC)


def test_tie_breaker_only_reorders_within_ties():
    # ours ties A (eligible) and B (excluded) at -1; the linear tie-breaker separates them; C stays on top
    cnt = {"A": pair_counts([("inclusion", "met"), ("inclusion", "met"), ("inclusion", "not_met")]),
           "B": pair_counts([("inclusion", "not_met"), ("inclusion", "not_met"), ("exclusion", "met")]),
           "C": pair_counts([("inclusion", "met")])}
    q = {"t": {"A": 2, "B": 1, "C": 0}}
    base = keys_to_scores({"t": {x: KEYS["ours"](c) for x, c in cnt.items()}})
    tb = keys_to_scores({"t": {x: KEYS["ours_then_linear"](c) for x, c in cnt.items()}})
    assert base["t"]["A"] == base["t"]["B"] and tb["t"]["A"] > tb["t"]["B"]
    assert tb["t"]["C"] > tb["t"]["A"]
    assert per_topic(base, q)["t"]["auroc_eligible_vs_excluded_mean"] == 0.5
    assert per_topic(tb, q)["t"]["auroc_eligible_vs_excluded_mean"] == 1.0
    st = {x: KEYS["status_items_left"](c) for x, c in cnt.items()}
    assert st["A"] > st["B"]                                                   # 1 item vs 3 items blocking


def test_mean_ci_and_paired_test_are_deterministic():
    d = [0.1, -0.05, 0.2, 0.0, 0.15, 0.05, -0.1, 0.3]
    assert mean_ci(d, 500, 1) == mean_ci(d, 500, 1)
    lo, hi = mean_ci(d, 500, 1)
    assert lo <= sum(d) / len(d) <= hi
    a = {f"t{i}": {"m": 0.5} for i in range(8)}
    b = {f"t{i}": {"m": 0.5 + x} for i, x in enumerate(d)}
    r1, r2 = paired_test(a, b, "m", 300, 7), paired_test(a, b, "m", 300, 7)
    assert r1 == r2 and r1["topics"] == 8 and r1["topics_equal"] == 1
    assert r1["diff_mean"] == pytest.approx(sum(d) / 8, abs=1e-4)
    assert paired_test(a, {**b, "t0": {"m": None}}, "m", 100)["topics"] == 7   # undefined topics dropped


def test_sign_flip_exact_and_sign_test():
    # all 5 differences positive and equal: only the all-plus and all-minus flips reach |sum| -> 2/32
    assert sign_flip_p([1, 1, 1, 1, 1]) == pytest.approx(2 / 32)
    assert sign_flip_p([1, -1]) == pytest.approx(1.0)
    assert sign_flip_p([]) == 1.0
    assert sign_test_p([1, 1, 1, 1, 1]) == pytest.approx(2 / 32)
    assert sign_test_p([1, -1, 0]) == pytest.approx(1.0)
    mc = sign_flip_p([0.3, 0.1, 0.2] * 9, exact_max=5, n_mc=20_000, seed=3)   # Monte Carlo branch
    assert mc == sign_flip_p([0.3, 0.1, 0.2] * 9, exact_max=5, n_mc=20_000, seed=3) and mc < 0.001


def test_tie_profile_and_gap_decomposition_sum_to_auroc_difference():
    q = {"A": 2, "B": 2, "C": 1, "D": 1, "E": 0}
    a = {"A": -1.0, "B": 0.5, "C": -1.0, "D": -1.0, "E": -1.0}
    b = {"A": -0.4, "B": 0.5, "C": -1.6, "D": -0.2, "E": -1.0}
    tp = tie_profile(a, q)
    assert tp["distinct"] == 2 and tp["largest_group_share"] == pytest.approx(0.8)
    assert tp["largest_group_labels"] == {0: 1, 1: 2, 2: 1}
    dec = auroc_gap_decomposition({"t": auroc_cross(a, b, q)})
    pa = per_topic({"t": a}, {"t": q})["t"]["auroc_eligible_vs_excluded_mean"]
    pb = per_topic({"t": b}, {"t": q})["t"]["auroc_eligible_vs_excluded_mean"]
    assert dec["pairs"] == 4 and dec["total_difference"] == pytest.approx(pb - pa, abs=1e-4)
    cell = {(c["a"], c["b"]): c["pairs"] for c in dec["cells"]}
    assert cell[("tie", "win")] == 1 and cell[("tie", "loss")] == 1 and cell[("win", "win")] == 2


def test_ours_then_linear_float_matches_tuple_key_and_keeps_defaults():
    from ctm.judge.ranking import SCORINGS, ours_then_linear_score

    cases = [
        [("inclusion", "met"), ("exclusion", "met")],                                   # ruled out, frac 1
        [("inclusion", "unknown"), ("exclusion", "not_met")],                           # candidate, frac 0
        [("inclusion", "met"), ("inclusion", "not_met"), ("exclusion", "met")],         # two failure types
        [("inclusion", "met"), ("inclusion", "not_met")],
        [("inclusion", "met"), ("inclusion", "unknown")],                               # 1/2
        [("inclusion", "met"), ("inclusion", "met"), ("inclusion", "unknown"), ("inclusion", "unknown")],  # 2/4
        [("inclusion", "met")],
        [("exclusion", "met")],                                                         # no inclusion, ruled out
    ]
    fl = [ours_then_linear_score(v) for v in cases]
    tk = [KEYS["ours_then_linear"](pair_counts(v)) for v in cases]
    for i in range(len(cases)):
        for j in range(len(cases)):
            assert (fl[i] < fl[j]) == (tk[i] < tk[j]) and (fl[i] == fl[j]) == (tk[i] == tk[j])
    assert fl[0] < fl[1]                                     # ruled out below every candidate, by a full unit
    assert fl[1] - fl[0] > 0.9
    assert SCORINGS["ours"] is ours_score and SCORINGS["trialgpt_linear"] is trialgpt_linear_score


def test_trec_rank_score_default_scorings_unchanged():
    import importlib.util
    from pathlib import Path

    spec = importlib.util.spec_from_file_location("trec_rank", Path(__file__).resolve().parents[2] / "scripts" / "trec_rank.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.DEFAULT_SCORINGS == "trialgpt_linear,ours"


def test_status_keys_order_tiers_first():
    elig = pair_counts([("inclusion", "met"), ("exclusion", "not_met")])
    poss = pair_counts([("inclusion", "met"), ("exclusion", "unknown")])
    out1 = pair_counts([("inclusion", "met")] * 5 + [("exclusion", "met")])
    out2 = pair_counts([("inclusion", "not_met"), ("exclusion", "met")])
    for k in ("status_items_left", "status_items_left_then_linear"):
        assert KEYS[k](elig) > KEYS[k](poss) > KEYS[k](out1) > KEYS[k](out2)
    # ours ties eligible and possible-with-exclusion-unknown (both frac 1)
    assert KEYS["ours"](elig) == KEYS["ours"](poss)
    assert evaluate({"t": {"x": 1.0}}, {"t": {"x": 2}})["topics"] == 1
