"""Trial aggregation and ranking metrics (ctm.judge.ranking), small hand-made cases including ties."""
from __future__ import annotations

import math

import pytest

from ctm.judge.ranking import auroc, evaluate, ndcg_at_k, ours_score, precision_at_k, trialgpt_linear_score


def test_trialgpt_linear_score():
    v = [("inclusion", "met"), ("inclusion", "met"), ("inclusion", "unknown"), ("exclusion", "not_met")]
    assert trialgpt_linear_score(v) == pytest.approx(2 / 3)
    assert trialgpt_linear_score(v + [("inclusion", "not_met")]) == pytest.approx(2 / 4 - 1)
    assert trialgpt_linear_score(v + [("exclusion", "met")]) == pytest.approx(2 / 3 - 1)
    assert trialgpt_linear_score(v + [("inclusion", "not_met"), ("exclusion", "met")]) == pytest.approx(2 / 4 - 2)
    assert trialgpt_linear_score([("exclusion", "not_met")]) == pytest.approx(0.0)       # no inclusion criteria


def test_ours_score():
    assert ours_score([("inclusion", "met"), ("inclusion", "unknown"), ("exclusion", "not_met")]) == 0.5
    assert ours_score([("inclusion", "met"), ("exclusion", "met")]) == -1.0
    assert ours_score([("inclusion", "not_met")]) == -1.0
    assert ours_score([("exclusion", "unknown")]) == 0.0


def test_ndcg_no_ties():
    # labels in ranked order 2, 0, 1 ; ideal 2, 1, 0
    scored = [(3, 2), (2, 0), (1, 1)]
    dcg = 2 / math.log2(2) + 0 + 1 / math.log2(4)
    idcg = 2 / math.log2(2) + 1 / math.log2(3)
    assert ndcg_at_k(scored, 10) == pytest.approx(dcg / idcg)
    assert ndcg_at_k([(1, 0), (0, 0)], 10) == 0.0                 # no relevant trial
    assert ndcg_at_k(scored, 1) == pytest.approx(1.0)              # cut at 1: the best is first


def test_ndcg_and_precision_ties_are_order_free():
    # two trials tied at the top: one eligible (2), one not (0); expected value = average of both orders
    a = [(1, 2), (1, 0)]
    b = [(1, 0), (1, 2)]
    assert ndcg_at_k(a, 1) == ndcg_at_k(b, 1) == pytest.approx(0.5)
    assert precision_at_k([(1, 1.0), (1, 0.0)], 1) == pytest.approx(0.5)
    # P@2 over 3 trials all tied, one relevant: 2 x (1/3) / 2
    assert precision_at_k([(0, 1.0), (0, 0.0), (0, 0.0)], 2) == pytest.approx(1 / 3)
    full = [(1, 2), (1, 0), (0, 1)]
    o1 = (2 / 1 + 0 / math.log2(3) + 1 / 2)
    o2 = (0 / 1 + 2 / math.log2(3) + 1 / 2)
    idcg = 2 / 1 + 1 / math.log2(3)
    assert ndcg_at_k(full, 10) == pytest.approx((o1 + o2) / 2 / idcg)


def test_auroc_with_ties():
    assert auroc([3, 2], [1, 0]) == 1.0
    assert auroc([1], [1]) == 0.5
    assert auroc([2, 1], [1, 0]) == pytest.approx((1 + 1 + 0.5 + 1) / 4)
    assert auroc([], [1]) is None


def test_evaluate_averages_topics_and_skips_unjudged():
    scores = {"t1": {"A": 2.0, "B": 1.0, "C": 0.0, "X": 5.0}, "t2": {"D": 0.0, "E": 0.0}}
    qrels = {"t1": {"A": 2, "B": 1, "C": 0}, "t2": {"D": 2, "E": 1}}
    r = evaluate(scores, qrels, k=10)
    assert r["topics"] == 2 and r["n_pairs"] == 5                      # X has no label: ignored
    assert r["ndcg@10"] == pytest.approx((1.0 + ndcg_at_k([(0, 2), (0, 1)], 10)) / 2, abs=1e-4)
    assert r["auroc_eligible_vs_excluded_mean"] == pytest.approx((1.0 + 0.5) / 2)
    assert r["p@10_eligible"] == pytest.approx((1 / 10 + 1 / 10) / 2)


def test_trec_split_criteria_like_trialgpt():
    import importlib.util
    from pathlib import Path

    spec = importlib.util.spec_from_file_location("trec_rank", Path(__file__).resolve().parents[2] / "scripts" / "trec_rank.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    inc = "inclusion criteria: \n\n Age 18 or older \n\n ok \n\n Histologically confirmed cancer \n\n "
    assert mod.split_criteria(inc, "inclusion") == ["Age 18 or older", "Histologically confirmed cancer"]
    exc = ": \n\n Pregnancy \n\n Exclusion Criteria: \n\n Prior chemotherapy"
    assert mod.split_criteria(exc, "exclusion") == ["Pregnancy", "Prior chemotherapy"]
