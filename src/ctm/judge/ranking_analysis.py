"""Paired comparison of trial scorings and tie diagnostics (TREC Clinical Trials evaluation).

Companion to :mod:`ctm.judge.ranking`; used by ``scripts/trec_scoring_analysis.py``.

* :func:`pair_counts` - the criterion verdicts of one (patient, trial) pair as counts, with the fields the
  scorings need (``frac``, ``failed``, ``pending``, ``tier``, ``blocking``, as ``ctm.match.trial``).
* Lexicographic scorings (``KEYS``): a scoring is a key function on the counts; keys are compared as tuples.
  :func:`keys_to_scores` turns keys into floats by a dense rank over ALL pairs, so every metric in
  :mod:`ctm.judge.ranking` (including the pooled AUROC) sees exactly the tuple order and its ties.
* :func:`paired_test` - per-topic differences of one metric between two scorings: mean, paired bootstrap
  percentile interval over topics, exact sign-flip permutation p-value (Monte Carlo above ``exact_max``
  topics), two-sided sign test.
* :func:`tie_profile` and :func:`auroc_cross` - how many distinct score values and how large the tie groups
  are, and where two scorings disagree on eligible-vs-excluded pairs.
"""
from __future__ import annotations

import math
import random
from collections import Counter
from typing import Callable, Iterable, Sequence

from .ranking import ours_score, trialgpt_linear_score


def pair_counts(verdicts: Iterable[tuple[str, str]]) -> dict:
    vs = list(verdicts)
    c = Counter()
    for k, v in vs:
        c[(k[:3], v if v in ("met", "not_met") else "unknown")] += 1
    inc_met, inc_not, inc_unk = c[("inc", "met")], c[("inc", "not_met")], c[("inc", "unknown")]
    exc_met, exc_not, exc_unk = c[("exc", "met")], c[("exc", "not_met")], c[("exc", "unknown")]
    n_inc = inc_met + inc_not + inc_unk
    failed = inc_not + exc_met
    pending = inc_unk + exc_unk
    return {"inc_met": inc_met, "inc_not": inc_not, "inc_unk": inc_unk, "exc_met": exc_met, "exc_not": exc_not,
            "exc_unk": exc_unk, "frac": inc_met / n_inc if n_inc else 0.0, "failed": failed, "pending": pending,
            "blocking": failed + pending, "tier": 0 if failed else 1 if pending else 2,
            "ours": ours_score(vs), "linear": trialgpt_linear_score(vs)}


# Scorings as key functions of pair_counts(); fixed before the candidates were evaluated
# (data/processed/judge/trec2021/scoring_candidates_prereg.json).
KEYS: dict[str, Callable[[dict], tuple]] = {
    "ours": lambda c: (c["ours"],),
    "trialgpt_linear": lambda c: (c["linear"],),
    "ours_then_linear": lambda c: (c["ours"], c["linear"]),
    "ours_then_frac": lambda c: (c["ours"], c["frac"]),
    "status_items_left": lambda c: (c["tier"], -c["blocking"]),
    "status_items_left_then_linear": lambda c: (c["tier"], -c["blocking"], c["linear"]),
}
BASELINES = ("ours", "trialgpt_linear")
CANDIDATES = ("ours_then_linear", "ours_then_frac", "status_items_left", "status_items_left_then_linear")

# Not candidates: steps used only to explain the difference between ``ours`` and ``trialgpt_linear``.
# ours -> ours_then_frac (order the ruled-out block by the inclusion fraction) -> ours_then_linear_exact (also
# subtract 1 per failure type, i.e. the linear score with an exact fraction) -> ours_then_linear (the 1e-9 in the
# linear score's denominator, which among equal fractions puts the trial with more inclusion criteria first).
DIAGNOSTIC_KEYS: dict[str, Callable[[dict], tuple]] = {
    "ours_then_linear_exact": lambda c: (c["ours"], c["frac"] - (c["inc_not"] > 0) - (c["exc_met"] > 0)),
}


def keys_to_scores(keys: dict[str, dict[str, tuple]]) -> dict[str, dict[str, float]]:
    """keys[topic][trial] = tuple -> float scores with the same order and ties over all pairs (dense rank)."""
    rank = {k: float(i) for i, k in enumerate(sorted({k for d in keys.values() for k in d.values()}))}
    return {t: {x: rank[k] for x, k in d.items()} for t, d in keys.items()}


def mean_ci(diffs: Sequence[float], n_boot: int = 2000, seed: int = 6893, level: float = 0.95) -> list[float]:
    """Percentile bootstrap interval of the mean (same quantile convention as ranking.bootstrap_ci)."""
    rng = random.Random(seed)
    n = len(diffs)
    means = sorted(sum(diffs[rng.randrange(n)] for _ in range(n)) / n for _ in range(n_boot))
    lo, hi = (1 - level) / 2, 1 - (1 - level) / 2
    return [means[int(lo * (n_boot - 1))], means[int(hi * (n_boot - 1))]]


def sign_flip_p(diffs: Sequence[float], exact_max: int = 22, n_mc: int = 200_000, seed: int = 6893) -> float:
    """Two-sided p-value of the mean difference under random sign flips (paired permutation test)."""
    import numpy as np

    d = np.asarray(diffs, dtype=float)
    n = len(d)
    if n == 0:
        return 1.0
    obs = abs(d.sum()) - 1e-12
    if n <= exact_max:
        total, hit, chunk = 1 << n, 0, 1 << 16
        bits = np.arange(n)
        for start in range(0, total, chunk):
            idx = np.arange(start, min(start + chunk, total), dtype=np.int64)
            s = ((idx[:, None] >> bits) & 1) * 2 - 1
            hit += int((np.abs(s @ d) >= obs).sum())
        return hit / total
    rng = np.random.default_rng(seed)
    s = rng.integers(0, 2, size=(n_mc, n)) * 2 - 1
    return float((np.abs(s @ d) >= obs).sum() + 1) / (n_mc + 1)


def sign_test_p(diffs: Sequence[float], tol: float = 1e-12) -> float:
    pos = sum(x > tol for x in diffs)
    neg = sum(x < -tol for x in diffs)
    n = pos + neg
    if n == 0:
        return 1.0
    k = min(pos, neg)
    return min(1.0, 2 * sum(math.comb(n, i) for i in range(k + 1)) / 2 ** n)


def paired_test(per_a: dict[str, dict], per_b: dict[str, dict], metric: str, n_boot: int = 2000,
                seed: int = 6893, topics: Iterable[str] | None = None) -> dict:
    """Difference b - a of one per-topic metric over the topics where both are defined."""
    ts = sorted(topics if topics is not None else per_a)
    ts = [t for t in ts if t in per_a and t in per_b and per_a[t].get(metric) is not None
          and per_b[t].get(metric) is not None]
    d = [per_b[t][metric] - per_a[t][metric] for t in ts]
    if not d:
        return {"topics": 0}
    return {"topics": len(d), "a_mean": round(sum(per_a[t][metric] for t in ts) / len(ts), 4),
            "b_mean": round(sum(per_b[t][metric] for t in ts) / len(ts), 4),
            "diff_mean": round(sum(d) / len(d), 4), "ci95": [round(x, 4) for x in mean_ci(d, n_boot, seed)],
            "topics_b_better": sum(x > 1e-12 for x in d), "topics_a_better": sum(x < -1e-12 for x in d),
            "topics_equal": sum(abs(x) <= 1e-12 for x in d),
            "p_sign_flip": round(sign_flip_p(d), 5), "p_sign_test": round(sign_test_p(d), 5),
            "per_topic": {t: round(x, 4) for t, x in zip(ts, d)}}


def tie_profile(scores: dict[str, float], labels: dict[str, int]) -> dict:
    """Distinct values, the largest tie group and its labels, for one topic."""
    xs = [x for x in scores if x in labels]
    groups = Counter(scores[x] for x in xs)
    top_val, top_n = max(groups.items(), key=lambda kv: (kv[1], kv[0]))
    return {"n": len(xs), "distinct": len(groups), "largest_group_share": top_n / len(xs) if xs else None,
            "largest_group_value": top_val,
            "largest_group_labels": dict(sorted(Counter(labels[x] for x in xs if scores[x] == top_val).items())),
            "pairs_in_groups_of_2plus": sum(n for n in groups.values() if n > 1) / len(xs) if xs else None}


WIN, TIE, LOSS = "win", "tie", "loss"


def _cmp(p: float, n: float) -> str:
    return WIN if p > n else TIE if p == n else LOSS


def auroc_cross(a: dict[str, float], b: dict[str, float], labels: dict[str, int], pos_label: int = 2,
                neg_labels: tuple[int, ...] = (1,)) -> Counter:
    """Over all (positive, negative) pairs of one topic: (outcome under a, outcome under b) counts."""
    pos = [x for x in a if labels.get(x) == pos_label]
    neg = [x for x in a if labels.get(x) in neg_labels]
    out = Counter()
    for p in pos:
        for n in neg:
            out[(_cmp(a[p], a[n]), _cmp(b[p], b[n]))] += 1
    return out


VAL = {WIN: 1.0, TIE: 0.5, LOSS: 0.0}


def auroc_gap_decomposition(per_topic_cross: dict[str, Counter]) -> dict:
    """Split the topic-mean AUROC difference (b - a) into the cells (outcome a, outcome b).

    Each cell contributes (value_b - value_a) x count / pairs_in_topic, averaged over topics; the cells sum to
    the topic-mean difference exactly. Also the pooled pair counts per cell."""
    ts = [t for t, c in per_topic_cross.items() if sum(c.values())]
    contrib, counts = Counter(), Counter()
    for t in ts:
        c = per_topic_cross[t]
        n = sum(c.values())
        for cell, k in c.items():
            contrib[cell] += (VAL[cell[1]] - VAL[cell[0]]) * k / n / len(ts)
            counts[cell] += k
    cells = [(x, y) for x in (WIN, TIE, LOSS) for y in (WIN, TIE, LOSS)]
    return {"topics": len(ts), "pairs": sum(counts.values()),
            "cells": [{"a": x, "b": y, "pairs": counts[(x, y)], "contribution": round(contrib[(x, y)], 4)}
                      for x, y in cells],
            "total_difference": round(sum(contrib.values()), 4)}


__all__ = ["BASELINES", "CANDIDATES", "DIAGNOSTIC_KEYS", "KEYS", "auroc_cross", "auroc_gap_decomposition", "keys_to_scores",
           "mean_ci", "pair_counts", "paired_test", "sign_flip_p", "sign_test_p", "tie_profile"]
