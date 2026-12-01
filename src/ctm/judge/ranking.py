"""Trial-level aggregation of criterion verdicts and ranking metrics (TREC Clinical Trials evaluation).

Checked (2026-11-25, read-only) against the public TrialGPT repository (github.com/ncbi-nlp/TrialGPT:
``trialgpt_matching/TrialGPT.py``, ``trialgpt_ranking/rank_results.py``, ``trialgpt_ranking/TrialGPT.py``)
and the paper (Jin et al., Nature Communications 2024, PMC11574183, Methods "Evaluation settings").

Aggregations (criterion verdicts are ours: met / not_met / unknown, on the criterion TEXT):

* :func:`trialgpt_linear_score` - TrialGPT's "matching score" (``get_matching_score`` in rank_results.py):
  ``included / (included + not_included + not_enough_info_inclusion + 1e-9)``, minus 1 if any inclusion is
  "not included", minus 1 if any exclusion is "excluded"; "not applicable" inclusions are left out of the
  fraction; exclusion labels other than "excluded" have no effect. Our verdicts map as: inclusion met ->
  included, not_met -> not included, unknown -> not enough information; exclusion met -> excluded, not_met /
  unknown -> no effect. Lost: our judge has no "not applicable", so an inclusion TrialGPT would call not
  applicable (left out of the denominator) comes back as unknown (counted) or not_met (-1).
  TrialGPT's FINAL ranking score is ``matching score + (relevance_score_R + eligibility_score_E) / 100``,
  where R (0..100) and E (-R..R) come from a second GPT-4 prompt ("LLM aggregation") that sees the note, the
  trial title, target conditions and summary, and the criterion-level predictions. We do not run that step,
  so this is TrialGPT's linear part only, not its full ranking.
* :func:`ours_score` - ours: a trial that any answer rules out (inclusion not_met or exclusion met) gets -1;
  otherwise the share of inclusion criteria answered met (unknown counts as not met).
* :func:`ours_then_linear_score` - ours as the primary key, ties broken by the linear score (selectable by name
  in ``SCORINGS``; see docs/results/15_trec2021_ranking.md section 7 for why).

Metrics, per topic, then averaged over topics:

* NDCG@k with linear gains = the label r (0 irrelevant or unlabeled, 1 ineligible, 2 eligible), as the paper's
  DCG formula (trec_eval's ``ndcg_cut`` does the same).
* P@k as the paper defines it: ``sum of r over the top k / (max R x k)`` with max R = 2, i.e. graded
  (``p@k_trialgpt``). Also two binary variants (relevant = label 2; relevant = label >= 1) for reference.
* Ties in the score are handled **tie-aware**: the expected value over all orders of tied trials (a tied block
  contributes its mean gain at each of its positions; McSherry & Najork 2008).
* AUROC: the paper reports AUROC "for excluding ineligible clinical trials" as a binary task but does not say
  which classes; we report three variants: eligible (2) vs ineligible (1); eligible vs the rest; and ineligible
  (1) vs the rest with the score negated (low score = excluded). Ties count 1/2.
* Unlabeled pairs are not used (the paper: "Patient-trial pairs with unlabeled eligibility are not included").
"""
from __future__ import annotations

import math
from typing import Iterable, Sequence

EPS = 1e-9


def trialgpt_linear_score(verdicts: Iterable[tuple[str, str]]) -> float:
    """verdicts: (kind, verdict) for every judged criterion of the trial."""
    inc = {"met": 0, "not_met": 0, "unknown": 0}
    exc_met = 0
    for kind, v in verdicts:
        if kind == "inclusion":
            inc[v if v in inc else "unknown"] += 1
        elif v == "met":
            exc_met += 1
    s = inc["met"] / (inc["met"] + inc["not_met"] + inc["unknown"] + EPS)
    if inc["not_met"] > 0:
        s -= 1
    if exc_met > 0:
        s -= 1
    return s


def ours_score(verdicts: Iterable[tuple[str, str]]) -> float:
    vs = list(verdicts)
    if any((k == "inclusion" and v == "not_met") or (k == "exclusion" and v == "met") for k, v in vs):
        return -1.0
    inc = [v for k, v in vs if k == "inclusion"]
    return sum(v == "met" for v in inc) / len(inc) if inc else 0.0


def ours_then_linear_score(verdicts: Iterable[tuple[str, str]]) -> float:
    """Ours as the primary key, ties broken by the TrialGPT linear score (lexicographic, as one float).

    Every pair our score rules out stays below every pair it does not. The linear score alone gives the same
    order, but only by a margin of about 1e-9 in one case: a pair ruled out only by an exclusion, with all
    inclusions met, scores 1 / (1 + 1e-9) - 1 there, just below a candidate with no inclusion met (0). Within
    the ruled-out block and within equal fractions the linear score decides. A not-ruled-out pair's linear
    score is its inclusion fraction (>= 0); a ruled-out pair's linear score is < 0, so shifting it down by 1
    keeps the blocks apart by a full unit without any scaling."""
    vs = list(verdicts)
    lin = trialgpt_linear_score(vs)
    return lin - 1.0 if ours_score(vs) == -1.0 else lin


SCORINGS = {"ours": ours_score, "trialgpt_linear": trialgpt_linear_score, "ours_then_linear": ours_then_linear_score}


def _tied_blocks(scored: Sequence[tuple[float, float]]) -> list[list[float]]:
    """Gains grouped into blocks of equal score, best score first."""
    blocks: list[list[float]] = []
    last = None
    for s, g in sorted(scored, key=lambda x: -x[0]):
        if last is None or s != last:
            blocks.append([])
            last = s
        blocks[-1].append(g)
    return blocks


def _expected_at_k(scored: Sequence[tuple[float, float]], k: int, weight) -> float:
    """Sum over positions i < k of weight(i) x expected gain at i (tie-aware)."""
    total, pos = 0.0, 0
    for block in _tied_blocks(scored):
        mean = sum(block) / len(block)
        for _ in block:
            if pos >= k:
                return total
            total += weight(pos) * mean
            pos += 1
    return total


def ndcg_at_k(scored: Sequence[tuple[float, float]], k: int = 10) -> float:
    """scored: (score, gain). Gain = the label itself (linear, as trec_eval's ndcg_cut); tie-aware."""
    disc = lambda i: 1.0 / math.log2(i + 2)  # noqa: E731
    gains = [(s, float(g)) for s, g in scored]
    ideal = sorted((g for _, g in gains), reverse=True)[:k]
    idcg = sum(g * disc(i) for i, g in enumerate(ideal))
    if idcg == 0:
        return 0.0
    return _expected_at_k(gains, k, disc) / idcg


def precision_at_k(scored: Sequence[tuple[float, float]], k: int = 10) -> float:
    """scored: (score, relevant 0/1). Tie-aware; the denominator is k (as trec_eval)."""
    return _expected_at_k(scored, k, lambda i: 1.0) / k


def auroc(pos: Sequence[float], neg: Sequence[float]) -> float | None:
    """P(score of a random positive > score of a random negative), ties count 1/2."""
    if not pos or not neg:
        return None
    win = 0.0
    for p in pos:
        for n in neg:
            win += 1.0 if p > n else 0.5 if p == n else 0.0
    return win / (len(pos) * len(neg))


def evaluate(scores: dict[str, dict[str, float]], qrels: dict[str, dict[str, int]], k: int = 10) -> dict:
    """scores[topic][trial] = score; qrels[topic][trial] = label. Only trials with both are used.

    Per-topic NDCG@k / P@k averaged over topics; AUROC per topic averaged over topics that have both
    classes, and pooled over all pairs."""
    per = per_topic(scores, qrels, k)
    out: dict = {"topics": len(per), "n_pairs": sum(v["_n"] for v in per.values())}
    for m in METRICS(k):
        xs = [v[m] for v in per.values() if v.get(m) is not None]
        out[m] = round(sum(xs) / len(xs), 4) if xs else None
    pool_pos, pool_ex = [], []
    for t, sc in scores.items():
        q = qrels.get(t, {})
        pool_pos += [sc[x] for x in sc if q.get(x) == 2]
        pool_ex += [sc[x] for x in sc if q.get(x) == 1]
    out["auroc_eligible_vs_excluded_pooled"] = round(auroc(pool_pos, pool_ex), 4) if pool_pos and pool_ex else None
    return out


def METRICS(k: int = 10) -> tuple[str, ...]:
    return (f"ndcg@{k}", f"p@{k}_trialgpt", f"p@{k}_eligible", f"p@{k}_relevant", "auroc_eligible_vs_excluded_mean",
            "auroc_eligible_vs_rest_mean", "auroc_excluded_vs_rest_mean")


def per_topic(scores: dict[str, dict[str, float]], qrels: dict[str, dict[str, int]], k: int = 10) -> dict[str, dict]:
    """Every metric for every topic that has at least one labelled trial (None where undefined)."""
    out = {}
    for t, sc in scores.items():
        q = qrels.get(t, {})
        pairs = [(sc[x], q[x]) for x in sc if x in q]
        if not pairs:
            continue
        pos = [s for s, g in pairs if g == 2]
        ex = [s for s, g in pairs if g == 1]
        rest2 = [s for s, g in pairs if g != 2]
        rest1 = [-s for s, g in pairs if g != 1]
        out[t] = {"_n": len(pairs), f"ndcg@{k}": ndcg_at_k(pairs, k),
                  f"p@{k}_trialgpt": precision_at_k([(s, g / 2.0) for s, g in pairs], k),
                  f"p@{k}_eligible": precision_at_k([(s, 1.0 if g == 2 else 0.0) for s, g in pairs], k),
                  f"p@{k}_relevant": precision_at_k([(s, 1.0 if g >= 1 else 0.0) for s, g in pairs], k),
                  "auroc_eligible_vs_excluded_mean": auroc(pos, ex), "auroc_eligible_vs_rest_mean": auroc(pos, rest2),
                  "auroc_excluded_vs_rest_mean": auroc([-s for s in ex], rest1)}
    return out


def bootstrap_ci(per: dict[str, dict], k: int = 10, n_boot: int = 2000, seed: int = 6893,
                 level: float = 0.95) -> dict[str, list[float] | None]:
    """Percentile bootstrap over topics (topics resampled with replacement) for each topic-mean metric."""
    import random

    rng = random.Random(seed)
    topics = sorted(per)
    out: dict[str, list[float] | None] = {}
    if not topics:
        return out
    lo_q, hi_q = (1 - level) / 2, 1 - (1 - level) / 2
    for m in METRICS(k):
        vals = [per[t][m] for t in topics]
        if all(v is None for v in vals):
            out[m] = None
            continue
        means = []
        for _ in range(n_boot):
            xs = [vals[rng.randrange(len(vals))] for _ in vals]
            xs = [x for x in xs if x is not None]
            if xs:
                means.append(sum(xs) / len(xs))
        means.sort()
        out[m] = [round(means[int(lo_q * (len(means) - 1))], 4), round(means[int(hi_q * (len(means) - 1))], 4)]
    return out


__all__ = ["METRICS", "SCORINGS", "auroc", "bootstrap_ci", "evaluate", "ndcg_at_k", "ours_score",
           "ours_then_linear_score", "per_topic", "precision_at_k", "trialgpt_linear_score"]
