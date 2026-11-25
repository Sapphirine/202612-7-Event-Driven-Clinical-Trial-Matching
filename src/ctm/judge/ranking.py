"""Trial-level aggregation of criterion verdicts and ranking metrics (TREC Clinical Trials evaluation).

Aggregations (criterion verdicts are ours: met / not_met / unknown, on the criterion TEXT):

* :func:`trialgpt_linear_score` - the criterion-count part of TrialGPT-Ranking ("matching score", as in the
  TrialGPT repository's ``trialgpt_ranking/rank_results.py``, reproduced from that code, not from a file in
  this project): ``included / (included + not_included + no_info_inclusion)``, minus 1 if any inclusion is
  not met, minus 1 if any exclusion is met. Our verdicts map to theirs as inclusion met -> included, not_met
  -> not included, unknown -> not enough information; exclusion met -> excluded. TrialGPT's full ranking
  score ADDS an LLM aggregation step (relevance + eligibility scores from a second prompt), which we do not
  run; so this is TrialGPT's aggregation without its LLM part.
* :func:`ours_score` - ours: a trial that any answer rules out (inclusion not_met or exclusion met) gets -1;
  otherwise the share of inclusion criteria answered met (unknown counts as not met).

Metrics, per topic, then averaged over topics (as TREC / TrialGPT report them):

* NDCG@k with linear gains = the qrel label (0 not relevant, 1 excluded, 2 eligible; trec_eval's
  ``ndcg_cut``), and P@k (relevance =
  label 2 "eligible", and separately label >= 1). Ties in the score are handled **tie-aware**: the expected
  value over all orders of tied trials (a tied block contributes its mean gain at each of its positions;
  McSherry & Najork 2008), so the result does not depend on an arbitrary tie-break.
* AUROC of the score for eligible (2) vs excluded (1), and eligible (2) vs not eligible (0 or 1); ties count 1/2.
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
    nd, p2, p1, au21, au2r = [], [], [], [], []
    pool_pos, pool_ex, pool_rest = [], [], []
    for t, sc in scores.items():
        q = qrels.get(t, {})
        pairs = [(sc[x], q[x]) for x in sc if x in q]
        if not pairs:
            continue
        nd.append(ndcg_at_k(pairs, k))
        p2.append(precision_at_k([(s, 1.0 if g == 2 else 0.0) for s, g in pairs], k))
        p1.append(precision_at_k([(s, 1.0 if g >= 1 else 0.0) for s, g in pairs], k))
        pos = [s for s, g in pairs if g == 2]
        ex = [s for s, g in pairs if g == 1]
        rest = [s for s, g in pairs if g != 2]
        a = auroc(pos, ex)
        if a is not None:
            au21.append(a)
        a = auroc(pos, rest)
        if a is not None:
            au2r.append(a)
        pool_pos += pos
        pool_ex += ex
        pool_rest += rest
    mean = lambda xs: round(sum(xs) / len(xs), 4) if xs else None  # noqa: E731
    return {"topics": len(nd), f"ndcg@{k}": mean(nd), f"p@{k}_eligible": mean(p2), f"p@{k}_relevant": mean(p1),
            "auroc_eligible_vs_excluded_mean": mean(au21), "auroc_eligible_vs_rest_mean": mean(au2r),
            "auroc_eligible_vs_excluded_pooled": round(auroc(pool_pos, pool_ex), 4) if pool_pos and pool_ex else None,
            "n_pairs": len(pool_pos) + len(pool_rest)}


__all__ = ["auroc", "evaluate", "ndcg_at_k", "ours_score", "precision_at_k", "trialgpt_linear_score"]
