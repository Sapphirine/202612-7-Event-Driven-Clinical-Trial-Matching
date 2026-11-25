"""Serving order for the live demo (the stream asks far more than one GPU can answer).

1. ``latest_only``: per (patient, criterion) only the newest request matters. Facts only
   grow, so an older request's facts are a subset of the newer one's and its answer would
   be replaced anyway.
2. ``prioritise``: pairs closest to a decision first. ``blocking`` (failed + pending
   criteria of the pair, from ``pair_status``) ascending, so "one item left" pairs are
   answered before pairs with many open items; ties: fewer requests of the same pair in
   the queue, then newest first. Without pair information, the number of pending text
   requests of the pair in the queue stands in for ``blocking``.
"""
from __future__ import annotations

from collections import Counter
from typing import Iterable, Mapping

from .contract import JudgeRequest


def latest_only(reqs: Iterable[JudgeRequest]) -> list[JudgeRequest]:
    best: dict[tuple[str, str], JudgeRequest] = {}
    for r in reqs:
        k = (r.patient_id, r.criterion_id)
        if k not in best or r.ts >= best[k].ts:
            best[k] = r
    return list(best.values())


def prioritise(reqs: Iterable[JudgeRequest],
               pair_blocking: Mapping[tuple[str, str], int] | None = None) -> list[JudgeRequest]:
    reqs = list(reqs)
    pending = Counter((r.patient_id, r.trial_id) for r in reqs)

    def key(r: JudgeRequest):
        pair = (r.patient_id, r.trial_id)
        b = pair_blocking.get(pair) if pair_blocking else None
        if b is None:
            b = pending[pair]
        return (b, pending[pair], -r.ts, r.request_id)

    return sorted(reqs, key=key)
