"""A stream tracer that also records the fact view of every judge request (read-only).

Used by ``jobs/10_judge_requests.py`` to regenerate the R4 judge requests with what a
judge would see. Subclasses :class:`ctm.stream.session.Tracer` and calls it first,
so the engine-side behaviour and the ``facts_hash`` are exactly the stream's.
"""
from __future__ import annotations

import hashlib
import json
import random

from ctm.state.timeutil import DAY
from ctm.stream.session import Tracer

from .facts import fact_view


def _h64(s: str) -> int:
    return int.from_bytes(hashlib.sha1(s.encode()).digest()[:8], "big")


def content_hash(view: dict) -> int:
    """Patient-independent hash of the facts (no event ids, absolute times, no demographics)."""
    return _h64(json.dumps([view["items"], view.get("deceased_at")], sort_keys=True, separators=(",", ":")))


def question_hash(view: dict, t: int) -> int:
    """Everything the model sees: facts with times relative to the request time (days), age, sex."""
    from ctm.state import to_epoch

    def rel(s):
        return None if s is None else (t - to_epoch(s)) // DAY

    items = []
    for it in view["items"]:
        x = {"key": it["key"]}
        if "periods" in it:
            x["p"] = [[rel(a), rel(b)] for a, b in it["periods"]]
        elif "results" in it:
            x["r"] = [[rel(r[0]), *r[1:]] for r in it["results"]]
        else:
            x["t"] = [rel(s) for s in it["times"]]
        items.append(x)
    p = view["patient"]
    return _h64(json.dumps([items, p.get("age_years"), p.get("sex"), rel(view.get("deceased_at"))],
                           sort_keys=True, separators=(",", ":")))


class ViewTracer(Tracer):
    """Records ``(cid, facts_hash, n_facts, content_hash, question_hash, trigger, view|None, t, nct)``
    per judge request in ``self.records``; the view is kept for a random ``sample_rate`` share."""

    def __init__(self, judge_hash: bool = True, sample_rate: float = 0.0, seed: int = 6893):
        super().__init__(judge_hash)
        self.records: list[tuple] = []
        self.sample_rate = sample_rate
        self._rng = random.Random(seed)
        self._memo: dict[tuple[str, str], tuple[int, int, dict]] = {}

    def on_evaluate(self, eng, pid, cid, t, trig, old, new) -> None:
        n_before = len(self.judge)
        super().on_evaluate(eng, pid, cid, t, trig, old, new)
        if len(self.judge) == n_before:
            return  # not a text criterion
        _, nct, _, _, _, fh = self.judge[-1]
        crit = eng.index.criteria[cid]
        st = eng.states[pid]
        view = fact_view(st, tuple(crit.depends_on), t)
        memo = self._memo.get((pid, cid))
        if memo is not None and memo[0] == fh:
            cabs = memo[1]
        else:
            cabs = content_hash(view)
            self._memo[(pid, cid)] = (fh, cabs, {})
        q = question_hash(view, t)
        keep = view if (self.sample_rate and self._rng.random() < self.sample_rate) else None
        self.records.append((cid, fh, view["n_facts"], cabs, q, trig, keep, t, nct))
