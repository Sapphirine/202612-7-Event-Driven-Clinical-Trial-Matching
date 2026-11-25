"""The judge request / answer contract, and a deterministic stub judge.

Contract (shared with the judging service in ``ctm.judge``)
----------------------------------------------------------
Request: ``request_id, patient_id, trial_id, criterion_id, criterion_text,
criterion_kind (inclusion|exclusion), ts (simulated UTC s), facts_hash, facts``.
``facts`` is the patient's fact view restricted to the criterion's dependency
patterns (:func:`ctm.match.facts.fact_view`), i.e. what the engine hashes into
``facts_hash`` (:func:`ctm.match.facts.facts_hash`).

Answer: ``request_id, patient_id, trial_id, criterion_id, facts_hash, verdict
(met|not_met|unknown), confidence, tier (local|cloud|cache), model, evidence,
prompt_version, latency_ms, cost_usd, answered_at``. ``verdict`` says whether
the criterion text is true of the patient; polarity is applied by the engine.

A judge here is any callable ``judge(requests) -> answers`` (a batch in, the
answers out, in any order; a request may get no answer yet).
"""

from __future__ import annotations

import hashlib
from typing import Any, Callable, Iterable, Mapping

REQUEST_FIELDS = ("request_id", "patient_id", "trial_id", "criterion_id", "criterion_text", "criterion_kind",
                  "ts", "facts_hash", "facts")
ANSWER_FIELDS = ("request_id", "patient_id", "trial_id", "criterion_id", "facts_hash", "verdict", "confidence",
                 "tier", "model", "evidence", "prompt_version", "latency_ms", "cost_usd", "answered_at")

Judge = Callable[[list[Mapping[str, Any]]], list[dict]]

STUB_MODEL = "stub-v1"


def request_id(patient_id: str, criterion_id: str, facts_hash: str) -> str:
    """Deterministic id of a judge request (one per patient, criterion and facts hash)."""
    return hashlib.sha1(f"{patient_id}|{criterion_id}|{facts_hash}".encode()).hexdigest()[:24]


def stub_verdict(criterion_id: str, facts_hash: str, mix: tuple[float, float] = (0.40, 0.30)) -> str:
    """A pure function of (criterion, facts hash): about 40% met, 30% not met, 30% unknown."""
    u = int(hashlib.sha1(f"{criterion_id}|{facts_hash}".encode()).hexdigest()[:8], 16) / 2 ** 32
    if u < mix[0]:
        return "met"
    if u < mix[0] + mix[1]:
        return "not_met"
    return "unknown"


def stub_answer(request: Mapping[str, Any], answered_at=None) -> dict:
    """The stub judge's answer to one request (deterministic, no model)."""
    v = stub_verdict(str(request["criterion_id"]), str(request["facts_hash"]))
    return {"request_id": request.get("request_id"), "patient_id": request.get("patient_id"),
            "trial_id": request.get("trial_id"), "criterion_id": request["criterion_id"],
            "facts_hash": request["facts_hash"], "verdict": v, "confidence": 1.0, "tier": "cache",
            "model": STUB_MODEL, "evidence": f"stub verdict {v}", "prompt_version": "stub",
            "latency_ms": 0, "cost_usd": 0.0, "answered_at": answered_at}


def stub_judge(requests: Iterable[Mapping[str, Any]]) -> list[dict]:
    """The default pluggable judge: answers every request with :func:`stub_answer`."""
    return [stub_answer(r) for r in requests]


STUB_BATCH_MODEL = "stub-batch-v1"


def stub_judge_batch(requests: Iterable[Mapping[str, Any]], chunk_id: int | None = None,
                     missing: float = 0.05) -> list[dict]:
    """A stub of a *batch* judge (like a provider's Batch API): the same verdicts as :func:`stub_answer`,
    returned in another order, and about ``missing`` of the requests without an answer (they stay pending;
    which ones depends on ``chunk_id``, so a later chunk answers them). No model, no waiting."""
    out = []
    for r in requests:
        u = int(hashlib.sha1(f"{r['criterion_id']}|{r['facts_hash']}|{chunk_id}".encode()).hexdigest()[:8], 16)
        if u / 2 ** 32 < missing:
            continue
        a = stub_answer(r)
        a["model"] = STUB_BATCH_MODEL
        a["tier"] = "cloud"
        out.append(a)
    out.reverse()
    return out


__all__ = ["ANSWER_FIELDS", "Judge", "REQUEST_FIELDS", "STUB_BATCH_MODEL", "STUB_MODEL", "request_id", "stub_answer",
           "stub_judge", "stub_judge_batch", "stub_verdict"]
