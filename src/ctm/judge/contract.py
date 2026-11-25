"""Judge request / answer records (the contract with the stream).

Request: ``request_id, patient_id, trial_id, criterion_id, criterion_text,
criterion_kind (inclusion|exclusion), ts (simulated UTC seconds), facts_hash, facts``.
``facts`` is the fact view of :func:`ctm.judge.facts.fact_view` (or, for the
TrialGPT check, ``{"note": "<free text>"}``).

Answer: ``request_id, patient_id, trial_id, criterion_id, facts_hash, verdict
(met|not_met|unknown), confidence, tier (local|cloud|cache|rule), model, evidence,
prompt_version, latency_ms, cost_usd, answered_at``.

``verdict`` says whether the criterion TEXT is true of the patient; polarity is
applied by the engine (an exclusion that is ``met`` rules the patient out).
Tier ``rule`` is the optional "no relevant facts" shortcut (no model call).
"""
from __future__ import annotations

import hashlib
import time
from dataclasses import asdict, dataclass, field
from typing import Any

VERDICTS = ("met", "not_met", "unknown")
TIERS = ("local", "cloud", "cache", "rule")
KINDS = ("inclusion", "exclusion")


def text_hash(text: str) -> str:
    """Hash of a criterion text (whitespace-normalised, case kept)."""
    return hashlib.sha1(" ".join(text.split()).encode("utf-8")).hexdigest()


@dataclass
class JudgeRequest:
    request_id: str
    patient_id: str
    trial_id: str
    criterion_id: str
    criterion_text: str
    criterion_kind: str
    ts: int
    facts_hash: str
    facts: dict[str, Any]

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "JudgeRequest":
        kind = d.get("criterion_kind") or "inclusion"
        if kind not in KINDS:
            kind = "inclusion" if kind.startswith("inc") else "exclusion"
        return cls(str(d["request_id"]), str(d["patient_id"]), str(d["trial_id"]), str(d["criterion_id"]),
                   d["criterion_text"], kind, int(d["ts"]), str(d["facts_hash"]), d.get("facts") or {})

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @property
    def cache_key_text(self) -> str:
        return text_hash(self.criterion_text)


@dataclass
class JudgeAnswer:
    request_id: str
    patient_id: str
    trial_id: str
    criterion_id: str
    facts_hash: str
    verdict: str
    confidence: float
    tier: str
    model: str
    evidence: str
    prompt_version: str
    latency_ms: float
    cost_usd: float
    answered_at: str = field(default_factory=lambda: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
    extra: dict[str, Any] = field(default_factory=dict)  # diagnostics (local signal, escalation reason, ...)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def for_request(cls, req: JudgeRequest, **kw) -> "JudgeAnswer":
        return cls(request_id=req.request_id, patient_id=req.patient_id, trial_id=req.trial_id,
                   criterion_id=req.criterion_id, facts_hash=req.facts_hash, **kw)
