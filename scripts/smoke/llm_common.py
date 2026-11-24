"""Shared bits for the LLM smoke tests (local Ollama tier and Anthropic cloud tier).

- Loads settings from the repo-root .env at run time (the key never lives in source).
- Always talks to https://api.anthropic.com directly; ANTHROPIC_BASE_URL from the
  shell is deliberately ignored so the key is never sent anywhere else.
- Never prints the key.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ANTHROPIC_URL = "https://api.anthropic.com"  # hard-coded on purpose
ANTHROPIC_VERSION = "2023-06-01"


def load_env() -> dict[str, str]:
    """Read KEY=VALUE lines from ROOT/.env (no shell expansion, no printing)."""
    env: dict[str, str] = {}
    path = ROOT / ".env"
    if not path.exists():
        raise SystemExit(".env not found at repo root; copy .env.example and fill it in")
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip()
    return env


def anthropic_headers(env: dict[str, str]) -> dict[str, str]:
    key = env.get("ANTHROPIC_API_KEY", "")
    if not key:
        raise SystemExit("ANTHROPIC_API_KEY missing in .env")
    return {
        "x-api-key": key,
        "anthropic-version": ANTHROPIC_VERSION,
        "content-type": "application/json",
    }


def ratelimit_headers(headers) -> dict[str, str]:
    """Only the rate-limit headers (safe to print: they contain no secrets)."""
    return {k: v for k, v in headers.items()
            if k.lower().startswith("anthropic-ratelimit") or k.lower() == "retry-after"}


# --------------------------------------------------------------------------
# Task: judge one eligibility criterion against one patient summary.
# --------------------------------------------------------------------------

SYSTEM_PROMPT = """You are a clinical trial eligibility screener. You receive a short patient summary \
and ONE eligibility criterion from a clinical trial. Decide whether the patient meets the criterion, \
using only the facts written in the summary.

Output exactly one JSON object and nothing else:
{"label": "met" | "not_met" | "unknown", "confidence": <number between 0 and 1>, "evidence": "<short quote or fact from the summary, max 30 words>"}

Rules for the label:
1. "met": the summary states facts that satisfy the criterion. For an EXCLUSION criterion, "met" means \
the exclusion condition is present (the patient would be excluded). Judge the criterion text literally; \
do not invert it.
2. "not_met": the summary states facts that contradict the criterion (for example a lab value on the \
wrong side of a threshold, an age outside the range, a diagnosis that is explicitly absent, or a \
medication the patient is explicitly not taking).
3. "unknown": the summary does not contain enough information to decide. Do not guess. Absence of a \
mention is NOT evidence that something is absent, unless the summary says the history is complete or \
explicitly negates it.

Rules for numbers and time:
- Compare lab values with the units given. If units differ and you cannot convert them reliably, use \
"unknown".
- Treat "within the last N months" relative to the date of the summary. If the date of an event is \
missing, use "unknown" for time-bounded criteria.
- Ages: use the age stated in the summary.

Rules for medical terms:
- Accept common synonyms and abbreviations (for example T2DM = type 2 diabetes mellitus, \
HbA1c = glycated hemoglobin, eGFR = estimated glomerular filtration rate, MI = myocardial infarction, \
CHF = congestive heart failure, NSCLC = non-small cell lung cancer, ECOG = Eastern Cooperative \
Oncology Group performance status).
- A drug class criterion (for example "insulin", "anticoagulants", "SGLT2 inhibitors") is satisfied \
by any member drug of that class named in the summary.
- A disease criterion is satisfied by a more specific subtype of that disease.

Rules for confidence:
- 0.9 to 1.0: the summary states the deciding fact directly.
- 0.6 to 0.9: the decision needs a small inference (a synonym, a drug-class lookup, a unit conversion).
- below 0.6: the evidence is weak or indirect; prefer "unknown" when below 0.5.

Rules for evidence:
- Quote or paraphrase the deciding fact from the summary. For "unknown", say what is missing.
- Keep it short. Do not add advice, caveats or text outside the JSON object."""

JUDGE_SCHEMA = {
    "type": "object",
    "properties": {
        "label": {"type": "string", "enum": ["met", "not_met", "unknown"]},
        "confidence": {"type": "number"},
        "evidence": {"type": "string"},
    },
    "required": ["label", "confidence", "evidence"],
    "additionalProperties": False,
}

# (patient summary, criterion, expected label) - expected label is for eyeballing only.
PAIRS = [
    (
        "Summary date 2026-10-01. 67-year-old woman with type 2 diabetes mellitus diagnosed 2014. "
        "Current medications: metformin 1000 mg twice daily, empagliflozin 10 mg daily. "
        "HbA1c 8.4% (2026-09-12). eGFR 58 mL/min/1.73m2. No history of insulin use.",
        "Inclusion: HbA1c between 7.0% and 10.5% at screening.",
        "met",
    ),
    (
        "Summary date 2026-10-01. 54-year-old man with stage IV non-small cell lung cancer "
        "(adenocarcinoma, EGFR exon 19 deletion), diagnosed 2025-11. Treated with osimertinib since "
        "2025-12. ECOG performance status 1. Brain MRI 2026-08 showed no metastases.",
        "Exclusion: Symptomatic or untreated brain metastases.",
        "not_met",
    ),
    (
        "Summary date 2026-10-01. 72-year-old man with heart failure with reduced ejection fraction "
        "(LVEF 30%), atrial fibrillation on apixaban 5 mg twice daily, hypertension. Serum potassium "
        "4.6 mmol/L.",
        "Exclusion: Current use of any oral anticoagulant.",
        "met",
    ),
    (
        "Summary date 2026-10-01. 45-year-old woman with moderate persistent asthma treated with "
        "budesonide/formoterol. Body mass index 31 kg/m2. Non-smoker.",
        "Inclusion: Negative serum pregnancy test within 7 days before randomization for women of "
        "childbearing potential.",
        "unknown",
    ),
    (
        "Summary date 2026-10-01. 81-year-old woman with chronic kidney disease stage 4, eGFR "
        "22 mL/min/1.73m2 (2026-09-20), type 2 diabetes on insulin glargine, prior myocardial "
        "infarction in 2019.",
        "Inclusion: Estimated glomerular filtration rate of 30 mL/min/1.73m2 or higher.",
        "not_met",
    ),
]


def user_message(summary: str, criterion: str) -> str:
    return f"Patient summary:\n{summary}\n\nCriterion:\n{criterion}"


def validate(text: str) -> tuple[bool, dict | None, str]:
    """Check the model output is exactly the JSON object we asked for."""
    t = text.strip()
    try:
        obj = json.loads(t)
    except json.JSONDecodeError as e:
        return False, None, f"not JSON: {e}"
    if not isinstance(obj, dict) or set(obj) != {"label", "confidence", "evidence"}:
        return False, obj if isinstance(obj, dict) else None, "wrong keys"
    if obj["label"] not in ("met", "not_met", "unknown"):
        return False, obj, "bad label"
    c = obj["confidence"]
    if not isinstance(c, (int, float)) or not 0 <= c <= 1:
        return False, obj, "bad confidence"
    if not isinstance(obj["evidence"], str):
        return False, obj, "bad evidence"
    return True, obj, ""


def env_or(env: dict[str, str], key: str, default: str) -> str:
    return env.get(key) or os.getenv(key) or default
