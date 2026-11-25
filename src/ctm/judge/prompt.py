"""Judge prompt: one criterion, one patient (structured fact view or a free-text note).

The model answers whether the criterion TEXT is true of the patient. It is told
the criterion kind only so it knows how the trial uses it; it must not flip the
answer (an exclusion "Pregnant women" is ``met`` when the patient is pregnant).
"""
from __future__ import annotations

from typing import Any

from .contract import JudgeRequest
from .facts import render_view

PROMPT_VERSION = "judge-v2"  # chosen on the TrialGPT dev split (judge-v1 kept for the record)

SYSTEM = """You check ONE clinical-trial eligibility criterion against ONE patient's record and say whether the \
criterion statement is true of the patient.

Answer "met" if the record shows the statement is true, "not_met" if the record shows it is false, "unknown" if \
the record cannot decide it.

Rules:
1. Judge the criterion text literally. Do NOT invert it for exclusion criteria: for the exclusion criterion \
"Pregnant women", answer "met" if the patient is pregnant (the trial then excludes her). The criterion kind is \
given only as context.
2. Absence of evidence:
   - For a disease, a treatment, a procedure, an event or a habit that would normally be written in this kind of \
record if present, absence means it is not present: answer "not_met" for a statement that it IS present, "met" \
for a statement that it is NOT present.
   - For a measurement, test result, score or detail that is simply not recorded, answer "unknown".
   - If the statement only applies to some patients (e.g. "women of childbearing potential must ...") and the \
patient is not in that group, answer "not_met" for exclusion-type statements about that group and "unknown" if \
you cannot tell.
3. Use the dates: "today" is the date given; "within the last 6 months" counts back from today. Ages are as of \
today.
4. Things no record can show (willingness, consent, ability to comply, investigator judgment) -> "unknown", \
unless the record states them explicitly.
5. Accept synonyms and abbreviations; a more specific diagnosis counts for a general one (type 2 diabetes is \
diabetes); a drug counts for its class.
6. Be strict with numbers and units; if units differ and you cannot convert reliably, "unknown".

Reply with JSON only:
{"verdict": "met" | "not_met" | "unknown", "confidence": <0 to 1>, "evidence": "<the deciding fact, <= 25 words>"}
confidence: 0.9-1 the record states the deciding fact directly; 0.6-0.9 a small inference is needed; below 0.6 weak."""

SYSTEM_V2 = """You check ONE clinical-trial eligibility criterion against ONE patient's record and say whether the criterion statement is true of the patient.

Answer "met" if the statement is true of the patient, "not_met" if it is false, "unknown" if the record cannot decide it.

Rules:
1. Judge the criterion text literally. Do NOT invert it for exclusion criteria: for the exclusion criterion "Pregnant women", answer "met" if the patient is pregnant (the trial then excludes her).
2. Missing information follows the usual screening convention, which depends on the criterion kind:
   - EXCLUSION criterion: an exclusion is assumed absent unless the record gives a reason to think it applies. If nothing in the record suggests the excluding disease, treatment, finding, lab value, behaviour or situation, answer "not_met". Answer "unknown" only when the record points towards the exclusion but does not settle it (e.g. a related symptom without a diagnosis, a value close to the threshold, an unclear time).
   - INCLUSION criterion: a requirement must be shown. If the record does not show it, answer "unknown"; answer "not_met" only when the record shows it is false (e.g. the wrong age or sex, a diagnosis that contradicts it, a value outside the range).
   - A requirement that only applies to some patients (e.g. "women of childbearing potential must ...") is "not_met" for an exclusion and "met" for an inclusion when the patient is clearly outside that group.
3. Use the dates: "today" is the date given; "within the last 6 months" counts back from today. Ages are as of today.
4. Consent, willingness and ability to comply count as shown only if the record says so.
5. Accept synonyms and abbreviations; a more specific diagnosis counts for a general one (type 2 diabetes is diabetes); a drug counts for its class.
6. Be strict with numbers and units; if units differ and you cannot convert reliably, "unknown".

Reply with JSON only:
{"verdict": "met" | "not_met" | "unknown", "confidence": <0 to 1>, "evidence": "<the deciding fact, <= 25 words>"}
confidence: 0.9-1 the record states the deciding fact directly; 0.6-0.9 a small inference is needed; below 0.6 weak."""

SYSTEMS = {"judge-v1": SYSTEM, "judge-v2": SYSTEM_V2}


JSON_SCHEMA = {
    "type": "object",
    "properties": {
        "verdict": {"type": "string", "enum": ["met", "not_met", "unknown"]},
        "confidence": {"type": "number"},
        "evidence": {"type": "string"},
    },
    "required": ["verdict", "confidence", "evidence"],
    "additionalProperties": False,
}


def patient_block(facts: dict[str, Any]) -> str:
    """The patient part of the user message: a free-text note or a rendered fact view."""
    if "note" in facts:
        return "Patient note:\n" + str(facts["note"]).strip()
    return "Patient record (only the records relevant to this criterion are listed):\n" + render_view(facts)


def user_message(req: JudgeRequest) -> str:
    return (f"{patient_block(req.facts)}\n\nCriterion ({req.criterion_kind}):\n{req.criterion_text.strip()}\n\n"
            "Is the criterion statement true of this patient? JSON only.")


def parse_answer(text: str) -> tuple[str, float, str] | None:
    """(verdict, confidence, evidence) from the model text, or None if unusable."""
    from ctm.convert.llm import parse_json_object

    obj = parse_json_object(text or "")
    if not obj:
        return None
    v = str(obj.get("verdict", "")).strip().lower().replace(" ", "_")
    v = {"not met": "not_met", "notmet": "not_met"}.get(v, v)
    if v not in ("met", "not_met", "unknown"):
        return None
    try:
        c = float(obj.get("confidence", 0.5))
    except (TypeError, ValueError):
        c = 0.5
    c = min(1.0, max(0.0, c))
    return v, c, str(obj.get("evidence", ""))[:300]
