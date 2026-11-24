"""Constants and pure helpers shared by the Spark job, the checks and the tests.

Nothing here imports pyspark, so it can be unit-tested on the host.
"""
from __future__ import annotations

import re
from datetime import datetime, timezone

# ----------------------------------------------------------------------------- time
# Replay window. Events before HISTORY_CUTOFF are the "history" the system loads at
# start-up; events in [HISTORY_CUTOFF, END) are replayed one by one.
HISTORY_CUTOFF = "2016-11-01T00:00:00Z"
END = "2026-11-01T00:00:00Z"          # Synthea reference/end date; nothing at or after this is kept
LOCAL_TZ = "America/New_York"          # date-only Synthea fields are local dates in this zone

# ----------------------------------------------------------------------------- events
KINDS = (
    "condition_onset", "condition_resolved", "observation", "medication_start",
    "medication_stop", "procedure", "encounter", "death",
)
EVENT_COLUMNS = (
    "event_id", "patient_id", "ts", "kind", "system", "code", "display",
    "value_num", "value_text", "unit", "encounter_id", "phase",
)
# kind -> vocabulary group (stop/resolved/death events do not add vocabulary)
KIND_GROUP = {
    "condition_onset": "cond",
    "observation": "lab",
    "medication_start": "med",
    "procedure": "proc",
    "encounter": "enc",
}
# CSV table each kind comes from
KIND_SOURCE = {
    "condition_onset": "conditions",
    "condition_resolved": "conditions",      # rows with STOP
    "observation": "observations",
    "medication_start": "medications",
    "medication_stop": "medications",        # rows with STOP
    "procedure": "procedures",
    "encounter": "encounters",
    "death": "patients",                     # rows with DEATHDATE
}

# Encounter type Synthea writes a few days after a death (with a "Cause of Death"
# observation). Ignored when placing the death event in time.
DEATH_CERT_ENCOUNTER_CODE = "308646001"

# ----------------------------------------------------------------------------- code systems
LOINC_RE = r"^[0-9]{1,6}-[0-9]$"
SNOMED_RE = r"^[0-9]{6,18}$"


def normalize_system(raw: str | None) -> str | None:
    """'SNOMED-CT' -> 'SNOMED', 'ICD10' -> 'ICD10', 'CDT' -> 'CDT', 'RxNorm' -> 'RXNORM'."""
    if raw is None:
        return None
    s = re.sub(r"(?i)[-_ ]CT$", "", raw.strip())
    s = re.sub(r"[^A-Za-z0-9]", "", s).upper()
    return s or None


def observation_system(code: str | None) -> str | None:
    """Synthea observations carry no SYSTEM column; infer it from the code shape.

    LOINC ('8302-2') -> LOINC; long digit strings -> SNOMED; anything else
    (DALY, QALY, QOLS, X9999-1, 99999-11 ...) is a Synthea-local code -> SYNTHEA.
    """
    if code is None:
        return None
    if re.match(LOINC_RE, code):
        return "LOINC"
    if re.match(SNOMED_RE, code):
        return "SNOMED"
    return "SYNTHEA"


# ----------------------------------------------------------------------------- conditions
_TAG_RE = re.compile(r"\(([^()]+)\)\s*$")


def semantic_tag(display: str | None) -> str | None:
    """SNOMED semantic tag from the end of a display: 'Asthma (disorder)' -> 'disorder'."""
    if not display:
        return None
    m = _TAG_RE.search(display)
    return m.group(1).strip().lower() if m else None


# ICD-10 chapters that are not diseases: R symptoms/signs, V-Y external causes,
# Z factors influencing health status / encounters.
_ICD10_NON_DISORDER = set("RVWXYZ")


# A few Synthea SNOMED displays have no semantic tag at all
# ('Nonproliferative diabetic retinopathy due to type II diabetes mellitus').
# They count as disorders only if the text names a disease.
_UNTAGGED_DISORDER_RE = re.compile(
    r"(?i)retinopathy|diabetes mellitus|neoplasm|carcinoma|cancer|disease|disorder|syndrome|"
    r"infection|fracture|failure|itis\b|osis\b|emia\b|pathy\b")


def condition_is_disorder(system: str | None, code: str | None, display: str | None) -> bool:
    """True for a real disease/disorder, False for findings, situations, social facts.

    SNOMED: the semantic tag must be '(disorder)'; untagged displays use
    _UNTAGGED_DISORDER_RE. ICD-10: every chapter except R, V-Y and Z.
    """
    if system == "ICD10":
        return bool(code) and code[0].upper() not in _ICD10_NON_DISORDER
    tag = semantic_tag(display)
    if tag is not None:
        return tag == "disorder"
    return bool(display) and bool(_UNTAGGED_DISORDER_RE.search(display))


# ----------------------------------------------------------------------------- formatting
def iso_z(ts: datetime) -> str:
    """UTC timestamp -> '2026-04-23T00:45:46Z' (second precision)."""
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def phase_of(ts_iso: str) -> str:
    """'history' before HISTORY_CUTOFF, else 'replay' (ISO-Z strings compare in time order)."""
    return "history" if ts_iso < HISTORY_CUTOFF else "replay"
