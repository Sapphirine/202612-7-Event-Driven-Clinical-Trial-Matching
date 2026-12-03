"""Code sets for the focus diseases, built from the condition vocabulary.

A disease is a SET of codes, not one code (03_synthea.md: 4 in 10 type-2 diabetes
patients never get 44054006). Membership is decided from (system, code, display):
SNOMED codes by display text + must be a disorder; ICD-10 codes by code prefix.
The resolved sets are written to events/_MANIFEST.json (focus_code_sets) so they can be audited.
"""
from __future__ import annotations

import re

from .codes import condition_is_disorder

# name -> (SNOMED display include regex, SNOMED display exclude regex, ICD-10 prefixes)
FOCUS_DEFS: dict[str, tuple[str, str | None, tuple[str, ...]]] = {
    "type2_diabetes": (
        r"type 2 diabetes|type ii diabetes|diabetes mellitus type 2|due to diabetes mellitus|diabetic",
        r"type 1|type i diabetes|gestational|prediabet",
        ("E11",),
    ),
    "hypertension": (
        r"hypertensi",
        r"pulmonary|pregnan|gestational|eclampsia|ocular|intracranial|portal",
        ("I10", "I11", "I12", "I13", "I15", "I16"),
    ),
    "ckd": (
        r"chronic kidney disease|end-stage renal|end stage renal",
        None,
        ("N18",),
    ),
    "asthma": (r"asthma", None, ("J45",)),
    "copd": (r"chronic obstructive|emphysema", None, ("J43", "J44")),
    "breast_cancer": (
        r"(malignant|carcinoma|cancer).*breast|breast.*(malignant|carcinoma|cancer)",
        r"secondary|metasta.* to breast|in situ|benign",
        ("C50",),
    ),
    "colorectal_cancer": (
        r"(malignant|carcinoma|cancer).*(colon|rect|colorectal)|(colon|rect|colorectal).*(malignant|carcinoma|cancer)",
        r"in situ|benign",
        ("C18", "C19", "C20"),
    ),
    "lung_cancer": (
        r"(malignant|carcinoma|cancer).*(lung|bronch)|(lung|bronch).*(malignant|carcinoma|cancer)",
        r"secondary|metasta.* to lung|in situ|benign",
        ("C34",),
    ),
}
FOCUS_NAMES = tuple(FOCUS_DEFS)


def focus_of(system: str | None, code: str | None, display: str | None) -> list[str]:
    """Focus diseases a condition code belongs to (usually 0 or 1)."""
    out = []
    for name, (inc, exc, icd_prefixes) in FOCUS_DEFS.items():
        if system == "ICD10":
            if code and code.upper().startswith(icd_prefixes):
                out.append(name)
            continue
        if not display or not condition_is_disorder(system, code, display):
            continue
        if re.search(inc, display, re.I) and not (exc and re.search(exc, display, re.I)):
            out.append(name)
    return out
