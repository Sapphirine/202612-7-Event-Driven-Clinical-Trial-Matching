"""Dependency keys: the link between patient events and criteria.

A dependency key names one kind of patient data:

====================  ==========================================  =====================
key                   meaning                                     produced by events
====================  ==========================================  =====================
``demo:age``          age (changes with time only)                none (timers)
``demo:sex``          sex                                         none (patient record)
``demo:death``        death                                       ``death``
``cond:SYS:code``     a diagnosis code                            condition_onset / _resolved
``lab:SYS:code``      an observation code                         observation
``med:SYS:code``      a drug code                                 medication_start / _stop
``proc:SYS:code``     a procedure code                            procedure
``enc:SYS:code``      an encounter type code                      encounter
====================  ==========================================  =====================

Code systems are normalised to upper case and a few common aliases are folded
(``SNOMED-CT`` -> ``SNOMED``, ``ICD-10-CM`` -> ``ICD10``), on both the event side
and the rule side, so the two always agree.
"""

from __future__ import annotations

import re
from functools import lru_cache
from typing import Mapping

FAMILIES = ("cond", "lab", "med", "proc", "enc")
"""Key families that carry a ``SYSTEM:code`` suffix."""

DEMO_KEYS = ("demo:age", "demo:sex", "demo:death")

FAMILY_BY_KIND: dict[str, str] = {
    "condition_onset": "cond",
    "condition_resolved": "cond",
    "observation": "lab",
    "medication_start": "med",
    "medication_stop": "med",
    "procedure": "proc",
    "encounter": "enc",
}
EVENT_KINDS = frozenset(FAMILY_BY_KIND) | {"death"}

SYSTEM_ALIASES: dict[str, str] = {
    "SNOMED-CT": "SNOMED",
    "SNOMEDCT": "SNOMED",
    "SNOMED CT": "SNOMED",
    "SNOMEDCT_US": "SNOMED",
    "SCT": "SNOMED",
    "RXN": "RXNORM",
    "ICD-10": "ICD10",
    "ICD-10-CM": "ICD10",
    "ICD10CM": "ICD10",
    "ICD10-CM": "ICD10",
}

_SYSTEM_RE = re.compile(r"^[A-Z][A-Z0-9_-]*$")


@lru_cache(maxsize=256)
def normalize_system(system: str) -> str:
    """Upper-case a code system name and fold known aliases."""
    s = system.strip().upper()
    return SYSTEM_ALIASES.get(s, s)


def is_valid_system(system: str) -> bool:
    """True if ``system`` (already normalised) looks like a code system name."""
    return bool(_SYSTEM_RE.match(system))


def code_key(family: str, system: str, code: str) -> str:
    """Build ``family:SYSTEM:code``."""
    return f"{family}:{normalize_system(system)}:{code.strip()}"


def event_key(event: Mapping) -> str:
    """The dependency key an event touches (``demo:death`` for a death)."""
    kind = event["kind"]
    if kind == "death":
        return "demo:death"
    family = FAMILY_BY_KIND.get(kind)
    if family is None:
        raise ValueError(f"unknown event kind {kind!r}")
    system = event.get("system")
    code = event.get("code")
    if not system or code is None or str(code).strip() == "":
        raise ValueError(f"event {event.get('event_id')!r} of kind {kind!r} needs a system and a code")
    return code_key(family, system, str(code))


def key_matches(pattern: str, key: str) -> bool:
    """Match a key against an exact key or a prefix pattern ending in ``*``."""
    if pattern.endswith("*"):
        return key.startswith(pattern[:-1])
    return pattern == key
