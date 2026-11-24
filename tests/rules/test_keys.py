"""Dependency keys derived from events."""

from __future__ import annotations

import pytest

from ctm.rules import code_key, event_key, key_matches, normalize_system


@pytest.mark.parametrize("kind,system,code,key", [
    ("condition_onset", "SNOMED", "44054006", "cond:SNOMED:44054006"),
    ("condition_resolved", "ICD10", "K02.52", "cond:ICD10:K02.52"),
    ("observation", "LOINC", "4548-4", "lab:LOINC:4548-4"),
    ("medication_start", "RXNORM", "106892", "med:RXNORM:106892"),
    ("medication_stop", "RXNORM", "106892", "med:RXNORM:106892"),
    ("procedure", "CDT", "D0120", "proc:CDT:D0120"),
    ("encounter", "SNOMED", "185349003", "enc:SNOMED:185349003"),
    ("observation", "snomed-ct", "123", "lab:SNOMED:123"),
])
def test_event_key(kind, system, code, key):
    assert event_key({"kind": kind, "system": system, "code": code}) == key


def test_death_key_and_errors():
    assert event_key({"kind": "death", "system": None, "code": None}) == "demo:death"
    with pytest.raises(ValueError):
        event_key({"kind": "lab", "system": "LOINC", "code": "1"})
    with pytest.raises(ValueError):
        event_key({"kind": "observation", "system": None, "code": "1"})


def test_normalize_and_match():
    assert normalize_system("SNOMED-CT") == "SNOMED"
    assert normalize_system(" icd-10-cm ") == "ICD10"
    assert normalize_system("rxnorm") == "RXNORM"
    assert code_key("lab", "loinc", " 4548-4 ") == "lab:LOINC:4548-4"
    assert key_matches("cond:*", "cond:SNOMED:1")
    assert key_matches("lab:LOINC:*", "lab:LOINC:4548-4")
    assert not key_matches("lab:LOINC:*", "lab:SNOMED:1")
    assert key_matches("*", "demo:death")
    assert key_matches("demo:age", "demo:age") and not key_matches("demo:age", "demo:sex")
