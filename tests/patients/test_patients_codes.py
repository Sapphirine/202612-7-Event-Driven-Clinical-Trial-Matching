from datetime import datetime, timezone

import pytest

from ctm.patients import codes as C
from ctm.patients.focus import focus_of


@pytest.mark.parametrize("raw,want", [
    ("SNOMED-CT", "SNOMED"), ("ICD10", "ICD10"), ("CDT", "CDT"), ("RxNorm", "RXNORM"),
    ("snomed ct", "SNOMED"), ("ICD-10", "ICD10"), (None, None),
])
def test_normalize_system(raw, want):
    assert C.normalize_system(raw) == want


@pytest.mark.parametrize("code,want", [
    ("8302-2", "LOINC"), ("4548-4", "LOINC"), ("72166-2", "LOINC"),
    ("413077008", "SNOMED"), ("DALY", "SYNTHEA"), ("QALY", "SYNTHEA"),
    ("X9999-1", "SYNTHEA"), ("99999-11", "SYNTHEA"),
])
def test_observation_system(code, want):
    assert C.observation_system(code) == want


@pytest.mark.parametrize("display,tag", [
    ("Asthma (disorder)", "disorder"),
    ("Full-time employment (finding)", "finding"),
    ("Medication review due (situation)", "situation"),
    ("Nonproliferative diabetic retinopathy due to type II diabetes mellitus", None),
    ("", None),
])
def test_semantic_tag(display, tag):
    assert C.semantic_tag(display) == tag


@pytest.mark.parametrize("system,code,display,want", [
    ("SNOMED", "44054006", "Diabetes mellitus type 2 (disorder)", True),
    ("SNOMED", "714628002", "Prediabetes (finding)", False),
    ("SNOMED", "160903007", "Full-time employment (finding)", False),
    ("SNOMED", "314529007", "Medication review due (situation)", False),
    ("SNOMED", "1551000119108", "Nonproliferative diabetic retinopathy due to type II diabetes mellitus", True),
    ("ICD10", "C50.919", "Malignant neoplasm of unspecified site of unspecified female breast", True),
    ("ICD10", "K05.6", "Periodontal disease  unspecified", True),
    ("ICD10", "Z13.84", "Encounter for screening for dental disorders", False),
])
def test_condition_is_disorder(system, code, display, want):
    assert C.condition_is_disorder(system, code, display) is want


def test_iso_z_and_phase():
    ts = datetime(2016, 10, 31, 23, 59, 59, tzinfo=timezone.utc)
    assert C.iso_z(ts) == "2016-10-31T23:59:59Z"
    assert C.phase_of(C.iso_z(ts)) == "history"
    assert C.phase_of("2016-11-01T00:00:00Z") == "replay"
    assert C.iso_z(datetime(2020, 1, 2, 3, 4, 5)) == "2020-01-02T03:04:05Z"  # naive = UTC


def test_kind_tables_cover_all_kinds():
    assert set(C.KIND_SOURCE) == set(C.KINDS)
    assert set(C.KIND_GROUP) <= set(C.KINDS)


@pytest.mark.parametrize("system,code,display,want", [
    ("SNOMED", "44054006", "Diabetes mellitus type 2 (disorder)", ["type2_diabetes"]),
    ("SNOMED", "90781000119102", "Microalbuminuria due to type 2 diabetes mellitus (disorder)", ["type2_diabetes"]),
    ("SNOMED", "1551000119108", "Nonproliferative diabetic retinopathy due to type II diabetes mellitus",
     ["type2_diabetes"]),
    ("SNOMED", "714628002", "Prediabetes (finding)", []),
    ("SNOMED", "59621000", "Essential hypertension (disorder)", ["hypertension"]),
    ("SNOMED", "433144002", "Chronic kidney disease stage 3 (disorder)", ["ckd"]),
    ("SNOMED", "46177005", "End-stage renal disease (disorder)", ["ckd"]),
    ("SNOMED", "233678006", "Childhood asthma (disorder)", ["asthma"]),
    ("SNOMED", "87433001", "Pulmonary emphysema (disorder)", ["copd"]),
    ("SNOMED", "254837009", "Malignant neoplasm of breast (disorder)", ["breast_cancer"]),
    ("SNOMED", "94260004", "Metastatic malignant neoplasm to colon (disorder)", ["colorectal_cancer"]),
    ("SNOMED", "68496003", "Polyp of colon (disorder)", []),
    ("SNOMED", "424132000", "Non-small cell carcinoma of lung  TNM stage 1 (disorder)", ["lung_cancer"]),
    ("SNOMED", "162573006", "Suspected lung cancer (situation)", []),
    ("ICD10", "C34.11", "Malignant neoplasm of upper lobe  right bronchus or lung", ["lung_cancer"]),
    ("ICD10", "C79.81", "Secondary malignant neoplasm of breast", []),
    ("ICD10", "C18.0", "Malignant neoplasm of cecum", ["colorectal_cancer"]),
])
def test_focus_of(system, code, display, want):
    assert focus_of(system, code, display) == want
