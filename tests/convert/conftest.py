"""Small fake vocabulary + catalogue for the conversion tests (no network, no real data)."""
from __future__ import annotations

from pathlib import Path

import pytest

from ctm.convert.catalogue import build_catalogue

COND = """kind_group,system,code,display,n_patients,n_events,first_year,last_year,semantic_tag,is_disorder,focus
cond,SNOMED,44054006,Diabetes mellitus type 2 (disorder),100,100,2000,2026,disorder,True,type2_diabetes
cond,SNOMED,90781000119102,Microalbuminuria due to type 2 diabetes mellitus (disorder),80,80,2000,2026,disorder,True,type2_diabetes
cond,SNOMED,59621000,Essential hypertension (disorder),200,200,2000,2026,disorder,True,hypertension
cond,SNOMED,72892002,Normal pregnancy (finding),50,50,2000,2026,finding,False,
cond,SNOMED,160903007,Full-time employment (finding),300,300,2000,2026,finding,False,
cond,SNOMED,66383009,Gingivitis (disorder),300,300,2000,2026,disorder,True,
cond,SNOMED,230690007,Cerebrovascular accident (disorder),20,20,2000,2026,disorder,True,
cond,ICD10,C50.911,Malignant neoplasm of breast,5,5,2000,2026,,True,breast_cancer
cond,SNOMED,254837009,Malignant neoplasm of breast (disorder),30,30,2000,2026,disorder,True,breast_cancer
"""
LAB = """kind_group,system,code,display,n_patients,n_events,first_year,last_year,value_type,n_numeric,n_text,unit,p1,p50,p99
lab,LOINC,4548-4,Hemoglobin A1c/Hemoglobin.total in Blood,100,500,2000,2026,numeric,500,0,%,4.0,5.5,9.0
lab,LOINC,33914-3,Glomerular filtration rate,90,400,2000,2026,numeric,400,0,mL/min/{1.73_m2},10,60,120
lab,LOINC,72166-2,Tobacco smoking status,300,900,2000,2026,text,0,900,,,,
lab,LOINC,38483-4,Creatinine [Mass/volume] in Blood,80,300,2000,2026,numeric,300,0,mg/dL,0.5,1,5
lab,LOINC,2160-0,Creatinine [Mass/volume] in Serum or Plasma,40,100,2000,2026,numeric,100,0,mg/dL,0.5,1,5
lab,LOINC,93038-8,Stress level,300,300,2000,2026,text,0,300,,,,
"""
MED = """kind_group,system,code,display,n_patients,n_events,first_year,last_year,ingredients,ingredient_parse
med,RXNORM,860975,24 HR metformin hydrochloride 500 MG Extended Release Oral Tablet,50,50,2000,2026,metformin,ok
med,RXNORM,106892,insulin isophane human 70 UNT/ML / insulin regular human 30 UNT/ML Injectable Suspension,40,40,2000,2026,insulin isophane human; insulin regular human,ok
med,RXNORM,311034,insulin regular human 100 UNT/ML Injectable Solution,10,10,2000,2026,insulin regular human,ok
med,RXNORM,896209,Fluticasone propionate 0.25 MG/ACTUAT / salmeterol 0.05 MG/ACTUAT Dry Powder Inhaler,30,30,2000,2026,fluticasone; salmeterol,ok
med,RXNORM,1000001,Fluticasone propionate 0.05 MG/ACTUAT Nasal Spray,20,20,2000,2026,fluticasone,ok
med,RXNORM,314076,lisinopril 10 MG Oral Tablet,60,60,2000,2026,lisinopril,ok
"""
PROC = """kind_group,system,code,display,n_patients,n_events,first_year,last_year
proc,SNOMED,265764009,Renal dialysis (procedure),10,100,2000,2026
proc,SNOMED,302497006,Hemodialysis (procedure),5,20,2000,2026
proc,SNOMED,103697008,Patient referral for dental care (procedure),300,300,2000,2026
proc,SNOMED,73761001,Colonoscopy (procedure),40,40,2000,2026
proc,CDT,D0120,Periodic oral evaluation,300,300,2000,2026
"""
PROFILE = {
    "33914-3": {"units": {"mL/min/{1.73_m2}": 300, "mL/min": 100}, "texts": {}},
    "72166-2": {"units": {}, "texts": {"Never smoked tobacco (finding)": 600, "Ex-smoker (finding)": 250,
                                       "Smokes tobacco daily (finding)": 50}},
    "4548-4": {"units": {"%": 500}, "texts": {}},
}


@pytest.fixture
def vocab_dir(tmp_path: Path) -> Path:
    for name, body in (("cond", COND), ("lab", LAB), ("med", MED), ("proc", PROC)):
        (tmp_path / f"vocab_{name}.csv").write_text(body, encoding="utf-8")
    return tmp_path


@pytest.fixture
def profile():
    return PROFILE


@pytest.fixture
def cat(vocab_dir):
    return build_catalogue(vocab_dir, PROFILE, min_patients=1)

