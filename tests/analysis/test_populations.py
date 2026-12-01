import math

import pyarrow as pa
import pytest

from ctm.analysis.populations import POPULATIONS, arrow_match, matches, sample_key, wilson

CASES = [
    ("pregnancy", "Pregnant or breast-feeding women", True),
    ("pregnancy", "Women who are lactating", True),
    ("pregnancy", "Nursing mothers", True),
    ("pregnancy", "Residents of a nursing home", False),
    ("pregnancy", "Elevated lactate dehydrogenase", False),
    ("renal", "Severe renal impairment (eGFR < 30 mL/min/1.73m2)", True),
    ("renal", "Renal or hepatic insufficiency", True),
    ("renal", "Patients on hemodialysis", True),
    ("renal", "Serum creatinine > 2.0 mg/dL", True),
    ("renal", "Elevated creatine kinase", False),
    ("hepatic", "Renal or hepatic insufficiency", True),
    ("hepatic", "ALT or AST > 3 x ULN", True),
    ("hepatic", "Liver cirrhosis (Child-Pugh B or C)", True),
    ("hepatic", "History of hepatitis B infection", False),
    ("hepatic", "Patients who in the past year had surgery", False),
    ("hiv", "Known HIV infection", True),
    ("hiv", "Acquired immunodeficiency syndrome", True),
    ("hiv", "Known AIDS", True),
    ("hiv", "Use of hearing aids", False),
    ("mental", "History of schizophrenia or bipolar disorder", True),
    ("mental", "Major depressive disorder", True),
    ("mental", "Any psychiatric condition that would interfere", True),
    ("mental", "History of respiratory depression with opioids", False),
    ("mental", "ST-segment depression on ECG", False),
    ("mental", "Bone marrow depression", False),
    ("mental", "Pervasive developmental disorder", False),
    ("mental", "Known mental illness", True),
]


@pytest.mark.parametrize("pop,text,expected", CASES)
def test_python_rule(pop, text, expected):
    assert matches(text, POPULATIONS[pop]) is expected


@pytest.mark.parametrize("pop", list(POPULATIONS))
def test_re2_agrees_with_python(pop):
    texts = [t for _, t, _ in CASES]
    got = arrow_match(pa.array(texts), POPULATIONS[pop]).to_pylist()
    assert got == [matches(t, POPULATIONS[pop]) for t in texts]


def test_mental_drop_keeps_other_mentions():
    assert matches("Respiratory depression or major depression", POPULATIONS["mental"])


def test_sample_key_is_deterministic_and_order_free():
    assert sample_key(6893, "a", "b") == sample_key(6893, "a", "b")
    assert sample_key(6893, "a", "b") != sample_key(6894, "a", "b")


def test_wilson():
    lo, hi = wilson(90, 100)
    assert 0.82 < lo < 0.84 and 0.94 < hi < 0.96
    lo0, hi0 = wilson(0, 0)
    assert math.isnan(lo0) and math.isnan(hi0)
