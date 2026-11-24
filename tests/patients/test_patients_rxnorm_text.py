import pytest

from ctm.patients.rxnorm_text import normalize_name, parse_ingredients


@pytest.mark.parametrize("desc,ingredients", [
    ("metformin hydrochloride 500 mg oral tablet", ["metformin"]),
    ("24 HR Metformin hydrochloride 500 MG Extended Release Oral Tablet", ["metformin"]),
    ("Amoxicillin 250 MG / Clavulanate 125 MG Oral Tablet", ["amoxicillin", "clavulanate"]),
    ("1 ML Epoetin Alfa 4000 UNT/ML Injection [Epogen]", ["epoetin alfa"]),
    ("NDA020503 200 ACTUAT Albuterol 0.09 MG/ACTUAT Metered Dose Inhaler", ["albuterol"]),
    ("Breath-Actuated 120 ACTUAT beclomethasone dipropionate 0.04 MG/ACTUAT Metered Dose Inhaler [Qvar]",
     ["beclomethasone"]),
    ("Abuse-Deterrent 12 HR Oxycodone Hydrochloride 10 MG Extended Release Oral Tablet [Oxycontin]",
     ["oxycodone"]),
    ("insulin isophane  human 70 UNT/ML / insulin  regular  human 30 UNT/ML Injectable Suspension [Humulin]",
     ["insulin isophane human", "insulin regular human"]),
    ("1 ML heparin sodium  porcine 5000 UNT/ML Injection", ["heparin"]),
    ("5 ML hyaluronidase-oysk 2000 UNT/ML / trastuzumab-oysk 120 MG/ML Injection",
     ["hyaluronidase", "trastuzumab"]),
    ("ado-trastuzumab emtansine 100 MG Injection", ["ado-trastuzumab emtansine"]),
    ("ferrous sulfate 325 MG Oral Tablet", ["ferrous sulfate"]),
    ("Sodium Chloride 9 MG/ML Injectable Solution", ["sodium chloride"]),
    ("Penicillin V Potassium 250 MG Oral Tablet", ["penicillin v"]),
    ("1 ML Vasopressin (USP) 20 UNT/ML Injection", ["vasopressin"]),
    ("cycloSPORINE  modified 100 MG Oral Capsule", ["cyclosporine"]),
    ("doxycycline hyclate 100 MG", ["doxycycline"]),
    ("amlodipine 5 MG / hydrochlorothiazide 12.5 MG / olmesartan medoxomil 40 MG [Tribenzor]",
     ["amlodipine", "hydrochlorothiazide", "olmesartan"]),
    ("{21 (ethinyl estradiol 0.03 MG / levonorgestrel 0.15 MG Oral Tablet) / 7 (inert ingredients 1 MG Oral Tablet) }"
     " Pack [Levora 0.15/30 28 Day]", ["ethinyl estradiol", "levonorgestrel"]),
    ("{28 (norethindrone 0.35 MG Oral Tablet) } Pack [Camila 28 Day]", ["norethindrone"]),
])
def test_parse_clean(desc, ingredients):
    got, status = parse_ingredients(desc)
    assert got == ingredients
    assert status == "ok"


def test_parse_no_strength():
    assert parse_ingredients("Mestranol / Norethynodrel") == (["mestranol", "norethynodrel"], "no_strength")
    assert parse_ingredients("amlodipine / hydrochlorothiazide / olmesartan Oral Tablet [Tribenzor]") == (
        ["amlodipine", "hydrochlorothiazide", "olmesartan"], "no_strength")


@pytest.mark.parametrize("desc", [None, "", "   ", "{ } Pack [Something]"])
def test_parse_failed(desc):
    assert parse_ingredients(desc)[1] == "failed"


def test_normalize_name_keeps_mineral_salts():
    assert normalize_name("calcium carbonate") == "calcium carbonate"
    assert normalize_name("ferrous fumarate") == "ferrous fumarate"
    assert normalize_name("losartan potassium") == "losartan"
    assert normalize_name("tenofovir disoproxil fumarate") == "tenofovir disoproxil"
