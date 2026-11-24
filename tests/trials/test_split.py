"""Unit tests for ctm.trials.split (standard library only, runs on the host).

    .venv\\Scripts\\python -m pytest tests/trials

Fixtures in fixtures/eligibility_samples.json are verbatim eligibility texts copied from the
ClinicalTrials.gov snapshot of 2026-11-24 (data/raw/ctgov/ndjson), chosen to cover ugly cases.
"""
from __future__ import annotations

import ast
import json
from collections import Counter
from pathlib import Path

import pytest

from ctm.trials import split as split_mod
from ctm.trials.split import normalize_for_hash, split_criteria, split_study, text_hash

FIX = json.loads((Path(__file__).parent / "fixtures" / "eligibility_samples.json").read_text(encoding="utf-8"))


def rows(nct):
    return split_study(nct, FIX[nct]["text"])


def counts(nct):
    return dict(Counter(r["polarity"] for r in rows(nct)))


def texts(nct, pol=None):
    return [r["text"] for r in rows(nct) if pol is None or r["polarity"] == pol]


# ----------------------------------------------------------------------------- module hygiene


def test_split_module_uses_standard_library_only():
    tree = ast.parse(Path(split_mod.__file__).read_text(encoding="utf-8"))
    mods = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            mods |= {a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.add(node.module.split(".")[0])
    assert mods <= {"__future__", "hashlib", "html", "re", "unicodedata", "dataclasses"}, mods


def test_fixture_count():
    assert len(FIX) >= 12


# ----------------------------------------------------------------------------- real registry texts


def test_plain_bullets_without_headings_are_unknown():
    assert counts("NCT03318107") == {"unknown": 4}
    assert texts("NCT03318107")[1] == "At least 18 years of age."


def test_prose_lines_under_non_polarity_headings():
    r = rows("NCT00005907")
    assert Counter(x["polarity"] for x in r) == {"unknown": 23}
    assert r[0]["heading"] == "HEALTHY VOLUNTEERS"
    assert r[9]["heading"] == "HSCT VOLUNTEERS"
    assert r[9]["text"].startswith("Male or female subjects who are at least 5 years")


def test_numbered_list_without_headings_keeps_nested_children():
    r = rows("NCT04568707")
    assert len(r) == 3
    assert r[2]["n_children"] == 2
    assert r[2]["text"].startswith("And patient with: a neurological or psychiatric manifestation")
    assert "either a chronic neurological" in r[2]["text"]


def test_one_line_entry():
    r = rows("NCT00048607")
    assert [(x["criterion_id"], x["text"]) for x in r] == [
        ("NCT00048607:unk:1", "Patients with Major Depressive Disorder")
    ]


def test_placeholder_only_text_gives_no_rows():
    assert rows("NCT00005407") == []


def test_pdq_format_subheadings_and_placeholders():
    r = rows("NCT00002807")
    assert counts("NCT00002807") == {"inclusion": 22}
    assert r[0]["heading"] == "DISEASE CHARACTERISTICS" and r[0]["n_children"] == 2
    hema = [x["text"] for x in r if x["heading"] == "PATIENT CHARACTERISTICS > Hematopoietic"]
    assert hema == ["WBC at least 2,000/mm^3", "Platelet count at least 100,000/mm^3", "Hemoglobin at least 10 g/dL"]
    # "Age: Not specified" / "Hepatic: Not specified" are placeholders and are dropped
    assert not any(x["text"] == "Not specified" for x in r)


def test_inline_enumeration_and_markdown_escapes():
    r = rows("NCT04481607")
    assert counts("NCT04481607") == {"inclusion": 5, "exclusion": 3}
    assert texts("NCT04481607", "inclusion")[1:3] == [
        "Advanced solid tumors or hematological malignancy.",
        "Adequate laboratory indicators.",
    ]
    assert all("\\" not in x["text"] and "<!--" not in x["text"] for x in r)
    assert texts("NCT04481607", "exclusion")[1].startswith("Previous anti-tumor treatment: Has received IDH1")


def test_full_width_numbers_and_mixed_chinese():
    inc = texts("NCT03576807", "inclusion")
    assert counts("NCT03576807") == {"inclusion": 10, "exclusion": 7}
    assert inc[1] == "The patient's age is between 10 and 80 years old."
    assert "ECOG\u8bc4\u5206≤2." in inc  # Chinese: "ECOG score <= 2."


def test_multiple_cohorts_keep_cohort_in_heading():
    r = rows("NCT05703607")
    assert counts("NCT05703607") == {"inclusion": 14, "exclusion": 32}
    assert r[0]["heading"] == "Substudy A: Group 1 to Group 10 > Inclusion Criteria"
    heads = {x["heading"] for x in r}
    assert "Substudy A: Group 11 to Group 14 > Inclusion Criteria" in heads
    assert "SubStudy B > Exclusion Criteria" in heads
    # no cohort label leaks in as a criterion
    assert not any(x["text"].startswith("Substudy A:") for x in r)
    # seq restarts per polarity, ids are unique and dense
    ids = [x["criterion_id"] for x in r]
    assert len(ids) == len(set(ids))
    assert [x["seq"] for x in r if x["polarity"] == "exclusion"] == list(range(1, 33))


def test_several_inclusion_groups():
    r = rows("NCT01503307")
    assert counts("NCT01503307") == {"inclusion": 4, "exclusion": 1}
    assert r[3]["heading"] == "Inclusion Criteria for Infant"


def test_same_level_disjunctive_list_is_one_row():
    inc = [x for x in rows("NCT01820507") if x["polarity"] == "inclusion"]
    assert len(inc) == 1
    assert inc[0]["n_children"] == 9
    assert inc[0]["text"].startswith("Patients mechanically ventilated for > 48 hours and at least one of the following: >65 years;")
    assert counts("NCT01820507")["exclusion"] == 6


def test_prose_lead_ins_become_subheadings():
    r = rows("NCT06024707")
    assert counts("NCT06024707") == {"inclusion": 6, "exclusion": 9}
    assert r[0]["text"] == "Severe asthma based on the definition by the 2022 GINA guidelines."
    assert r[0]["heading"].startswith("Inclusion Criteria > In order to be eligible")
    # the exclusion lead-in says "any of the following" but under exclusion the list is not merged
    assert r[6]["polarity"] == "exclusion" and r[6]["n_children"] == 0


def test_headings_without_colon():
    assert counts("NCT05043207") == {"inclusion": 5, "exclusion": 6}
    assert texts("NCT05043207", "inclusion")[2] == "Danish native speaker."


def test_alpha_items_after_prose_lead_in():
    r = rows("NCT05630807")
    assert counts("NCT05630807") == {"inclusion": 5, "exclusion": 14}
    assert r[6]["heading"] == "Exclusion criteria > Co-infection with"


def test_french_non_inclusion_is_exclusion():
    r = rows("NCT02538939")
    assert counts("NCT02538939") == {"inclusion": 7, "exclusion": 18}
    assert r[0]["heading"] == "Critères d'inclusion"
    assert r[7]["heading"] == "Critères de non-inclusion"
    assert r[4]["n_children"] == 2


def test_hierarchical_numbering_stays_with_parent():
    r = rows("NCT07838207")
    assert counts("NCT07838207") == {"inclusion": 3, "exclusion": 7}
    assert r[1]["text"].startswith("Patients with: p53-abnormal (p53-abn) endometrial carcinoma.")
    assert "ER-negative NSMP tumours" in r[1]["text"]
    assert r[3]["text"] == "Molecular profile not available."


def test_nested_or_list_in_inclusion():
    inc = texts("NCT04827407", "inclusion")
    assert len(inc) == 6
    assert inc[3].startswith("Hypotension requiring vasopressor support")
    assert "Norepinephrine> 0.05 µg/kg/min" in inc[3]


def test_disjunctive_bullet_lead_in_absorbs_numbered_children():
    r = rows("NCT07686042")
    inv = [x for x in r if x["text"].startswith("Investigations: ≥1 of the following")]
    assert len(inv) == 1 and inv[0]["n_children"] == 3


# ----------------------------------------------------------------------------- synthetic edge cases


def test_inline_heading_with_content():
    r = split_criteria("Inclusion Criteria: Age 18-65 years\nExclusion Criteria: Pregnancy")
    assert [(x["polarity"], x["text"]) for x in r] == [("inclusion", "Age 18-65 years"), ("exclusion", "Pregnancy")]


def test_bulleted_headings_reroot_their_children():
    t = "1. Inclusion criteria:\n   * Age > 18\n   * BMI < 30\n2. Exclusion criteria:\n   * Pregnancy"
    r = split_criteria(t)
    assert [(x["polarity"], x["text"]) for x in r] == [
        ("inclusion", "Age > 18"), ("inclusion", "BMI < 30"), ("exclusion", "Pregnancy")]


def test_inclusion_and_exclusion_heading_is_unknown():
    r = split_criteria("Inclusion and Exclusion Criteria:\n\n* Adults\n* No pregnancy")
    assert {x["polarity"] for x in r} == {"unknown"}


def test_lazy_continuation_and_indented_paragraph():
    t = "Inclusion Criteria:\n\n* Age 18 or older and\nable to consent\n* Diabetes\n\n  diagnosed > 1 year ago\n* BMI < 40"
    r = split_criteria(t)
    assert [x["text"] for x in r] == ["Age 18 or older and able to consent", "Diabetes diagnosed > 1 year ago", "BMI < 40"]


def test_empty_and_none():
    assert split_criteria(None) == []
    assert split_criteria("   \n ") == []


def test_ids_are_stable_across_runs():
    a = rows("NCT05703607")
    b = rows("NCT05703607")
    assert a == b


def test_hash_normalisation():
    assert normalize_for_hash("  Age ≥ 18 years. ") == "age >= 18 years"
    assert text_hash("Age >= 18 years") == text_hash("age ≥18  years")
    assert text_hash("Pregnant or breast-feeding women") == text_hash("pregnant or breast feeding women.")
    # comparison signs are kept, so opposite thresholds do not collide
    assert text_hash("Age < 18 years") != text_hash("Age > 18 years")


@pytest.mark.parametrize("nct", sorted(FIX))
def test_row_invariants(nct):
    for r in rows(nct):
        assert r["criterion_id"] == f"{nct}:{ {'inclusion': 'inc', 'exclusion': 'exc', 'unknown': 'unk'}[r['polarity']] }:{r['seq']}"
        assert r["text"] == " ".join(r["text"].split())
        assert r["n_chars"] == len(r["text"]) > 0
        assert len(r["text_hash"]) == 40


def test_flat_list_nested_under_double_glyph_item():
    # registry markdown sometimes nests a whole flat "•" list under its first item
    t = "Exclusion Criteria:\n\n* • Prior anti-PD-1 therapy\n\n  * Active autoimmune disease\n  * Interstitial lung disease\n\n    * including pneumonitis\n* Pregnancy"
    r = split_criteria(t)
    assert [x["text"] for x in r] == [
        "Prior anti-PD-1 therapy", "Active autoimmune disease",
        "Interstitial lung disease; including pneumonitis", "Pregnancy"]


def test_html_entities_and_heading_bullet_with_none():
    t = ("Inclusion Criteria:\n\n* ALT \\&lt; 2 x ULN\n* Partner\\&#39;s consent\n\n"
         "Exclusion Criteria:\n\n* Specific additional exclusion criteria for cohort B: None")
    r = split_criteria(t)
    assert [x["text"] for x in r] == ["ALT < 2 x ULN", "Partner's consent"]


def test_stray_marker_characters_are_removed():
    t = 'Exclusion Criteria:\n\n* *Pregnancy\n* - Smoking.\n* ) Age >= 18\n* "Informed consent"\n* <18 years\n\nOther:--\n\n* No HIV'
    r = split_criteria(t)
    assert [x["text"] for x in r] == ["Pregnancy", "Smoking.", "Age >= 18", "Informed consent", "<18 years", "No HIV"]
    assert r[-1]["heading"] == "Exclusion Criteria > Other"
