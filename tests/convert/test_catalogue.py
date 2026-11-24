from __future__ import annotations

from ctm.convert.catalogue import Catalogue, build_catalogue, vocabulary_keys



def test_groups_expand_to_all_family_codes(cat):
    t2 = cat[cat.find("cond", "Type 2 diabetes")]
    assert t2.codes == ("SNOMED:44054006", "SNOMED:90781000119102")
    bc = cat[cat.find("cond", "Breast cancer")]
    assert "ICD10:C50.911" in bc.codes and "SNOMED:254837009" in bc.codes


def test_social_and_dental_codes_are_left_out(cat):
    names = " ".join(e.name for e in cat.entries.values())
    assert "employment" not in names.lower()
    assert "gingivitis" not in names.lower()
    assert "dental" not in names.lower()
    assert not any(c.startswith("CDT:") for e in cat.entries.values() for c in e.codes)
    assert "Stress level" not in names


def test_identical_code_sets_are_not_repeated(cat):
    seen = [(e.kind, e.codes) for e in cat.entries.values()]
    assert len(seen) == len(set(seen))


def test_ingredient_entry_covers_every_product_containing_it(cat):
    flu = cat[cat.find("med", "fluticasone")]
    assert set(flu.codes) == {"RXNORM:896209", "RXNORM:1000001"}
    ins = cat[cat.find("med", "CLASS insulin")]
    assert set(ins.codes) == {"RXNORM:106892", "RXNORM:311034"}
    assert ins.members == ("insulin isophane human", "insulin regular human")


def test_class_with_route_filter(cat):
    ics = cat[cat.find("med", "CLASS inhaled corticosteroid")]
    assert ics.codes == ("RXNORM:896209",)  # the nasal spray is not inhaled


def test_class_without_members_in_data_is_absent(cat):
    assert not any(e.name.startswith("CLASS SGLT2") for e in cat.entries.values())


def test_lab_units_and_text_values(cat):
    egfr = cat[cat.find("lab", "eGFR")]
    assert egfr.units == ("mL/min/{1.73_m2}", "mL/min")
    smoke = cat[cat.find("lab", "Tobacco")]
    assert smoke.value_type == "text"
    assert smoke.text_values[0] == "Never smoked tobacco (finding)"
    crea = cat[cat.find("lab", "Creatinine")]
    assert crea.codes == ("LOINC:2160-0", "LOINC:38483-4")


def test_every_code_exists_in_vocabulary(cat, vocab_dir):
    keys = vocabulary_keys(vocab_dir)
    for e in cat.entries.values():
        for c in e.codes:
            assert f"{e.kind}:{c}" in keys


def test_ids_are_deterministic_and_json_roundtrip(vocab_dir, cat, profile):
    again = build_catalogue(vocab_dir, profile, min_patients=1)
    assert [(e.id, e.codes) for e in again.entries.values()] == [(e.id, e.codes) for e in cat.entries.values()]
    back = Catalogue.from_json(cat.to_json())
    assert back.render() == cat.render()


def test_render_lines(cat):
    txt = cat.render()
    assert "## CONDITIONS" in txt and "## LABS" in txt and "## MEDICATIONS" in txt and "## PROCEDURES" in txt
    assert '"Smokes tobacco daily (finding)"' in txt
    assert "[%] range 4-9" in txt
