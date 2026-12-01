from ctm.analysis.thresholds import iter_atoms_with_negation, lab_limits

EGFR = ["LOINC:33914-3"]
A1C = ["LOINC:4548-4"]


def rec(polarity, expr, status="rule"):
    return {"status": status, "polarity": polarity, "expr": expr}


def lab(codes, **kw):
    return {"type": "lab", "concept": "x", "codes": codes, **kw}


def test_inclusion_range_gives_lower_and_upper():
    lim = lab_limits(rec("inclusion", lab(A1C, min=7.0, max=10.5)))
    assert {(l.lab, l.side, l.value) for l in lim} == {("hba1c", "lower", 7.0), ("hba1c", "upper", 10.5)}
    assert all(l.kind == "limit" and l.n_atoms == 1 for l in lim)


def test_exclusion_flips_side():
    # exclude eGFR < 30  -> eligible needs eGFR >= 30 (a lower limit)
    lim = lab_limits(rec("exclusion", lab(EGFR, max=30, max_exclusive=True)))
    assert [(l.side, l.value) for l in lim] == [("lower", 30.0)]


def test_not_flips_again():
    lim = lab_limits(rec("exclusion", {"type": "not", "item": lab(EGFR, min=60)}))
    assert [(l.side, l.value) for l in lim] == [("lower", 60.0)]


def test_excluded_band_marked():
    lim = lab_limits(rec("exclusion", lab(A1C, min=7, max=8)))
    assert {l.kind for l in lim} == {"band"}


def test_non_rule_and_unknown_labs_ignored():
    assert lab_limits(rec("inclusion", lab(A1C, min=7), status="text")) == []
    assert lab_limits(rec("inclusion", lab(["LOINC:0000-0"], min=7))) == []
    assert lab_limits(rec("unknown", lab(A1C, min=7))) == []


def test_atoms_in_or_counted():
    expr = {"type": "or", "items": [lab(EGFR, max=45), {"type": "condition", "concept": "c", "codes": ["S:1"]}]}
    lim = lab_limits(rec("exclusion", expr))
    assert [(l.side, l.value, l.n_atoms) for l in lim] == [("lower", 45.0, 2)]
    assert len(list(iter_atoms_with_negation(expr))) == 2
