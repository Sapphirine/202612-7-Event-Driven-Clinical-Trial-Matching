"""[shifted_bound] warning: strict inequalities written as shifted numbers (warning only)."""
from __future__ import annotations

from ctm.rules import check_criterion, criterion_warnings, validate_criterion


def _rec(lo=None, hi=None):
    e = {"type": "lab", "concept": "UACR", "codes": ["LOINC:14959-1"], "unit": "mg/g"}
    if lo is not None:
        e["min"] = lo
    if hi is not None:
        e["max"] = hi
    return {"criterion_id": "NCT00000001:inc:1", "text": "t", "status": "rule", "expr": e}


def test_shifted_bounds_warn_but_stay_valid():
    for lo, hi in ((200, 4999.99), (30.01, None), (None, 69.999)):
        rec = _rec(lo, hi)
        assert validate_criterion(rec) == []
        w = criterion_warnings(rec)
        assert len(w) == 1 and w[0].startswith("[shifted_bound]")


def test_ordinary_bounds_do_not_warn():
    for lo, hi in ((30, 60), (34.9, None), (None, 7.5), (0.01, None), (2.25, 10.5)):
        assert criterion_warnings(_rec(lo, hi)) == []


def test_warning_inside_logic_and_with_check_criterion():
    rec = _rec()
    rec["expr"] = {"type": "not", "item": {**_rec(None, 9.99)["expr"]}}
    crit, errors, warnings = check_criterion(rec)
    assert crit is not None and errors == [] and warnings[0].startswith("[shifted_bound]")
