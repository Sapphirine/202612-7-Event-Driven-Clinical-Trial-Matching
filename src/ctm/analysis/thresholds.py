"""Numeric eligibility thresholds read out of converted rules (Experiment 6).

A ``lab`` atom with ``min`` / ``max`` says "the latest value lies in [min, max]". Whether that range is where the
patient is *eligible* depends on the criterion's polarity and on how many ``not`` nodes sit above the atom:
inclusion and an even number of ``not`` -> the range is eligible; exclusion (or an odd number of ``not``) -> the
range is excluded. From this each bound becomes one *eligibility limit*:

* eligible range [min, ...)  -> lower limit = min   (patient needs value >= min)
* eligible range (..., max]  -> upper limit = max
* excluded range [min, ...)  -> upper limit = min   (patient needs value < min)
* excluded range (..., max]  -> lower limit = max   (patient needs value > max)

An excluded two-sided band (e.g. "exclude 7 <= HbA1c <= 8") gives two limits that are not a simple interval; it
is reported with ``kind = "band"`` and left out of the limit histograms. Atoms inside ``or`` / ``and`` with other
atoms are kept: the limit is then conditional on the other parts, which is noted in ``n_atoms``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterator

# LOINC code -> short name used in tables and figures (the labs with the most numeric atoms in the rules)
LABS: dict[str, tuple[str, str]] = {
    "LOINC:33914-3": ("egfr", "eGFR (mL/min/1.73 m\u00b2)"),
    "LOINC:4548-4": ("hba1c", "HbA1c (%)"),
    "LOINC:39156-5": ("bmi", "BMI (kg/m\u00b2)"),
    "LOINC:8480-6": ("sbp", "Systolic BP (mmHg)"),
    "LOINC:8462-4": ("dbp", "Diastolic BP (mmHg)"),
    "LOINC:14959-1": ("uacr", "UACR (mg/g)"),
    "LOINC:718-7": ("hb", "Haemoglobin (g/dL)"),
    "LOINC:10230-1": ("lvef", "LVEF (%)"),
}


@dataclass(frozen=True)
class Limit:
    lab: str          # short name from LABS
    side: str         # "lower" (needs value >= / > limit) or "upper" (needs value <= / < limit)
    value: float
    kind: str         # "limit" or "band" (one half of an excluded two-sided band)
    n_atoms: int      # atoms in the whole criterion (1 = the threshold is the whole criterion)


def _walk(node: Any, negs: int) -> Iterator[tuple[dict, int]]:
    if isinstance(node, dict):
        t = node.get("type")
        if t == "not":
            yield from _walk(node.get("item", node.get("items")), negs + 1)
            return
        if t in ("and", "or"):
            for it in node.get("items", []):
                yield from _walk(it, negs)
            return
        yield node, negs
    elif isinstance(node, list):
        for it in node:
            yield from _walk(it, negs)


def iter_atoms_with_negation(expr: Any) -> Iterator[tuple[dict, int]]:
    """Yield (atom, number of enclosing ``not`` nodes) for every atom of a rule expression."""
    yield from _walk(expr, 0)


def lab_limits(record: dict) -> list[Limit]:
    """Eligibility limits of the known LABS in one converted criterion record (status ``rule`` only)."""
    if record.get("status") != "rule" or not record.get("expr"):
        return []
    pol = record.get("polarity")
    if pol not in ("inclusion", "exclusion"):
        return []
    atoms = list(iter_atoms_with_negation(record["expr"]))
    out: list[Limit] = []
    for atom, negs in atoms:
        if atom.get("type") != "lab":
            continue
        code = next((c for c in atom.get("codes", []) if c in LABS), None)
        if code is None:
            continue
        lo, hi = atom.get("min"), atom.get("max")
        if lo is None and hi is None:
            continue
        eligible = (pol == "inclusion") == (negs % 2 == 0)
        name = LABS[code][0]
        n = len(atoms)
        if eligible:
            if lo is not None:
                out.append(Limit(name, "lower", float(lo), "limit", n))
            if hi is not None:
                out.append(Limit(name, "upper", float(hi), "limit", n))
        else:
            kind = "band" if (lo is not None and hi is not None) else "limit"
            if lo is not None:
                out.append(Limit(name, "upper", float(lo), kind, n))
            if hi is not None:
                out.append(Limit(name, "lower", float(hi), kind, n))
    return out
