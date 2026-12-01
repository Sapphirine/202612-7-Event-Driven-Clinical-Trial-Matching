"""Trial-level condition labels used by the registry-wide charts.

* ``focus_matcher``: the eight focus diseases, with the exact rule of ``jobs/03_registry_stats.py`` (read from the
  ``focus_rule`` entry that job writes into ``data/processed/stats/job03_stats.json``, so both stay identical).
* ``broad_groups``: broad condition groups from the MeSH terms and MeSH ancestors that ClinicalTrials.gov derives
  for each trial. A trial can belong to several groups; trials without any MeSH condition term form their own
  group.
"""

from __future__ import annotations

import re
from typing import Callable, Iterable

DISEASE_LABELS = {
    "type2_diabetes": "Type 2 diabetes", "hypertension": "Hypertension", "chronic_kidney_disease": "Chronic kidney disease",
    "asthma": "Asthma", "copd": "COPD", "breast_cancer": "Breast cancer", "colorectal_cancer": "Colorectal cancer",
    "lung_cancer": "Lung cancer",
}

# MeSH category (top-level C/F tree names as they appear among the derived ancestors) -> figure label
BROAD_GROUPS = {
    "Neoplasms": "Neoplasms",
    "Cardiovascular Diseases": "Cardiovascular",
    "Nervous System Diseases": "Nervous system",
    "Mental Disorders": "Mental disorders",
    "Infections": "Infections",
    "Respiratory Tract Diseases": "Respiratory",
    "Nutritional and Metabolic Diseases": "Nutritional/metabolic",
    "Digestive System Diseases": "Digestive system",
    "Urogenital Diseases": "Urogenital",
    "Immune System Diseases": "Immune system",
    "Musculoskeletal Diseases": "Musculoskeletal",
    "Skin and Connective Tissue Diseases": "Skin/connective tissue",
}
NO_MESH = "No MeSH condition term"


def focus_matcher(focus_rule: dict) -> Callable[[Iterable[str] | None, Iterable[str] | None], list[str]]:
    """Return f(conditions, mesh_terms) -> list of focus diseases the trial belongs to."""
    comp = {}
    for name, r in focus_rule.items():
        comp[name] = (re.compile("(?i)(" + r["cond"] + ")"),
                      re.compile("(?i)(" + r["cond_not"] + ")") if r.get("cond_not") else None,
                      re.compile("(?i)^(" + r["mesh"] + ")$"))

    def f(conditions, mesh_terms) -> list[str]:
        out = []
        conds = [] if conditions is None else list(conditions)
        mesh = [] if mesh_terms is None else list(mesh_terms)
        for name, (cp, npat, mp) in comp.items():
            by_text = any(cp.search(c) and not (npat and npat.search(c)) for c in conds)
            if by_text or any(mp.search(m) for m in mesh):
                out.append(name)
        return out

    return f


def broad_groups(mesh_terms, mesh_ancestors) -> list[str]:
    terms = set() if mesh_terms is None else set(mesh_terms)
    if not terms:
        return [NO_MESH]
    allt = terms | (set() if mesh_ancestors is None else set(mesh_ancestors))
    return [lab for key, lab in BROAD_GROUPS.items() if key in allt]


def period_of(year) -> str | None:
    """Five-year periods used in results/01 (the first one is 1999-2005, the last one is open-ended)."""
    if year is None:
        return None
    y = int(year)
    if y <= 2005:
        return "1999-2005"
    if y <= 2010:
        return "2006-2010"
    if y <= 2015:
        return "2011-2015"
    if y <= 2020:
        return "2016-2020"
    return "2021-2026"


PERIODS = ["1999-2005", "2006-2010", "2011-2015", "2016-2020", "2021-2026"]
