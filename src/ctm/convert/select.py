"""Pilot selection: trials of the focus diseases and their criteria (host-side pyarrow/pandas).

The disease matching rule is read from ``jobs/03_registry_stats.py`` itself (the
``CANCER`` and ``DISEASES`` assignments are extracted with :mod:`ast`), so the
pilot uses exactly the same rule as the registry statistics. The rule there is
written for Spark (Java regex, ``rlike`` = search; MeSH = whole-term match);
the patterns use only syntax that Python's :mod:`re` reads the same way.
"""
from __future__ import annotations

import ast
import random
import re
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds

ROOT = Path(__file__).resolve().parents[3]
JOB03 = ROOT / "jobs" / "03_registry_stats.py"
FIVE = ["type2_diabetes", "hypertension", "chronic_kidney_disease", "asthma", "copd"]
CANCERS = ["breast_cancer", "colorectal_cancer", "lung_cancer"]


def load_disease_rules(path: Path = JOB03) -> dict[str, dict]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    ns: dict = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id in ("CANCER", "DISEASES")
                                                for t in node.targets):
            exec(compile(ast.Module([node], []), str(path), "exec"), {}, ns)  # literals and string concat only
    return ns["DISEASES"]


def compile_rules(rules: dict[str, dict]) -> dict[str, tuple]:
    out = {}
    for name, r in rules.items():
        out[name] = (re.compile(r["cond"], re.I),
                     re.compile(r["cond_not"], re.I) if r["cond_not"] else None,
                     re.compile(r"^(" + r["mesh"] + r")$", re.I))
    return out


def diseases_of(conditions, mesh_terms, compiled) -> list[str]:
    out = []
    conditions = list(conditions) if conditions is not None else []
    mesh_terms = list(mesh_terms) if mesh_terms is not None else []
    for name, (cp, np_, mp) in compiled.items():
        by_text = any(cp.search(c) and not (np_ and np_.search(c)) for c in conditions if c)
        by_mesh = any(mp.match(m) for m in mesh_terms if m)
        if by_text or by_mesh:
            out.append(name)
    return out


def load_recruiting_trials(trials_dir: Path) -> pd.DataFrame:
    t = ds.dataset(str(trials_dir), format="parquet").to_table(
        columns=["nct_id", "brief_title", "official_title", "overall_status", "study_type", "conditions",
                 "condition_mesh_terms", "sex", "min_age_years", "max_age_years", "min_age_raw", "max_age_raw"],
        filter=(ds.field("study_type") == "INTERVENTIONAL") & (ds.field("overall_status") == "RECRUITING"))
    df = t.to_pandas()
    compiled = compile_rules(load_disease_rules())
    df["diseases"] = [diseases_of(c, m, compiled) for c, m in zip(df.conditions, df.condition_mesh_terms)]
    return df[df.diseases.map(len) > 0].sort_values("nct_id").reset_index(drop=True)


def load_criteria(criteria_dir: Path, nct_ids) -> pd.DataFrame:
    t = ds.dataset(str(criteria_dir), format="parquet").to_table(
        columns=["criterion_id", "nct_id", "polarity", "seq", "text", "heading", "text_hash"],
        filter=ds.field("nct_id").isin(list(nct_ids)))
    return t.to_pandas().sort_values(["nct_id", "polarity", "seq"]).reset_index(drop=True)


def select_pilot_trials(trials: pd.DataFrame, crit_counts: dict[str, int], per_disease: int = 20,
                        seed: int = 6893) -> pd.DataFrame:
    """20 trials per non-cancer focus disease, no trial twice, only trials with criteria rows."""
    rng = random.Random(seed)
    chosen: list[tuple[str, str]] = []
    taken: set[str] = set()
    for d in FIVE:
        pool = sorted(n for n, ds_ in zip(trials.nct_id, trials.diseases)
                      if d in ds_ and n not in taken and crit_counts.get(n, 0) > 0)
        pick = sorted(rng.sample(pool, per_disease))
        for n in pick:
            chosen.append((n, d))
            taken.add(n)
    tag = dict(chosen)
    sel = trials[trials.nct_id.isin(tag)].copy()
    sel["disease"] = sel.nct_id.map(tag)
    return sel.sort_values(["disease", "nct_id"]).reset_index(drop=True)
