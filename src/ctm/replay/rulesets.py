"""Loading a rule set (criteria JSONL + trials JSON) for the replay.

Rules file: one rule-format-v1 criterion record per line (``criterion_id``,
``text``, ``status``, ``expr`` / ``text_depends_on``, ...). Fields outside the
format (for example bookkeeping added by a converter) are dropped and counted.

Trials file (optional): a JSON list of trial objects, or ``{"trials": [...]}``.
Fields used (several spellings accepted):

* ``nct_id``
* age limits in years: ``min_age_years`` / ``max_age_years`` (or ``min_age`` /
  ``max_age``; ``None`` = no limit)
* ``sex``: ``ALL`` / ``FEMALE`` / ``MALE`` (or ``gender``)
* the disease(s) the trial was selected for: ``focus`` (string or list; also
  ``focus_diseases`` / ``diseases`` / ``disease`` / ``category``) using the
  names of :data:`FOCUS_ALIASES`; if absent, guessed from ``conditions`` text.

Disease code sets come from ``data/processed/events/_MANIFEST.json``
(``focus_code_sets``, built by ``ctm.patients.focus``).
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

from ctm.rules import parse_criteria
from ctm.rules.keys import code_key
from ctm.rules.model import Criterion
from ctm.rules.validate import CRITERION_FIELDS, DERIVED_FIELDS

FOCUS_ALIASES = {
    "type2_diabetes": "type2_diabetes", "t2d": "type2_diabetes", "t2dm": "type2_diabetes",
    "type 2 diabetes": "type2_diabetes", "diabetes": "type2_diabetes",
    "hypertension": "hypertension", "htn": "hypertension",
    "ckd": "ckd", "chronic kidney disease": "ckd", "chronic_kidney_disease": "ckd",
    "asthma": "asthma",
    "copd": "copd", "chronic obstructive pulmonary disease": "copd",
    "breast_cancer": "breast_cancer", "colorectal_cancer": "colorectal_cancer", "lung_cancer": "lung_cancer",
}

# Fallback when a trial record names no focus disease: regexes on condition strings.
_CONDITION_PATTERNS = {
    "type2_diabetes": r"type\s*(2|ii)\s*diabet|t2dm|diabetes mellitus,? type 2|non.?insulin.?dependent",
    "hypertension": r"hypertensi",
    "ckd": r"chronic kidney|chronic renal|\bckd\b|end.?stage (renal|kidney)|diabetic nephropathy",
    "asthma": r"asthma",
    "copd": r"\bcopd\b|chronic obstructive|emphysema",
}


@dataclass(frozen=True)
class TrialMeta:
    nct_id: str
    min_age: float | None = None
    max_age: float | None = None
    sex: str = "ALL"
    diseases: tuple[str, ...] = ()
    primary: str | None = None  # the trial's primary disease (``disease`` field), else its first disease
    disease_keys: frozenset[str] = field(default_factory=frozenset)
    title: str | None = None


@dataclass
class RuleSet:
    name: str
    criteria: list[Criterion]
    trials: dict[str, TrialMeta]
    info: dict[str, Any]


def load_criteria(path: str | Path) -> tuple[list[Criterion], dict]:
    """Parse a criteria JSONL file. Returns (criteria, info about dropped fields)."""
    recs, dropped = [], {}
    with Path(path).open(encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            obj = json.loads(line)
            extra = set(obj) - CRITERION_FIELDS - DERIVED_FIELDS
            for k in extra:
                dropped[k] = dropped.get(k, 0) + 1
                obj.pop(k)
            recs.append(obj)
    crits = parse_criteria(recs)
    return crits, {"records": len(recs), "dropped_fields": dropped}


def load_code_sets(manifest: str | Path) -> dict[str, frozenset[str]]:
    """Disease name -> set of ``cond:SYSTEM:code`` keys, from the events manifest."""
    m = json.loads(Path(manifest).read_text(encoding="utf-8"))
    out = {}
    for name, rows in m["focus_code_sets"].items():
        out[name] = frozenset(code_key("cond", r[0], r[1]) for r in rows)
    return out


def _first(d: dict, *names):
    for n in names:
        if n in d and d[n] is not None:
            return d[n]
    return None


def _focus_of(rec: dict) -> tuple[str, ...]:
    v = _first(rec, "focus", "focus_diseases", "diseases", "disease", "category", "focus_category")
    names: list[str] = []
    if v is not None:
        for x in ([v] if isinstance(v, str) else list(v)):
            k = FOCUS_ALIASES.get(str(x).strip().lower())
            if k and k not in names:
                names.append(k)
    if not names:
        conds = rec.get("conditions") or []
        if isinstance(conds, str):
            conds = [conds]
        for name, pat in _CONDITION_PATTERNS.items():
            if any(re.search(pat, c, re.I) for c in conds):
                names.append(name)
    return tuple(names)


def _age(v) -> float | None:
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    m = re.match(r"\s*(\d+(?:\.\d+)?)\s*(year|month|week|day)?", str(v), re.I)
    if not m:
        return None
    n = float(m.group(1))
    unit = (m.group(2) or "year").lower()
    return n / {"year": 1, "month": 12, "week": 52.1775, "day": 365.25}[unit]


def _sex(v) -> str:
    s = str(v or "ALL").strip().upper()
    return {"F": "FEMALE", "FEMALE": "FEMALE", "M": "MALE", "MALE": "MALE"}.get(s, "ALL")


def trial_meta(rec: dict, code_sets: dict[str, frozenset[str]]) -> TrialMeta:
    """One trial record (the fields listed in the module docstring) -> :class:`TrialMeta`."""
    dis = tuple(d for d in _focus_of(rec) if d in code_sets)
    keys = frozenset().union(*(code_sets[d] for d in dis)) if dis else frozenset()
    return TrialMeta(
        nct_id=rec["nct_id"],
        min_age=_age(_first(rec, "min_age_years", "min_age", "minimum_age")),
        max_age=_age(_first(rec, "max_age_years", "max_age", "maximum_age")),
        sex=_sex(_first(rec, "sex", "gender")),
        diseases=dis,
        primary=(FOCUS_ALIASES.get(str(rec.get("disease") or "").strip().lower()) or (dis[0] if dis else None)),
        disease_keys=keys,
        title=rec.get("brief_title") or rec.get("title"),
    )


def load_trials(path: str | Path | None, criteria: Iterable[Criterion],
                code_sets: dict[str, frozenset[str]]) -> tuple[dict[str, TrialMeta], dict]:
    """Trial metadata for every trial that has criteria. Missing file -> no limits, no disease."""
    ncts = sorted({c.nct_id for c in criteria})
    recs: dict[str, dict] = {}
    if path is not None and Path(path).is_file():
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            raw = raw.get("trials", list(raw.values()))
        for r in raw:
            recs[r["nct_id"]] = r
    out: dict[str, TrialMeta] = {}
    missing, no_disease = [], []
    for nct in ncts:
        r = recs.get(nct)
        if r is None:
            missing.append(nct)
            out[nct] = TrialMeta(nct)
            no_disease.append(nct)
            continue
        out[nct] = trial_meta(r, code_sets)
        if not out[nct].diseases:
            no_disease.append(nct)
    info = {"trials_with_criteria": len(ncts), "trials_in_file": len(recs),
            "trials_missing_from_file": missing, "trials_without_disease": no_disease,
            "trials_by_disease": _count_by_disease(out)}
    return out, info


def _count_by_disease(trials: dict[str, TrialMeta]) -> dict[str, int]:
    c: dict[str, int] = {}
    for t in trials.values():
        for d in t.diseases or ("(none)",):
            c[d] = c.get(d, 0) + 1
    return dict(sorted(c.items()))


def load_ruleset(rules: str | Path, trials: str | Path | None, manifest: str | Path,
                 name: str | None = None) -> RuleSet:
    crits, cinfo = load_criteria(rules)
    code_sets = load_code_sets(manifest)
    tmeta, tinfo = load_trials(trials, crits, code_sets)
    statuses: dict[str, int] = {}
    for c in crits:
        statuses[c.status] = statuses.get(c.status, 0) + 1
    info = {
        "rules_file": str(rules), "trials_file": str(trials) if trials else None,
        "criteria": len(crits), "criteria_by_status": dict(sorted(statuses.items())),
        "time_sensitive_rules": sum(1 for c in crits if c.status == "rule" and c.time_sensitive),
        "text_wildcard": sum(1 for c in crits if c.status == "text" and "*" in c.depends_on),
        **cinfo, **tinfo,
    }
    return RuleSet(name or Path(rules).stem, crits, tmeta, info)


def default_trials_path(rules: str | Path) -> Path | None:
    """``criteria_rules.jsonl`` -> sibling ``trials.json``; ``x_rules.jsonl`` -> ``x_trials.json``."""
    p = Path(rules)
    for cand in (p.with_name("trials.json"), p.with_name(p.stem.replace("rules", "trials") + ".json")):
        if cand.is_file():
            return cand
    return None
