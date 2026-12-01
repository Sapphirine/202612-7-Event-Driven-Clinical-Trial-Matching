"""From an update message to a trial *version*: scope, split criteria, rules, version hash.

Scope (as the full conversion, scope A of jobs/05 ``select-a``): interventional,
recruiting, at least one of the five non-cancer focus diseases by the disease rule
of jobs/03 (conditions text or MeSH terms), and at least one criterion after
splitting. A trial that leaves the scope (for example it stops recruiting) is
withdrawn: its pairs are removed.

Rules of a criterion, in this order (no model is ever called here):

1. ``base``   the base rule set has the same ``criterion_id`` with the same
              ``text_hash``: its record is reused as it is;
2. ``cache``  the conversion output (``converted.jsonl``, keyed by ``text_hash``)
              has the text: the record is assembled from it exactly as
              jobs/05 ``assemble`` does;
3. ``unconverted``  otherwise. The criterion becomes a text criterion that
              depends on everything (``text_depends_on = ["*"]``) and is marked
              ``meta.unconverted = true``: it is always pending (unknown), never
              dropped, and counted. Converting it costs money and is left to the
              converter (see ``ctm.trialupd.estimate``).

The version hash covers what matching depends on: the trial's gate fields (age
limits, sex, focus diseases) and every criterion record without provenance
(``meta`` other than ``unconverted``). The same eligibility text and the same
limits give the same hash, so a re-sent or unchanged update is recognised.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Mapping

from ctm.replay.rulesets import TrialMeta, trial_meta
from ctm.rules import validate_criterion
from ctm.trials.split import split_study

FIVE = ("type2_diabetes", "hypertension", "chronic_kidney_disease", "asthma", "copd")
POLARITY_ORDER = {"inclusion": 0, "exclusion": 1, "unknown": 2}
CACHE_FIELDS = ("status", "expr", "text_depends_on", "model", "prompt_version", "catalogue_version", "reason",
                "missing_concepts", "fallback", "opaque")
SOURCES = ("base", "cache", "unconverted")


def canonical(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def meta_key(m: TrialMeta) -> dict:
    """The gate fields of a trial (what the version hash covers besides the criteria)."""
    return {"min_age": m.min_age, "max_age": m.max_age, "sex": m.sex, "diseases": list(m.diseases),
            "primary": m.primary}


def criterion_key(rec: Mapping[str, Any]) -> dict:
    """A criterion record without provenance (the part that matching reads)."""
    out = {k: v for k, v in rec.items() if k != "meta"}
    if (rec.get("meta") or {}).get("unconverted"):
        out["unconverted"] = True
    return out


def version_hash(meta: TrialMeta, criteria: Iterable[Mapping[str, Any]]) -> str:
    crits = sorted((criterion_key(c) for c in criteria), key=lambda c: c["criterion_id"])
    return hashlib.sha1(canonical({"trial": meta_key(meta), "criteria": crits}).encode()).hexdigest()[:16]


def assemble_record(row: Mapping[str, Any], conv: Mapping[str, Any]) -> dict:
    """A rule-format record from a split row and its conversion (as jobs/05 ``assemble`` with ``--v3``)."""
    rec = {"criterion_id": row["criterion_id"], "nct_id": row["nct_id"], "polarity": row["polarity"],
           "text": row["text"], "status": conv["status"]}
    if conv["status"] == "rule":
        rec["expr"] = conv["expr"]
    elif conv["status"] == "text":
        rec["text_depends_on"] = conv.get("text_depends_on") or ["*"]
    rec["format_version"] = "1.1"
    rec["meta"] = {"text_hash": row["text_hash"], "model": conv.get("model"),
                   "prompt_version": conv.get("prompt_version"), "catalogue_version": conv.get("catalogue_version"),
                   "reason": conv.get("reason"), "missing_concepts": conv.get("missing_concepts"),
                   "fallback": conv.get("fallback"), "opaque": conv.get("opaque", [])}
    return rec


def unconverted_record(row: Mapping[str, Any]) -> dict:
    return {"criterion_id": row["criterion_id"], "nct_id": row["nct_id"], "polarity": row["polarity"],
            "text": row["text"], "status": "text", "text_depends_on": ["*"], "format_version": "1.1",
            "meta": {"text_hash": row["text_hash"], "unconverted": True}}


def is_unconverted(rec: Mapping[str, Any]) -> bool:
    return bool((rec.get("meta") or {}).get("unconverted"))


@dataclass
class Version:
    """One version of one trial, ready to match (or the reason it is not matched)."""

    nct_id: str
    in_scope: bool
    reason: str                                   # "ok" or why the trial is out of scope / withdrawn
    trial: dict = field(default_factory=dict)     # trial record (trials.json fields)
    criteria: list[dict] = field(default_factory=list)
    sources: dict[str, str] = field(default_factory=dict)   # criterion_id -> base | cache | unconverted
    hash: str | None = None

    @property
    def counts(self) -> dict[str, int]:
        c = Counter(self.sources.values())
        return {"criteria": len(self.criteria), **{s: c.get(s, 0) for s in SOURCES}}

    def unconverted(self) -> list[dict]:
        return [c for c in self.criteria if is_unconverted(c)]

    def to_bundle(self) -> dict:
        """What the evaluators need (JSON-able, shipped to Spark executors)."""
        return {"nct_id": self.nct_id, "hash": self.hash, "trial": self.trial, "criteria": self.criteria}


def load_jsonl(path: str | Path) -> Iterable[dict]:
    with Path(path).open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                yield json.loads(line)


class ConversionCache:
    """``text_hash`` -> conversion (only the fields records are assembled from); last line wins."""

    def __init__(self, entries: Mapping[str, Mapping[str, Any]] | None = None):
        self.entries: dict[str, dict] = {k: dict(v) for k, v in (entries or {}).items()}

    @classmethod
    def load(cls, *paths: str | Path) -> "ConversionCache":
        c = cls()
        for p in paths:
            if p is None or not Path(p).is_file():
                continue
            for r in load_jsonl(p):
                if r.get("status") in ("rule", "text", "unobservable", "human", "not_patient"):
                    c.entries[r["text_hash"]] = {k: r.get(k) for k in CACHE_FIELDS if k in r}
        return c

    def get(self, text_hash: str) -> dict | None:
        return self.entries.get(text_hash)

    def __len__(self) -> int:
        return len(self.entries)


class Resolver:
    """Builds trial versions from update messages, using the base rule set and the conversion cache."""

    def __init__(self, base_criteria: Iterable[Mapping[str, Any]], base_trials: Iterable[Mapping[str, Any]],
                 cache: ConversionCache, code_sets: Mapping[str, frozenset[str]], disease_rules=None):
        self.base_by_trial: dict[str, list[dict]] = {}
        self.base_by_id: dict[str, dict] = {}
        for r in base_criteria:
            r = dict(r)
            self.base_by_trial.setdefault(r["nct_id"], []).append(r)
            self.base_by_id[r["criterion_id"]] = r
        self.base_trials = {t["nct_id"]: dict(t) for t in base_trials}
        self.cache = cache
        self.code_sets = dict(code_sets)
        if disease_rules is None:
            from ctm.convert.select import compile_rules, load_disease_rules

            disease_rules = compile_rules(load_disease_rules())
        self.disease_rules = disease_rules

    @classmethod
    def from_files(cls, rules: str | Path, trials: str | Path, manifest: str | Path,
                   conversions: Iterable[str | Path]) -> "Resolver":
        from ctm.replay.rulesets import load_code_sets

        raw = json.loads(Path(trials).read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            raw = raw.get("trials", list(raw.values()))
        return cls(load_jsonl(rules), raw, ConversionCache.load(*conversions), load_code_sets(manifest))

    # -- pieces ---------------------------------------------------------------

    def meta(self, trial: Mapping[str, Any]) -> TrialMeta:
        return trial_meta(dict(trial), self.code_sets)

    def diseases(self, study: Mapping[str, Any]) -> list[str]:
        from ctm.convert.select import diseases_of

        return diseases_of(study.get("conditions"), study.get("condition_mesh_terms"), self.disease_rules)

    def in_base(self, nct_id: str) -> bool:
        return nct_id in self.base_by_trial

    def base_version(self, nct_id: str) -> Version | None:
        """The base rule set's version of a trial (None if the trial is not in it)."""
        crits = self.base_by_trial.get(nct_id)
        if not crits:
            return None
        trial = self.base_trials.get(nct_id, {"nct_id": nct_id})
        v = Version(nct_id, True, "ok", dict(trial), [dict(c) for c in crits],
                    {c["criterion_id"]: "base" for c in crits})
        v.hash = version_hash(self.meta(v.trial), v.criteria)
        return v

    def rule_for(self, row: Mapping[str, Any]) -> tuple[dict, str]:
        b = self.base_by_id.get(row["criterion_id"])
        if b is not None and (b.get("meta") or {}).get("text_hash") == row["text_hash"] and b["text"] == row["text"] \
                and b["polarity"] == row["polarity"]:
            return dict(b), "base"
        conv = self.cache.get(row["text_hash"])
        if conv is not None:
            rec = assemble_record(row, conv)
            if not validate_criterion(rec):  # as jobs/05 assemble: only valid records are used
                return rec, "cache"
        return unconverted_record(row), "unconverted"

    # -- messages -------------------------------------------------------------

    def resolve(self, msg: Mapping[str, Any]) -> Version:
        nct = str(msg["nct_id"])
        if msg.get("op") == "withdraw":
            return Version(nct, False, "withdrawn")
        if msg.get("criteria") is not None:  # already converted (rule-format records)
            trial = dict(msg.get("trial") or {"nct_id": nct})
            trial.setdefault("nct_id", nct)
            crits = [dict(c) for c in msg["criteria"]]
            v = Version(nct, bool(crits), "ok" if crits else "no_criteria", trial, crits,
                        {c["criterion_id"]: "unconverted" if is_unconverted(c) else "message" for c in crits})
            v.hash = version_hash(self.meta(trial), crits) if crits else None
            return v
        s = msg.get("study") or {}
        if s.get("study_type") != "INTERVENTIONAL":
            return Version(nct, False, "not_interventional")
        if s.get("overall_status") != "RECRUITING":
            return Version(nct, False, "not_recruiting")
        dis = self.diseases(s)
        five = [d for d in FIVE if d in dis]
        if not five:
            return Version(nct, False, "no_focus_disease")
        rows = split_study(nct, s.get("eligibility_text"))
        if not rows:
            return Version(nct, False, "no_criteria")
        rows.sort(key=lambda r: (POLARITY_ORDER[r["polarity"]], r["seq"]))
        trial = {"nct_id": nct, "title": s.get("brief_title"),
                 "conditions": [str(c) for c in (s.get("conditions") or [])], "disease": five[0], "diseases": dis,
                 "min_age_years": s.get("min_age_years"), "max_age_years": s.get("max_age_years"),
                 "sex": s.get("sex")}
        crits, sources = [], {}
        for r in rows:
            rec, src = self.rule_for(r)
            crits.append(rec)
            sources[r["criterion_id"]] = src
        v = Version(nct, True, "ok", trial, crits, sources)
        v.hash = version_hash(self.meta(trial), crits)
        return v
