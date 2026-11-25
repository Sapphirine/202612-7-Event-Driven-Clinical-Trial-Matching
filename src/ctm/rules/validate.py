"""Validate, parse and canonically serialise rule format v1.1.

Entry points:

* :func:`validate_criterion` -> list of error strings (empty when valid)
* :func:`criterion_warnings` -> list of warning strings (valid but worth counting)
* :func:`parse_criterion` -> :class:`Criterion`, raises :class:`RuleError`
* :func:`parse_expr` -> expression tree, raises :class:`RuleError`
* :func:`criterion_to_dict` / :func:`canonical_json` -> canonical form

The validator is written for LLM output: every problem is reported (not only
the first), each with a JSON path such as ``expr.items[1].codes[0]`` and a
hint on how to fix it. Unknown fields are errors, so typos like
``lookback_day`` do not silently change meaning. ``depends_on`` and
``time_sensitive`` in the input are ignored and re-derived.

Warnings never reject a record. Each starts with a stable code in brackets so
a converter can count them: ``[text_star]`` (a text criterion depends on
``*``, written out), ``[text_star_default]`` (``text_depends_on`` missing, so
``*`` was assumed), ``[text_family]`` (a whole-family pattern such as ``cond:*``).

Harmless variants are normalised rather than rejected: code systems are
upper-cased with aliases folded (``SNOMED-CT`` -> ``SNOMED``), sex accepts
``male``/``female``, race / ethnicity accept common spellings, a single unit
string becomes a one-item list, integral floats such as ``180.0`` are accepted
for day counts, ``min_count: 1`` and ``*_exclusive: false`` are dropped.
"""

from __future__ import annotations

import json
import math
import re
from typing import Any, Mapping

from .keys import FAMILIES, is_valid_system, normalize_system
from .model import (
    AGE_UNITS,
    iter_atoms,
    CONDITION_STATES,
    CRITERION_STATUSES,
    ETHNICITIES,
    FORMAT_VERSIONS,
    LAB_SELECTS,
    MEDICATION_STATES,
    MISSING_CHOICES,
    OPAQUE_WHY,
    POLARITIES,
    RACES,
    TYPE_NAMES,
    Age,
    And,
    Condition,
    Criterion,
    Encounter,
    Ethnicity,
    Lab,
    Medication,
    Node,
    Not,
    Opaque,
    Or,
    Procedure,
    Race,
    Sex,
)

MAX_DEPTH = 8
MAX_NODES = 64
MAX_CODES = 300
MAX_LOOKBACK_DAYS = 36_500  # 100 years
MAX_AGE = 150
MAX_AGE_MONTHS = MAX_AGE * 12
MAX_COUNT = 1000

_CRITERION_ID_RE = re.compile(r"^(NCT\d{8}):(inc|exc|unk):(\d+)$")
_POLARITY_BY_TAG = {"inc": "inclusion", "exc": "exclusion", "unk": "unknown"}

CRITERION_FIELDS = frozenset(
    {"criterion_id", "nct_id", "polarity", "text", "status", "expr", "text_depends_on", "meta",
     "format_version"}
)
DERIVED_FIELDS = frozenset({"depends_on", "time_sensitive"})

_POINT_FIELDS = frozenset({"concept", "codes", "lookback_days", "min_count", "first_before_days", "if_missing"})
_PERIOD_FIELDS = frozenset({"concept", "codes", "state", "lookback_days", "min_duration_days",
                            "min_count", "first_before_days", "if_missing"})

# Allowed fields per node type ("type" itself is always allowed).
NODE_FIELDS: dict[str, frozenset[str]] = {
    "and": frozenset({"items"}),
    "or": frozenset({"items"}),
    "not": frozenset({"item"}),
    "age": frozenset({"min", "max", "unit"}),
    "sex": frozenset({"value"}),
    "race": frozenset({"values"}),
    "ethnicity": frozenset({"values"}),
    "condition": _PERIOD_FIELDS,
    "medication": _PERIOD_FIELDS,
    "procedure": _POINT_FIELDS,
    "encounter": _POINT_FIELDS,
    "lab": frozenset({"concept", "codes", "select", "lookback_days", "min", "max", "unit", "text_in",
                      "min_exclusive", "max_exclusive", "min_count", "if_missing"}),
    "opaque": frozenset({"concept", "why"}),
}

NEW_IN_V11: dict[str, frozenset[str]] = {
    "age": frozenset({"unit"}),
    "race": frozenset({"values"}),
    "ethnicity": frozenset({"values"}),
    "condition": frozenset({"min_count", "first_before_days", "if_missing"}),
    "medication": frozenset({"min_count", "first_before_days", "if_missing"}),
    "procedure": frozenset({"min_count", "first_before_days", "if_missing"}),
    "encounter": _POINT_FIELDS,
    "lab": frozenset({"min_exclusive", "max_exclusive", "min_count", "if_missing"}),
    "opaque": frozenset({"concept", "why"}),
}
"""Fields added in v1.1 (for documentation and tests)."""

_SEX_VALUES = {"m": "M", "male": "M", "man": "M", "f": "F", "female": "F", "woman": "F"}
_RACE_ALIASES = {
    "black or african american": "black", "african american": "black", "african-american": "black",
    "american indian or alaska native": "native", "american indian": "native", "alaska native": "native",
    "native american": "native",
    "native hawaiian or other pacific islander": "hawaiian", "native hawaiian": "hawaiian",
    "pacific islander": "hawaiian", "caucasian": "white",
}
_ETHNICITY_ALIASES = {
    "hispanic or latino": "hispanic", "latino": "hispanic", "latina": "hispanic", "latinx": "hispanic",
    "non-hispanic": "nonhispanic", "not hispanic": "nonhispanic", "not hispanic or latino": "nonhispanic",
    "non hispanic": "nonhispanic",
}

_KEY_PATTERN_RES = (
    re.compile(r"^\*$"),
    re.compile(r"^demo:(age|sex|death|race|ethnicity|\*)$"),
    re.compile(r"^(cond|lab|med|proc|enc):\*$"),
    re.compile(r"^(cond|lab|med|proc|enc):[A-Z][A-Z0-9_-]*:\*$"),
    re.compile(r"^(cond|lab|med|proc|enc):[A-Z][A-Z0-9_-]*:[^\s*:][^\s*]*$"),
)


class RuleError(ValueError):
    """A rule failed validation; ``errors`` lists every problem found."""

    def __init__(self, errors: list[str]):
        self.errors = list(errors)
        super().__init__("invalid rule: " + "; ".join(self.errors))


# ---------------------------------------------------------------------------
# Expression parsing
# ---------------------------------------------------------------------------


class _Parser:
    def __init__(self) -> None:
        self.errors: list[str] = []
        self.nodes = 0

    def err(self, path: str, msg: str) -> None:
        self.errors.append(f"{path}: {msg}")

    # -- small field readers; each returns None after recording an error --

    def _int_field(self, obj: Mapping, name: str, path: str, lo: int, hi: int) -> int | None:
        if name not in obj or obj[name] is None:
            return None
        v = obj[name]
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            self.err(f"{path}.{name}", f"must be a whole number, got {v!r}")
            return None
        if isinstance(v, float):
            if not math.isfinite(v) or v != int(v):
                self.err(f"{path}.{name}", f"must be a whole number, got {v!r}")
                return None
            v = int(v)
        if not lo <= v <= hi:
            self.err(f"{path}.{name}", f"must be between {lo} and {hi}, got {v}")
            return None
        return v

    def _num_field(self, obj: Mapping, name: str, path: str) -> float | None:
        if name not in obj or obj[name] is None:
            return None
        v = obj[name]
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
            self.err(f"{path}.{name}", f"must be a number, got {v!r}")
            return None
        return float(v)

    def _bool_field(self, obj: Mapping, name: str, path: str) -> bool:
        v = obj.get(name)
        if v is None:
            return False
        if not isinstance(v, bool):
            self.err(f"{path}.{name}", f"must be true or false, got {v!r}")
            return False
        return v

    def _count(self, obj: Mapping, path: str) -> int | None:
        v = self._int_field(obj, "min_count", path, 1, MAX_COUNT)
        return None if v == 1 else v  # 1 is the default: canonical form omits it

    def _if_missing(self, obj: Mapping, path: str) -> str | None:
        v = obj.get("if_missing")
        if v is None:
            return None
        if v not in MISSING_CHOICES:
            self.err(f"{path}.if_missing", f"must be one of {list(MISSING_CHOICES)}, got {v!r}")
            return None
        return v

    def _concept(self, obj: Mapping, path: str) -> str:
        v = obj.get("concept")
        if not isinstance(v, str) or not v.strip():
            self.err(f"{path}.concept", "required: a short human-readable name such as 'Hemoglobin A1c'")
            return ""
        return v.strip()

    def _codes(self, obj: Mapping, path: str) -> tuple[str, ...]:
        v = obj.get("codes")
        if isinstance(v, str):
            v = [v]
        if not isinstance(v, list) or not v:
            self.err(f"{path}.codes", "required: a non-empty list of 'SYSTEM:code' strings, e.g. ['LOINC:4548-4']")
            return ()
        if len(v) > MAX_CODES:
            self.err(f"{path}.codes", f"at most {MAX_CODES} codes")
        out: set[str] = set()
        for i, c in enumerate(v):
            p = f"{path}.codes[{i}]"
            if not isinstance(c, str) or ":" not in c:
                self.err(p, f"must be a 'SYSTEM:code' string such as 'SNOMED:44054006', got {c!r}")
                continue
            system, _, code = c.strip().partition(":")
            system = normalize_system(system)
            code = code.strip()
            if not is_valid_system(system):
                self.err(p, f"bad code system {system!r}")
                continue
            if not code or any(ch.isspace() for ch in code):
                self.err(p, f"bad code {code!r} (empty or contains spaces)")
                continue
            out.add(f"{system}:{code}")
        return tuple(sorted(out))

    def _enum(self, obj: Mapping, name: str, path: str, allowed: tuple[str, ...], default: str) -> str:
        v = obj.get(name, default)
        if v is None:
            v = default
        if v not in allowed:
            self.err(f"{path}.{name}", f"must be one of {list(allowed)}, got {v!r}")
            return default
        return v

    def _values(self, obj: Mapping, path: str, allowed: tuple[str, ...], aliases: dict[str, str]) -> tuple[str, ...]:
        v = obj.get("values")
        if isinstance(v, str):
            v = [v]
        if not isinstance(v, list) or not v:
            self.err(f"{path}.values", f"required: a non-empty list from {list(allowed)}")
            return ()
        out = set()
        for i, s in enumerate(v):
            norm = s.strip().lower() if isinstance(s, str) else None
            norm = aliases.get(norm, norm)
            if norm not in allowed:
                self.err(f"{path}.values[{i}]", f"must be one of {list(allowed)}, got {s!r}")
            else:
                out.add(norm)
        return tuple(sorted(out))

    # -- nodes --

    def node(self, obj: Any, path: str, depth: int) -> Node | None:
        self.nodes += 1
        if self.nodes == MAX_NODES + 1:
            self.err(path, f"expression too large (more than {MAX_NODES} nodes); use status 'text' instead")
        if depth > MAX_DEPTH:
            self.err(path, f"expression nested too deeply (more than {MAX_DEPTH} levels)")
            return None
        if not isinstance(obj, Mapping):
            self.err(path, f"must be an object with a 'type' field, got {type(obj).__name__}")
            return None
        t = obj.get("type")
        if t not in NODE_FIELDS:
            self.err(f"{path}.type", f"must be one of {sorted(NODE_FIELDS)}, got {t!r}")
            return None
        extra = set(obj) - NODE_FIELDS[t] - {"type"}
        if extra:
            self.err(path, f"unknown field(s) {sorted(extra)} for type '{t}' (allowed: {sorted(NODE_FIELDS[t])})")
        return getattr(self, f"_node_{t}")(obj, path, depth)

    def _items(self, obj: Mapping, path: str, depth: int) -> tuple[Node, ...]:
        items = obj.get("items")
        if not isinstance(items, list) or not items:
            self.err(f"{path}.items", "required: a non-empty list of expressions")
            return ()
        out = []
        for i, child in enumerate(items):
            n = self.node(child, f"{path}.items[{i}]", depth + 1)
            if n is not None:
                out.append(n)
        return tuple(out)

    def _node_and(self, obj, path, depth):
        return And(self._items(obj, path, depth))

    def _node_or(self, obj, path, depth):
        return Or(self._items(obj, path, depth))

    def _node_not(self, obj, path, depth):
        if "item" not in obj:
            self.err(f"{path}.item", "required: one expression")
            return None
        child = self.node(obj["item"], f"{path}.item", depth + 1)
        return None if child is None else Not(child)

    def _node_age(self, obj, path, depth):
        unit = self._enum(obj, "unit", path, AGE_UNITS, "years")
        top = MAX_AGE_MONTHS if unit == "months" else MAX_AGE
        lo = self._int_field(obj, "min", path, 0, top)
        hi = self._int_field(obj, "max", path, 0, top)
        if obj.get("min") is None and obj.get("max") is None:
            self.err(path, f"age needs 'min' and/or 'max' (whole {unit}, inclusive)")
        if lo is not None and hi is not None and lo > hi:
            self.err(path, f"'min' ({lo}) is greater than 'max' ({hi})")
        return Age(lo, hi, unit)

    def _node_sex(self, obj, path, depth):
        v = obj.get("value")
        norm = _SEX_VALUES.get(str(v).strip().lower()) if isinstance(v, str) else None
        if norm is None:
            self.err(f"{path}.value", f"must be 'M' or 'F', got {v!r}")
            return Sex("F")
        return Sex(norm)

    def _node_race(self, obj, path, depth):
        return Race(self._values(obj, path, RACES, _RACE_ALIASES))

    def _node_ethnicity(self, obj, path, depth):
        return Ethnicity(self._values(obj, path, ETHNICITIES, _ETHNICITY_ALIASES))

    def _period_atom(self, obj, path, states, cls):
        active, ever, onset = states
        concept = self._concept(obj, path)
        codes = self._codes(obj, path)
        state = self._enum(obj, "state", path, states, active)
        lookback = self._int_field(obj, "lookback_days", path, 1, MAX_LOOKBACK_DAYS)
        min_dur = self._int_field(obj, "min_duration_days", path, 1, MAX_LOOKBACK_DAYS)
        count = self._count(obj, path)
        first = self._int_field(obj, "first_before_days", path, 1, MAX_LOOKBACK_DAYS)
        if_missing = self._if_missing(obj, path)
        if state == active and obj.get("lookback_days") is not None:
            self.err(path, f"'lookback_days' does not apply to state '{active}'; "
                           f"use state '{ever}' (had it in the window) or '{onset}' (started in the window)")
        if state == onset and obj.get("lookback_days") is None:
            self.err(path, f"state '{onset}' needs 'lookback_days'")
        if obj.get("min_duration_days") is not None and state != active:
            self.err(path, f"'min_duration_days' only applies to state '{active}'")
        if obj.get("min_count") is not None and state != onset:
            self.err(path, f"'min_count' only applies to state '{onset}' (how many times it started in the "
                           f"window), got state '{state}'")
        if obj.get("first_before_days") is not None and state == onset:
            self.err(path, f"'first_before_days' does not apply to state '{onset}'; "
                           f"use state '{active}' or '{ever}'")
        return cls(concept, codes, state, lookback, min_dur, count, first, if_missing)

    def _node_condition(self, obj, path, depth):
        if obj.get("state") in ("current", "started"):
            self.err(f"{path}.state", f"conditions use 'active' / 'ever' / 'onset', got {obj.get('state')!r}")
            obj = {**obj, "state": "active" if obj.get("state") == "current" else "onset"}
        return self._period_atom(obj, path, CONDITION_STATES, Condition)

    def _node_medication(self, obj, path, depth):
        if obj.get("state") in ("active", "onset"):
            self.err(f"{path}.state", f"medications use 'current' / 'ever' / 'started', got {obj.get('state')!r}")
            obj = {**obj, "state": "current" if obj.get("state") == "active" else "started"}
        return self._period_atom(obj, path, MEDICATION_STATES, Medication)

    def _point_atom(self, obj, path, cls):
        return cls(
            self._concept(obj, path),
            self._codes(obj, path),
            self._int_field(obj, "lookback_days", path, 1, MAX_LOOKBACK_DAYS),
            self._count(obj, path),
            self._int_field(obj, "first_before_days", path, 1, MAX_LOOKBACK_DAYS),
            self._if_missing(obj, path),
        )

    def _node_procedure(self, obj, path, depth):
        return self._point_atom(obj, path, Procedure)

    def _node_encounter(self, obj, path, depth):
        return self._point_atom(obj, path, Encounter)

    def _node_opaque(self, obj, path, depth):
        concept = obj.get("concept")
        if not isinstance(concept, str) or not concept.strip():
            self.err(f"{path}.concept", "required: a short name of the part that cannot be checked")
            concept = ""
        why = obj.get("why")
        if why not in OPAQUE_WHY:
            self.err(f"{path}.why", f"must be one of {list(OPAQUE_WHY)} (data: not in this data source; "
                                    f"human: only a person can decide; text: needs reading), got {why!r}")
            why = "text"
        return Opaque(concept.strip(), why)

    def check_opaque(self, node, path: str) -> None:
        """An expression must contain at least one checkable (non-opaque) atom."""
        if node is not None and all(isinstance(a, Opaque) for a in iter_atoms(node)):
            self.err(path, "the expression has only 'opaque' parts: nothing can be checked; use status "
                           "'text', 'unobservable' or 'human' for the whole criterion instead")

    def _node_lab(self, obj, path, depth):
        concept = self._concept(obj, path)
        codes = self._codes(obj, path)
        select = self._enum(obj, "select", path, LAB_SELECTS, "latest")
        lookback = self._int_field(obj, "lookback_days", path, 1, MAX_LOOKBACK_DAYS)
        lo = self._num_field(obj, "min", path)
        hi = self._num_field(obj, "max", path)
        lo_x = self._bool_field(obj, "min_exclusive", path)
        hi_x = self._bool_field(obj, "max_exclusive", path)
        count = self._count(obj, path)
        if_missing = self._if_missing(obj, path)
        unit = obj.get("unit")
        units: tuple[str, ...] | None = None
        if unit is not None:
            if isinstance(unit, str):
                unit = [unit]
            if (not isinstance(unit, list) or not unit
                    or not all(isinstance(u, str) and u.strip() for u in unit)):
                self.err(f"{path}.unit", f"must be a unit string such as '%' or a list of equivalent units, got {obj.get('unit')!r}")
            else:
                units = tuple(sorted({u.strip() for u in unit}))
        text_in = obj.get("text_in")
        texts: tuple[str, ...] | None = None
        if text_in is not None:
            if isinstance(text_in, str):
                text_in = [text_in]
            if (not isinstance(text_in, list) or not text_in
                    or not all(isinstance(s, str) and s.strip() for s in text_in)):
                self.err(f"{path}.text_in", "must be a non-empty list of strings")
            else:
                texts = tuple(sorted({s.strip() for s in text_in}))
        numeric = lo is not None or hi is not None
        if numeric and texts is not None:
            self.err(path, "use either numeric 'min'/'max' or 'text_in', not both")
        if lo is not None and hi is not None and lo > hi:
            self.err(path, f"'min' ({lo:g}) is greater than 'max' ({hi:g})")
        elif lo is not None and lo == hi and (lo_x or hi_x):
            self.err(path, f"'min' and 'max' are both {lo:g} with an exclusive bound: no value can pass")
        if numeric and units is None and unit is None:
            self.err(f"{path}.unit", "required with 'min'/'max' (the unit the bounds are written in, e.g. '%')")
        if not numeric and unit is not None:
            self.err(f"{path}.unit", "only meaningful together with 'min'/'max'")
        if lo_x and obj.get("min") is None:
            self.err(f"{path}.min_exclusive", "needs 'min' (write min 45 + min_exclusive true for '> 45')")
        if hi_x and obj.get("max") is None:
            self.err(f"{path}.max_exclusive", "needs 'max' (write max 60 + max_exclusive true for '< 60')")
        if select in ("min", "max") and not numeric:
            self.err(f"{path}.select", f"select '{select}' needs numeric 'min'/'max' bounds")
        has_test = numeric or texts is not None or text_in is not None
        if obj.get("min_count") is not None and has_test and select != "any":
            self.err(f"{path}.min_count", f"with a value test, 'min_count' needs select 'any' "
                                          f"(at least N results pass), got select '{select}'")
        return Lab(concept, codes, select, lookback, lo, hi, units if numeric else None, texts,
                   lo_x, hi_x, count, if_missing)


def parse_expr(obj: Any, path: str = "expr") -> Node:
    """Parse and validate one expression tree; raise :class:`RuleError` on any problem."""
    p = _Parser()
    node = p.node(obj, path, 1)
    if not p.errors:
        p.check_opaque(node, path)
    if p.errors or node is None:
        raise RuleError(p.errors or [f"{path}: invalid expression"])
    return node


# ---------------------------------------------------------------------------
# Criterion parsing
# ---------------------------------------------------------------------------


def _normalize_key_pattern(s: str) -> str:
    parts = s.strip().split(":", 2)
    if len(parts) >= 2 and parts[0] in FAMILIES and parts[1] != "*":
        parts[1] = normalize_system(parts[1])
    return ":".join(parts)


def _parse(obj: Any) -> tuple[Criterion | None, list[str], list[str]]:
    errors: list[str] = []
    warnings: list[str] = []
    if not isinstance(obj, Mapping):
        return None, [f"criterion must be a JSON object, got {type(obj).__name__}"], []
    extra = set(obj) - CRITERION_FIELDS - DERIVED_FIELDS
    if extra:
        errors.append(f"unknown top-level field(s) {sorted(extra)} (allowed: {sorted(CRITERION_FIELDS)})")

    fv = obj.get("format_version")
    if fv is not None and str(fv) not in FORMAT_VERSIONS:
        errors.append(f"format_version: must be one of {list(FORMAT_VERSIONS)}, got {fv!r}")

    cid = obj.get("criterion_id")
    m = _CRITERION_ID_RE.match(cid) if isinstance(cid, str) else None
    if m is None:
        errors.append(f"criterion_id: must look like 'NCT01234567:inc:3' (inc / exc / unk), got {cid!r}")
        nct, tag = None, None
    else:
        nct, tag = m.group(1), m.group(2)

    nct_id = obj.get("nct_id", nct)
    if nct is not None and nct_id != nct:
        errors.append(f"nct_id: {nct_id!r} does not match criterion_id {cid!r}")

    polarity = obj.get("polarity", _POLARITY_BY_TAG.get(tag) if tag else None)
    if polarity not in POLARITIES:
        errors.append(f"polarity: must be one of {list(POLARITIES)}, got {polarity!r}")
    elif tag is not None and _POLARITY_BY_TAG[tag] != polarity:
        errors.append(f"polarity: {polarity!r} does not match the ':{tag}:' part of criterion_id")

    text = obj.get("text")
    if not isinstance(text, str):
        errors.append("text: required, the original criterion sentence")
        text = ""

    status = obj.get("status")
    if status not in CRITERION_STATUSES:
        errors.append(f"status: must be one of {list(CRITERION_STATUSES)}, got {status!r}")

    expr = None
    if status == "rule":
        if obj.get("expr") is None:
            errors.append("expr: required when status is 'rule'")
        else:
            p = _Parser()
            expr = p.node(obj["expr"], "expr", 1)
            if not p.errors:
                p.check_opaque(expr, "expr")
            errors.extend(p.errors)
    elif obj.get("expr") is not None:
        errors.append(f"expr: only allowed when status is 'rule' (status is {status!r})")

    patterns: tuple[str, ...] = ()
    tdo = obj.get("text_depends_on")
    if tdo is not None:
        if status != "text":
            errors.append("text_depends_on: only allowed when status is 'text'")
        elif not isinstance(tdo, list) or not tdo or not all(isinstance(s, str) for s in tdo):
            errors.append("text_depends_on: must be a non-empty list of key patterns such as ['cond:*', 'med:*']")
        else:
            norm = []
            for i, s in enumerate(tdo):
                k = _normalize_key_pattern(s)
                if not any(r.match(k) for r in _KEY_PATTERN_RES):
                    errors.append(
                        f"text_depends_on[{i}]: bad key pattern {s!r}; use '*', 'demo:age', 'cond:*', "
                        f"'lab:LOINC:*' or an exact key such as 'lab:LOINC:4548-4'"
                    )
                else:
                    norm.append(k)
            patterns = tuple(sorted(set(norm)))
            if "*" in patterns:
                warnings.append("[text_star] text_depends_on: contains '*' (re-judged on every event); "
                                "list the concept-level keys instead")
            fams = [k for k in patterns if k != "*" and k.endswith(":*")]
            if fams:
                warnings.append(f"[text_family] text_depends_on: whole-family pattern(s) {fams}; "
                                f"exact keys are cheaper")
    elif status == "text":
        patterns = ("*",)
        warnings.append("[text_star_default] text_depends_on: missing, assumed ['*'] "
                        "(re-judged on every event)")

    if expr is not None and not errors:
        warnings.extend(shifted_bound_warnings(expr))

    meta = obj.get("meta")
    if meta is not None and not isinstance(meta, Mapping):
        errors.append("meta: must be an object if present")
        meta = None

    if errors:
        return None, errors, warnings
    crit = Criterion(
        criterion_id=cid,
        nct_id=nct_id,
        polarity=polarity,
        text=text,
        status=status,
        expr=expr,
        text_depends_on=patterns,
        meta=dict(meta) if meta is not None else None,
    )
    return crit, [], warnings


def _shifted(v: float) -> bool:
    """x.99 / x.999 / x.01 / x.001-style numbers >= 1 (at least two decimals, within 0.01 of an integer)."""
    if v is None or float(v).is_integer() or abs(v) < 1:  # 0.01-style values are real thresholds (troponin)
        return False
    s = f"{float(v):.6f}".rstrip("0")
    decimals = s.split(".")[1] if "." in s else ""
    return len(decimals) >= 2 and abs(v - round(v)) <= 0.0100001


def shifted_bound_warnings(node) -> list[str]:
    """``[shifted_bound]`` for lab bounds such as 69.99 or 4.01: usually a strict inequality written as a
    shifted bound instead of ``min_exclusive`` / ``max_exclusive``. A warning only: the rule is valid."""
    from .model import iter_atoms

    out = []
    for a in iter_atoms(node):
        if isinstance(a, Lab):
            for name, v in (("min", a.min), ("max", a.max)):
                if _shifted(v):
                    out.append(f"[shifted_bound] {a.concept}: {name} {v:g} looks like a strict bound written as a "
                               f"shifted number; use {name} {round(v):g} with {name}_exclusive true")
    return out


def validate_criterion(obj: Any) -> list[str]:
    """Return every problem with a criterion record (empty list when valid)."""
    return _parse(obj)[1]


def criterion_warnings(obj: Any) -> list[str]:
    """Warnings for a record (``[code] message`` strings); empty for clean or invalid records."""
    crit, errors, warnings = _parse(obj)
    return [] if errors else warnings


def check_criterion(obj: Any) -> tuple[Criterion | None, list[str], list[str]]:
    """``(criterion or None, errors, warnings)`` in one pass."""
    return _parse(obj)


def parse_criterion(obj: Any, warnings: list[str] | None = None) -> Criterion:
    """Validate and parse a criterion record; raise :class:`RuleError` if invalid.

    Pass a list as ``warnings`` to collect warnings.
    """
    crit, errors, warns = _parse(obj)
    if errors:
        raise RuleError(errors)
    if warnings is not None:
        warnings.extend(warns)
    assert crit is not None
    return crit


def parse_criteria(objs, warnings: list[str] | None = None) -> list[Criterion]:
    """Parse many records; raise one :class:`RuleError` listing errors per criterion."""
    out, errors = [], []
    for i, obj in enumerate(objs):
        crit, errs, warns = _parse(obj)
        cid = obj.get("criterion_id", f"#{i}") if isinstance(obj, Mapping) else f"#{i}"
        if errs:
            errors.extend(f"[{cid}] {e}" for e in errs)
        else:
            out.append(crit)
            if warnings is not None:
                warnings.extend(f"{w.split(']', 1)[0]}] [{cid}]{w.split(']', 1)[1]}" for w in warns)
    if errors:
        raise RuleError(errors)
    seen: set[str] = set()
    dups = [c.criterion_id for c in out if c.criterion_id in seen or seen.add(c.criterion_id)]
    if dups:
        raise RuleError([f"duplicate criterion_id {d!r}" for d in dups])
    return out


# ---------------------------------------------------------------------------
# Canonical serialisation
# ---------------------------------------------------------------------------


def _num(v: float) -> int | float:
    return int(v) if float(v).is_integer() else v


def expr_to_dict(node: Node) -> dict:
    """Canonical JSON-able dict of an expression.

    Defaults are written out, empty optional fields omitted, code / unit /
    text lists sorted, and ``and`` / ``or`` items sorted by their canonical
    JSON so logically identical trees serialise identically. v1 rules keep
    exactly their v1 canonical form (v1.1 fields appear only when set).
    """
    t = TYPE_NAMES[type(node)]
    if isinstance(node, (And, Or)):
        items = [expr_to_dict(c) for c in node.items]
        items.sort(key=lambda d: json.dumps(d, sort_keys=True))
        return {"type": t, "items": items}
    if isinstance(node, Not):
        return {"type": t, "item": expr_to_dict(node.item)}
    if isinstance(node, Age):
        d: dict = {"type": t}
        if node.min is not None:
            d["min"] = node.min
        if node.max is not None:
            d["max"] = node.max
        if node.unit != "years":
            d["unit"] = node.unit
        return d
    if isinstance(node, Sex):
        return {"type": t, "value": node.value}
    if isinstance(node, (Race, Ethnicity)):
        return {"type": t, "values": list(node.values)}
    if isinstance(node, Opaque):
        return {"type": t, "concept": node.concept, "why": node.why}
    d = {"type": t, "concept": node.concept, "codes": list(node.codes)}
    if isinstance(node, (Condition, Medication)):
        d["state"] = node.state
        if node.lookback_days is not None:
            d["lookback_days"] = node.lookback_days
        if node.min_duration_days is not None:
            d["min_duration_days"] = node.min_duration_days
    elif isinstance(node, (Procedure, Encounter)):
        if node.lookback_days is not None:
            d["lookback_days"] = node.lookback_days
    elif isinstance(node, Lab):
        d["select"] = node.select
        if node.lookback_days is not None:
            d["lookback_days"] = node.lookback_days
        if node.min is not None:
            d["min"] = _num(node.min)
        if node.max is not None:
            d["max"] = _num(node.max)
        if node.min_exclusive:
            d["min_exclusive"] = True
        if node.max_exclusive:
            d["max_exclusive"] = True
        if node.unit is not None:
            d["unit"] = list(node.unit)
        if node.text_in is not None:
            d["text_in"] = list(node.text_in)
    if getattr(node, "min_count", None) is not None:
        d["min_count"] = node.min_count
    if getattr(node, "first_before_days", None) is not None:
        d["first_before_days"] = node.first_before_days
    if node.if_missing is not None:
        d["if_missing"] = node.if_missing
    return d


def criterion_to_dict(c: Criterion, *, include_derived: bool = True) -> dict:
    """Canonical dict of a criterion (derived fields included unless asked not to)."""
    d: dict = {
        "criterion_id": c.criterion_id,
        "nct_id": c.nct_id,
        "polarity": c.polarity,
        "text": c.text,
        "status": c.status,
    }
    if c.expr is not None:
        d["expr"] = expr_to_dict(c.expr)
    if c.status == "text":
        d["text_depends_on"] = list(c.text_depends_on)
    if c.meta:
        d["meta"] = c.meta
    if include_derived:
        d["depends_on"] = list(c.depends_on)
        d["time_sensitive"] = c.time_sensitive
    return d


def canonical_json(c: Criterion | Node, *, include_derived: bool = True) -> str:
    """Deterministic compact JSON (sorted keys, no spaces, UTF-8 text)."""
    d = criterion_to_dict(c, include_derived=include_derived) if isinstance(c, Criterion) else expr_to_dict(c)
    return json.dumps(d, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
