"""Turn one LLM result item into a validated rule-format-v1 criterion record.

The LLM writes atoms with ``"ref"`` (catalogue ids). This module replaces each
reference with the entry's ``concept`` and ``codes`` (and the lab ``unit``),
checks ``text_in`` values against the values that exist in the data, expands
catalogue ids in ``text_depends_on`` to exact dependency keys, and finally runs
the project validator (:func:`ctm.rules.validate_criterion`). Every problem is
returned as an error string suitable for the repair prompt.
"""
from __future__ import annotations

import copy
import re
from typing import Any

from ctm.rules import validate_criterion
from ctm.rules.validate import MAX_CODES

from .catalogue import TYPE_KIND, Catalogue

STATUSES = ("rule", "text", "unobservable", "not_patient")
_FAMILY = {"cond": "cond", "lab": "lab", "med": "med", "proc": "proc"}
_SIMPLE_PATTERNS = {"*", "demo:age", "demo:sex", "demo:death", "demo:*", "cond:*", "lab:*", "med:*", "proc:*",
                    "enc:*"}
PLACEHOLDER_ID = "NCT00000000:inc:1"


class ExpandResult:
    __slots__ = ("status", "expr", "text_depends_on", "missing", "reason", "errors", "refs", "notes")

    def __init__(self) -> None:
        self.status: str | None = None
        self.expr: dict | None = None
        self.text_depends_on: list[str] | None = None
        self.missing: list[str] = []
        self.reason: str = ""
        self.errors: list[str] = []
        self.refs: list[str] = []
        self.notes: list[str] = []

    @property
    def ok(self) -> bool:
        return not self.errors


def _refs_of(v: Any) -> list[str] | None:
    if isinstance(v, str):
        return [v.strip()]
    if isinstance(v, list) and v and all(isinstance(x, str) for x in v):
        return [x.strip() for x in v]
    return None


_STOP = {"the", "and", "any", "with", "for", "incl", "due", "class", "of", "or", "in", "to", "by", "from", "all",
         "code", "codes", "finding", "disorder", "situation", "procedure", "data", "our", "use", "other"}


def _tokens(s: str) -> set[str]:
    toks = set()
    for w in re.findall(r"[a-z0-9]+", s.lower()):
        if len(w) < 3 or w in _STOP:
            continue
        toks.add(w[:-1] if w.endswith("s") and len(w) > 4 else w)
        toks.add(w[:6])  # crude stem: 'anticoagulants' ~ 'anticoagulant', 'diabetic' ~ 'diabetes'
    return toks


def name_matches(given: Any, entry) -> bool:
    """True if the name the LLM wrote shares a meaningful word (or a 6-letter stem) with the entry."""
    if isinstance(given, list):
        given = " ".join(str(g) for g in given)
    g = _tokens(str(given))
    e = _tokens(" ".join([entry.name, entry.note or "", " ".join(entry.members)]))
    return bool(g & e)


def _expand_node(node: Any, cat: Catalogue, path: str, errs: list[str], refs: list[str], notes: list[str],
                 check_names: bool = True) -> Any:
    if not isinstance(node, dict):
        errs.append(f"{path}: must be an object with a 'type' field")
        return node
    t = node.get("type")
    if t in ("and", "or"):
        items = node.get("items")
        if not isinstance(items, list):
            errs.append(f"{path}.items: required list")
            return node
        return {**node, "items": [_expand_node(c, cat, f"{path}.items[{i}]", errs, refs, notes, check_names)
                                  for i, c in enumerate(items)]}
    if t == "not":
        return {**node, "item": _expand_node(node.get("item"), cat, f"{path}.item", errs, refs, notes, check_names)}
    if t not in TYPE_KIND:
        return node  # age / sex / unknown types: the validator reports problems
    out = dict(node)
    kind = TYPE_KIND[t]
    if "codes" in node:
        errs.append(f"{path}: do not write 'codes'; give the catalogue id in 'ref'")
        out.pop("codes")
    out.pop("concept", None)
    ids = _refs_of(node.get("ref"))
    out.pop("ref", None)
    given_name = out.pop("name", None)
    if ids is None:
        errs.append(f"{path}.ref: required: a catalogue id such as '{_example_id(kind)}' (or a list of ids)")
        return out
    entries = []
    for rid in ids:
        if rid not in cat:
            errs.append(f"{path}.ref: unknown catalogue id {rid!r}")
            continue
        e = cat[rid]
        if e.kind != kind:
            errs.append(f"{path}.ref: {rid} is a {e.kind} entry ({e.name!r}) but the atom type is '{t}'; "
                        f"use an id starting with {_example_id(kind)[0]}")
            continue
        if check_names:
            if not isinstance(given_name, (str, list)) or not given_name:
                errs.append(f"{path}.name: required: copy the catalogue name of {rid} (it is {e.name!r})")
            elif not name_matches(given_name, e):
                errs.append(f"{path}.ref: {rid} is {e.name!r}, which does not match the name you wrote "
                            f"({given_name!r}); look up the right id")
                continue
        entries.append(e)
        refs.append(rid)
    if not entries:
        return out
    codes = sorted({c for e in entries for c in e.codes})
    if len(codes) > MAX_CODES:
        errs.append(f"{path}.ref: too many codes ({len(codes)}); use fewer entries")
    out["concept"] = " or ".join(e.name.split(" -- ")[0] for e in entries)[:200]
    out["codes"] = codes
    if t == "lab":
        numeric = node.get("min") is not None or node.get("max") is not None
        e_units = [u for e in entries for u in e.units]
        if any(e.value_type == "text" for e in entries) and numeric:
            errs.append(f"{path}: {ids} is a text-valued observation; use text_in with its listed values, not min/max")
        if numeric:
            given = node.get("unit")
            if given is not None:
                gl = [given] if isinstance(given, str) else given
                ok = isinstance(gl, list) and all(isinstance(u, str) and u.strip().lower() in
                                                  {x.lower() for x in e_units} for u in gl)
                if not ok:
                    errs.append(f"{path}.unit: {given!r} is not the catalogue unit {e_units}; write bounds in "
                                f"the catalogue unit (omit 'unit') or use status text")
            if e_units:
                out["unit"] = sorted(set(e_units), key=e_units.index)
            else:
                errs.append(f"{path}: {ids} has no numeric unit in the data; use text_in or no value test")
        else:
            out.pop("unit", None)
        if node.get("text_in") is not None:
            allowed = {v.lower(): v for e in entries for v in e.text_values}
            tin = node["text_in"] if isinstance(node["text_in"], list) else [node["text_in"]]
            fixed = []
            for v in tin:
                if isinstance(v, str) and v.strip().lower() in allowed:
                    fixed.append(allowed[v.strip().lower()])
                else:
                    errs.append(f"{path}.text_in: {v!r} is not a value of {ids}; allowed: {sorted(allowed.values())}")
            if fixed:
                out["text_in"] = fixed
    return out


def _example_id(kind: str) -> str:
    return {"cond": "C1", "lab": "L1", "med": "M1", "proc": "P1"}[kind]


def expand_text_depends_on(tdo: Any, cat: Catalogue, errs: list[str]) -> list[str]:
    if tdo is None:
        return ["*"]
    if isinstance(tdo, str):
        tdo = [tdo]
    if not isinstance(tdo, list) or not tdo:
        errs.append("text_depends_on: must be a non-empty list")
        return ["*"]
    out: list[str] = []
    for p in tdo:
        if not isinstance(p, str):
            errs.append(f"text_depends_on: bad entry {p!r}")
            continue
        p = p.strip()
        if p in cat:
            e = cat[p]
            out.extend(f"{_FAMILY[e.kind]}:{c}" for c in e.codes)
        else:
            out.append(p)  # standard patterns are checked by the validator
    return sorted(set(out)) or ["*"]


def expand_item(item: Any, cat: Catalogue, check_names: bool = True) -> ExpandResult:
    """Expand and validate one LLM result item (ignores its ``id``)."""
    r = ExpandResult()
    if not isinstance(item, dict):
        r.errors.append("item must be a JSON object")
        return r
    status = item.get("status")
    r.reason = str(item.get("reason") or "")[:400]
    if status not in STATUSES:
        r.errors.append(f"status: must be one of {list(STATUSES)}, got {status!r}")
        return r
    r.status = status
    if status == "rule":
        if item.get("expr") is None:
            r.errors.append("expr: required when status is 'rule'")
            return r
        r.expr = _expand_node(copy.deepcopy(item["expr"]), cat, "expr", r.errors, r.refs, r.notes, check_names)
    elif status == "text":
        r.text_depends_on = expand_text_depends_on(item.get("text_depends_on"), cat, r.errors)
    elif status == "unobservable":
        miss = item.get("missing") or []
        r.missing = [str(m).strip() for m in (miss if isinstance(miss, list) else [miss]) if str(m).strip()]
    # final word: the project validator, on a placeholder criterion record
    rec = to_record(PLACEHOLDER_ID, "placeholder", r)
    if rec is not None:
        r.errors.extend(validate_criterion(rec))
    return r


def to_record(criterion_id: str, text: str, r: ExpandResult, polarity: str | None = None,
              nct_id: str | None = None, meta: dict | None = None) -> dict | None:
    """Rule-format-v1 criterion record (not validated here)."""
    if r.status is None:
        return None
    rec: dict = {"criterion_id": criterion_id, "text": text, "status": r.status}
    if nct_id is not None:
        rec["nct_id"] = nct_id
    if polarity is not None:
        rec["polarity"] = polarity
    if r.status == "rule":
        rec["expr"] = r.expr
    elif r.status == "text":
        rec["text_depends_on"] = r.text_depends_on or ["*"]
    if meta:
        rec["meta"] = meta
    return rec
