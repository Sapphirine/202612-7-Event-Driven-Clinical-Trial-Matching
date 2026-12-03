"""Turning stored rows into what the pages show (labels, evidence, rule text).

The system never says a pair is "eligible": a pair is either **ruled out** or a **candidate
with N items left to confirm** (N = pending criteria; an engine status ``eligible`` is simply a
candidate with 0 items left).
"""

from __future__ import annotations

import copy
import html
import html.entities
import re
from datetime import date, datetime, timezone
from typing import Any, Iterable

from ctm.convert.render import render as _render

_HTML5 = html.entities.html5
_ENTITY = re.compile(r"&(#[0-9]+|#[xX][0-9a-fA-F]+|[A-Za-z][A-Za-z0-9]*);")


def _decode_entity(m: re.Match) -> str:
    raw, name = m.group(0), m.group(1)
    if name.startswith("#"):
        return html.unescape(raw)
    # whole names only (html.unescape would also read "&notin" inside "&notanentity;"). An entity name
    # that went through title-casing upstream ("&Amp;") is tried in lower case; names are case-sensitive,
    # so the exact spelling comes first.
    return _HTML5.get(name + ";") or _HTML5.get(name.lower() + ";") or raw


def plain_text(s: Any) -> Any:
    """Registry text as plain characters: HTML entities decoded when the text is loaded.

    Some registry strings carry entities (``&amp;``), a few of them encoded twice (``&amp;#39;``) or
    title-cased with the condition name (``Obesity &Amp; Overweight``). The pages escape on output,
    so text must reach them decoded. Up to three passes cover the double encoding; anything that is
    not a string is returned as it is.
    """
    if not isinstance(s, str) or "&" not in s:
        return s
    for _ in range(3):
        nxt = _ENTITY.sub(_decode_entity, s)
        if nxt == s:
            break
        s = nxt
    return s

# pending kinds written by the stream (pair_status.breakdown / pending_criteria)
KIND_LABELS = {
    "text": "Awaiting model answer",
    # not a stream kind: a pending text item whose applied model answer was "unknown" (the page splits it
    # off from "text", so a real answer is never shown as still awaited)
    "text_unknown": "Answered: cannot tell",
    "human": "Needs a person",
    "data_missing": "Not in the data",
    "partial_rule": "Opaque part of a rule",
    "rule_unknown": "Rule result unknown",
    "unclear_polarity": "Unclear inclusion/exclusion",
}
KIND_ORDER = list(KIND_LABELS)

CRITERION_STATUS_LABELS = {
    "rule": "Executable rule",
    "partial_rule": "Partial rule",
    "text": "Free text (model)",
    "unobservable": "Not in the data",
    "human": "Needs a person",
    "not_patient": "Not about the patient",
}

VERDICT_LABELS = {"met": "met", "not_met": "not met", "unknown": "cannot tell"}


def verdict_label(v) -> str:
    return VERDICT_LABELS.get(v, str(v) if v is not None else "?")


def criterion_category(status: str | None, opaque) -> str | None:
    """The category shown on the pages: a rule with an opaque part is a *partial rule*."""
    if status == "rule" and opaque:
        return "partial_rule"
    return status


def short(text, n: int = 160) -> str | None:
    if text is None:
        return None
    s = " ".join(str(text).split())
    return s if len(s) <= n else s[: n - 1].rstrip() + "…"

TRIGGER_LABELS = {
    "initial_load": "initial load",
    "admission": "pair admitted",
    "event": "new record",
    "timer": "time passed",
    "judge": "model answer",
    "answer": "model answer",
}

EVENT_KIND_LABELS = {
    "condition_onset": "Diagnosis",
    "condition_resolved": "Diagnosis resolved",
    "medication_start": "Medication started",
    "medication_stop": "Medication stopped",
    "observation": "Lab / observation",
    "procedure": "Procedure",
    "encounter": "Visit",
    "death": "Death",
}


def is_stub(model) -> bool:
    """The deterministic test judge (``ctm.match.judging.stub_answer``), not a language model."""
    return bool(model) and str(model).lower().startswith("stub")


def is_no_facts(model, tier=None) -> bool:
    """An answer the judging service gave without calling a model (model ``none``, tier ``rule``): the patient
    has no recorded facts behind the criterion's dependencies, so the verdict follows from that rule."""
    return str(model or "").lower() == "none" or (tier == "rule" and not model)


def answer_source(model, tier=None) -> str:
    """``model`` (a language model), ``stub`` (test stub) or ``no_facts`` (decided without a model call)."""
    if is_stub(model):
        return "stub"
    if is_no_facts(model, tier):
        return "no_facts"
    return "model"


def answer_who(model, tier=None) -> str:
    """How the pages name the source of an answer."""
    if is_no_facts(model, tier):
        return "no recorded facts, no model call"
    return ", ".join(x for x in (model, tier) if x)


def is_candidate(status: str | None) -> bool:
    return status in ("possible", "eligible")


# raw engine status -> the word family the pages use; served once by /api/capabilities so that pages showing
# raw statuses from other endpoints (the demo trace) map them without spelling the engine's names
STATE_WORDS = {"possible": "candidate", "eligible": "candidate", "ineligible": "ruled_out"}


def state_of(status: str | None) -> str | None:
    if status is None:
        return None
    return "ruled_out" if status == "ineligible" else "candidate"


def pair_label(status: str | None, pending: int | None) -> str:
    if status is None:
        return "Not tracked"
    if status == "ineligible":
        return "Ruled out"
    n = int(pending or 0)
    return f"Candidate — {n} item{'' if n == 1 else 's'} left to confirm"


def bucket(pending: int | None) -> str:
    n = int(pending or 0)
    return "3+" if n >= 3 else str(n)


def change_kind(from_status: str | None, to_status: str | None) -> str:
    """One word for a status change (used for colours and filters)."""
    a, b = state_of(from_status), state_of(to_status)
    if a is None:
        return "admitted_candidate" if b == "candidate" else "admitted_ruled_out"
    if a == "candidate" and b == "ruled_out":
        return "ruled_out"
    if a == "ruled_out" and b == "candidate":
        return "back_to_candidate"
    if a == b == "candidate":
        return "items_changed"
    return "reasons_changed"


CHANGE_LABELS = {
    "admitted_candidate": "New candidate",
    "admitted_ruled_out": "Tracked, ruled out",
    "ruled_out": "Candidate → ruled out",
    "back_to_candidate": "Ruled out → candidate",
    "items_changed": "Items left changed",
    "reasons_changed": "Still ruled out",
}


def iso(v: Any) -> Any:
    if isinstance(v, datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(v, date):
        return v.isoformat()
    return v


def age_years(birth: date | None, at: datetime | date | None) -> int | None:
    if birth is None or at is None:
        return None
    d = at.date() if isinstance(at, datetime) else at
    return d.year - birth.year - ((d.month, d.day) < (birth.month, birth.day))


# ----------------------------------------------------------------------------- rules


def _norm_units(e: Any) -> Any:
    """``render`` expects a list of units; rule files may hold a single string."""
    if isinstance(e, dict):
        out = {k: _norm_units(v) for k, v in e.items()}
        if isinstance(out.get("unit"), str):
            out["unit"] = [out["unit"]]
        return out
    if isinstance(e, list):
        return [_norm_units(x) for x in e]
    return e


def render_expr(expr: dict | None) -> str | None:
    if not expr:
        return None
    try:
        return _render(_norm_units(copy.deepcopy(expr)))
    except Exception:  # an expression the renderer does not know: show it compactly
        return str(expr)


def atoms(expr: dict | None) -> Iterable[dict]:
    if not isinstance(expr, dict):
        return
    t = expr.get("type")
    if t in ("and", "or"):
        for x in expr.get("items", []):
            yield from atoms(x)
    elif t == "not":
        yield from atoms(expr.get("item"))
    else:
        yield expr


def threshold_for(expr: dict | None, ev: dict) -> str | None:
    """The rule atom an evidence row came from, as text (the threshold it was checked against)."""
    a_type, concept = ev.get("atom"), ev.get("concept")
    best = None
    for a in atoms(expr):
        if a.get("type") != a_type:
            continue
        if concept is None or a.get("concept") == concept:
            return render_expr(a)
        best = best or a
    return render_expr(best) if best and concept is None else None


def _num(x) -> str:
    if isinstance(x, float):
        return f"{x:.4g}" if abs(x) < 1e5 else f"{x:,.0f}"
    return str(x)


def evidence_text(ev: dict) -> dict:
    """One evidence row -> ``{fact, value, when, note, status}`` (plain strings)."""
    a = ev.get("atom")
    if a == "text":  # the answer of the judging model to a free-text criterion
        st = ev.get("status")
        answered = bool(ev.get("model") or ev.get("tier"))  # "awaiting model" / "not judged yet" rows have neither
        src = answer_source(ev.get("model"), ev.get("tier"))
        who = answer_who(ev.get("model"), ev.get("tier"))
        fact = ("Answer without model" if src == "no_facts" else "Model answer") + (f" ({who})" if who else "")
        return {"atom": a, "fact": fact if answered else "Free-text criterion", "source": src if answered else None,
                "value": verdict_label(st) if answered else None,
                "when": None, "code": None, "note": short(ev.get("reason"), 300), "status": st,
                "stub": is_stub(ev.get("model")), "model_answer": answered and src != "no_facts"}
    fact = ev.get("concept") or {"age": "Age", "sex": "Sex", "race": "Race", "ethnicity": "Ethnicity"}.get(a, a)
    value = None
    if "value" in ev:
        v = ev["value"]
        value = _num(v) + (f" {ev['unit']}" if ev.get("unit") and a != "age" else "")
        if a == "age":
            value = f"{v} {ev.get('unit') or 'years'}"
    elif ev.get("count") is not None:
        value = f"{ev['count']} records"
    elif ev.get("status") == "met" and a in ("condition", "medication", "procedure", "encounter"):
        value = "record present"
    when = ev.get("ts")
    if isinstance(when, (int, float)):
        when = datetime.fromtimestamp(when, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {"atom": a, "fact": fact, "value": value, "when": when, "code": ev.get("code"),
            "note": ev.get("reason"), "status": ev.get("status")}


# ----------------------------------------------------------------------------- events


def event_text(kind: str | None, display: str | None, value_num=None, value_text=None, unit=None) -> str:
    label = EVENT_KIND_LABELS.get(kind or "", kind or "event")
    s = f"{label}: {display}" if display else label
    if value_num is not None:
        s += f" = {_num(value_num)}" + (f" {unit}" if unit else "")
    elif value_text:
        s += f" = {value_text}"
    return s
