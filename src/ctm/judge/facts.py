"""Service-side helpers around the core's fact view.

The fact selection, the view and the hash live in the core
(:mod:`ctm.match.facts`): :func:`select_keys`, :func:`fact_view`,
:func:`facts_hash` / :class:`FactHasher` and :func:`criterion_facts`
(``(view, hash)`` in one call). They are re-exported here so the service and the
engine can never disagree; a test guards that these names ARE the core's.

Only what is specific to the judging service is defined in this module:
:func:`is_uninformative` (the no-facts shortcut) and :func:`render_view` (the
compact text put into the prompt).

What the hash does NOT cover (and so neither does the cache key): age and sex
(``demo:*`` patterns contribute nothing), and the request time. The view adds
them for the prompt but they are not part of ``facts_hash``.
"""
from __future__ import annotations

from typing import Any

from ctm.match.facts import FactHasher, criterion_facts, fact_view, facts_hash, select_keys

__all__ = ["FactHasher", "criterion_facts", "fact_view", "facts_hash", "select_keys",
           "is_uninformative", "render_view"]


def is_uninformative(view: dict[str, Any]) -> bool:
    """No recorded fact at all behind the criterion's dependencies (only demographics)."""
    return view.get("n_facts", 0) == 0


# ---------------------------------------------------------------------------- rendering for the prompt

MAX_RESULTS_PER_LAB = 6
MAX_PERIODS = 6
MAX_ITEMS = 80


def _d(s: str | None) -> str:
    return s[:10] if s else "?"


def render_view(view: dict[str, Any]) -> str:
    """Compact text of a fact view (dates only; latest results first; long lists shortened)."""
    p = view.get("patient") or {}
    head = [f"Today (simulated date): {_d(view.get('as_of'))}",
            f"Sex: {p.get('sex') or 'unknown'}; age: {p['age_years'] if p.get('age_years') is not None else 'unknown'}"
            + (f"; race: {p['race']}" if p.get("race") else "")
            + (f"; ethnicity: {p['ethnicity']}" if p.get("ethnicity") else "")]
    if view.get("deceased_at"):
        head.append(f"Deceased on {_d(view['deceased_at'])}")
    lines = []
    for it in view.get("items", [])[:MAX_ITEMS]:
        name = it["display"]
        if "periods" in it:
            ps = it["periods"]
            label = "Diagnosis" if it["kind"] == "condition" else "Medication"
            spans = []
            for s, e in ps[-MAX_PERIODS:]:
                spans.append(f"{_d(s) if s else 'before record'} to {'ongoing' if e is None else _d(e)}")
            more = f" (+{len(ps) - MAX_PERIODS} earlier)" if len(ps) > MAX_PERIODS else ""
            lines.append(f"- {label}: {name}: " + "; ".join(spans) + more)
        elif "results" in it:
            rs = it["results"]
            shown = []
            for r in reversed(rs[-MAX_RESULTS_PER_LAB:]):
                if len(r) == 3:
                    v = r[1]
                    v = f"{v:g}" if isinstance(v, float) else v
                    shown.append(f"{_d(r[0])} {v} {r[2] or ''}".rstrip())
                else:
                    shown.append(f"{_d(r[0])} {r[1]}")
            more = f" ({len(rs)} results, latest {MAX_RESULTS_PER_LAB} shown)" if len(rs) > MAX_RESULTS_PER_LAB else ""
            lines.append(f"- Lab/observation: {name}: " + "; ".join(shown) + more)
        else:
            ts = it["times"]
            label = "Procedure" if it["kind"] == "procedure" else "Encounter"
            if len(ts) == 1:
                lines.append(f"- {label}: {name}: {_d(ts[0])}")
            else:
                lines.append(f"- {label}: {name}: {len(ts)} times, first {_d(ts[0])}, last {_d(ts[-1])}")
    if len(view["items"]) > MAX_ITEMS:
        lines.append(f"- ... {len(view['items']) - MAX_ITEMS} more record types not shown")
    if not lines:
        lines = ["- (no recorded diagnoses, medications, labs, procedures or encounters of the relevant kinds)"]
    return "\n".join(head) + "\nRelevant records:\n" + "\n".join(lines)
