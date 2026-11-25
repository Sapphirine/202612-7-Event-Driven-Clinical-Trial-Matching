"""The patient fact view of one text criterion: exactly the facts the engine hashes.

The streaming layer and the replay give every judge request a ``facts_hash``
computed by :class:`ctm.replay.verify.FactHasher` over the criterion's
``depends_on`` patterns. The core does not expose the selection of facts behind
that hash, so :func:`select_keys` re-implements it here **with the same rules**
(``*`` = every key of every store; ``prefix*`` = keys starting with the prefix in
every store; an exact key = that key in its family store; ``demo:*`` keys have no
facts) and :func:`facts_hash` calls the core hasher itself, so the hash in a
request is always the engine's. A test checks on random states that the two
selections agree (a fact view changes exactly when the hash changes).

Hook the core should expose (see docs/results/06_judging.md): a public
``fact_view(state, patterns)`` next to ``FactHasher`` so this copy can go.

What the hash does NOT cover (and so neither does the cache key): age and sex
(``demo:*`` patterns contribute nothing), and the request time. The view adds
them for the prompt (age at the request time, sex, race / ethnicity) but they are
not part of ``facts_hash``.
"""
from __future__ import annotations

from typing import Any, Iterable

from ctm.replay.verify import FactHasher
from ctm.state import PatientState
from ctm.state.patient_state import OPEN_END, UNKNOWN_START
from ctm.state.timeutil import age_years, to_iso

_FAMILY_STORE = {"cond": "bounds", "med": "bounds", "lab": "obs", "proc": "points", "enc": "points"}
_KIND = {"cond": "condition", "med": "medication", "lab": "observation", "proc": "procedure", "enc": "encounter"}

_HASHER = FactHasher()


def facts_hash(state: PatientState, patterns: Iterable[str]) -> str:
    """The engine's hash of the facts behind ``patterns`` (the core's own function)."""
    return _HASHER(state, tuple(patterns))


def select_keys(state: PatientState, patterns: Iterable[str]) -> list[str]:
    """Fact keys of ``state`` covered by ``patterns``, with FactHasher's selection rules."""
    keys: set[str] = set()
    for p in patterns:
        if p == "*" or p.endswith("*"):
            prefix = "" if p == "*" else p[:-1]
            for store in (state.bounds, state.obs, state.points):
                keys.update(k for k in store if k.startswith(prefix))
        else:
            store = getattr(state, _FAMILY_STORE.get(p.split(":", 1)[0], "points"))
            if store.get(p):
                keys.add(p)
    return sorted(keys)


def _iso(ts: int | None) -> str | None:
    if ts is None or ts in (UNKNOWN_START, OPEN_END):
        return None
    return to_iso(ts)


def fact_view(state: PatientState, patterns: Iterable[str], as_of: int) -> dict[str, Any]:
    """JSON-able view of the facts behind ``patterns`` (plus demographics for the prompt).

    ``items`` are sorted by key. Conditions / medications are periods
    ``[start, end]`` (``None`` = before the record began / still active);
    observations are ``[time, value, unit]`` or ``[time, text]``; procedures and
    encounters are times.
    """
    patterns = tuple(patterns)
    items = []
    n = 0
    for k in select_keys(state, patterns):
        fam = k.split(":", 1)[0]
        it: dict[str, Any] = {"key": k, "kind": _KIND.get(fam, fam), "display": state.labels.get(k, k)}
        if fam in ("cond", "med"):
            ps = state.periods(k)
            it["periods"] = [[_iso(s), _iso(e)] for s, e, _, _ in ps]
            n += len(state.bounds.get(k, ()))
        elif fam == "lab":
            obs = state.obs.get(k, ())
            it["results"] = [[to_iso(o[0]), o[2], o[4]] if o[2] is not None else [to_iso(o[0]), o[3]] for o in obs]
            n += len(obs)
        else:
            pts = state.points.get(k, ())
            it["times"] = [to_iso(p[0]) for p in pts]
            n += len(pts)
        items.append(it)
    rec = state.record or {}
    patient = {"sex": state.sex,
               "age_years": age_years(state.birth_date, as_of) if state.birth_date else None}
    for f in ("race", "ethnicity"):
        if rec.get(f):
            patient[f] = rec[f]
    return {"as_of": to_iso(as_of), "patient": patient,
            "deceased_at": to_iso(state.death_ts) if state.death_ts is not None else None,
            "patterns": list(patterns), "n_facts": n, "items": items}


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
