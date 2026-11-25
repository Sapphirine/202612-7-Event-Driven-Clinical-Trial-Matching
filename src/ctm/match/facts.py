"""The facts a text criterion depends on, and their hash (one place for engine and judge).

A ``text`` criterion depends on fact-key patterns (``depends_on``): an exact key
such as ``lab:LOINC:4548-4``, a family prefix such as ``cond:*`` or ``*``. The
judging service is asked about exactly those facts, and an answer is valid only
while they are unchanged. Both sides therefore use this module:

* :func:`facts_hash` (``FactHasher``) - the hash the engine records in every
  judge request and compares with an answer's ``facts_hash``. It is the same
  computation as before (it moved here from ``ctm.replay.verify``, which still
  re-exports it): per key an order-free sum of SHA-1 digests of the facts
  (each fact includes its ``event_id``), per prefix a SHA-1 over the keys, plus
  the patient's death. Because event ids are hashed, the hash is specific to
  the patient: two patients with the same-looking records have different hashes.
* :func:`select_keys` - the fact keys behind the patterns (the same selection).
* :func:`fact_view` - a JSON-able, readable view of those facts for the prompt
  (dates, values, displays; age and sex added for the prompt but not hashed).
* :func:`criterion_facts` - ``(view, hash)`` for one (criterion, patient state).

The view changes exactly when the hash changes, except for the parts added for
the prompt (``as_of``, age, sex, race / ethnicity), which the hash does not cover.
"""

from __future__ import annotations

import hashlib
from typing import Any, Iterable

from ctm.state import PatientState
from ctm.state.patient_state import OPEN_END, UNKNOWN_START
from ctm.state.timeutil import age_years, to_iso

_FAMILY_STORE = {"cond": "bounds", "med": "bounds", "lab": "obs", "proc": "points", "enc": "points"}
_KIND = {"cond": "condition", "med": "medication", "lab": "observation", "proc": "procedure", "enc": "encounter"}


class FactHasher:
    """Hash of the patient facts matching a set of dependency key patterns.

    Per key, an order-independent sum of per-fact SHA-1 digests is kept and
    updated incrementally (facts only grow); per prefix (``cond:``,
    ``lab:LOINC:``, ``*``) and per pattern set the result is memoised by the
    patient's fact count.
    """

    def __init__(self):
        self._key: dict[tuple[str, str], tuple[int, int, int, frozenset]] = {}
        self._prefix: dict[tuple[str, str], tuple[int, str]] = {}
        self._set: dict[tuple[str, tuple[str, ...]], tuple[int, str]] = {}

    @staticmethod
    def _fact_digest(f) -> int:
        return int.from_bytes(hashlib.sha1(repr(f).encode()).digest()[:8], "big")

    def key_hash(self, st: PatientState, key: str) -> int:
        store = getattr(st, _FAMILY_STORE.get(key.split(":", 1)[0], "points"))
        facts = store.get(key, ())
        memo = self._key.get((st.patient_id, key))
        n = len(facts)
        if memo is not None and memo[0] == n:
            return memo[1]
        if memo is not None and n > memo[0]:
            old_n, total, mx, at_mx = memo
            new = [f for f in reversed(facts[-(n - old_n) - len(at_mx):]) if f[0] >= mx and f[1] not in at_mx]
            if len(new) == n - old_n:
                for f in new:
                    total = (total + self._fact_digest(f)) % (1 << 64)
                mx2 = facts[-1][0]
                at = frozenset(f[1] for f in facts if f[0] == mx2) if mx2 != mx else at_mx | {f[1] for f in new}
                self._key[(st.patient_id, key)] = (n, total, mx2, at)
                return total
        total = 0
        for f in facts:
            total = (total + self._fact_digest(f)) % (1 << 64)
        mx = facts[-1][0] if facts else 0
        self._key[(st.patient_id, key)] = (n, total, mx, frozenset(f[1] for f in facts if f[0] == mx))
        return total

    def prefix_hash(self, st: PatientState, prefix: str) -> str:
        n = st.n_events
        memo = self._prefix.get((st.patient_id, prefix))
        if memo and memo[0] == n:
            return memo[1]
        parts = []
        for store in (st.bounds, st.obs, st.points):
            for k in store:
                if k.startswith(prefix):
                    parts.append((k, self.key_hash(st, k)))
        parts.sort()
        h = hashlib.sha1(repr(parts).encode()).hexdigest()
        self._prefix[(st.patient_id, prefix)] = (n, h)
        return h

    def __call__(self, st: PatientState, patterns: tuple[str, ...]) -> str:
        n = st.n_events
        memo = self._set.get((st.patient_id, patterns))
        if memo and memo[0] == n:
            return memo[1]
        parts = []
        for p in patterns:
            if p == "*":
                parts.append((p, self.prefix_hash(st, "")))
            elif p.endswith("*"):
                parts.append((p, self.prefix_hash(st, p[:-1])))
            else:
                parts.append((p, self.key_hash(st, p)))
        parts.append(("death", repr(st.death)))
        h = hashlib.sha1(repr(parts).encode()).hexdigest()
        self._set[(st.patient_id, patterns)] = (n, h)
        return h

    def forget(self, patient_id: str) -> None:
        """Drop the memo entries of one patient (bounded memory in long runs)."""
        for d in (self._key, self._prefix, self._set):
            for k in [k for k in d if k[0] == patient_id]:
                del d[k]


def facts_hash(state: PatientState, patterns: Iterable[str]) -> str:
    """The engine's hash of the facts behind ``patterns`` (no memo kept)."""
    return FactHasher()(state, tuple(patterns))


def select_keys(state: PatientState, patterns: Iterable[str]) -> list[str]:
    """Fact keys of ``state`` covered by ``patterns``, with the hasher's selection rules."""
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


def fact_view(state: PatientState, patterns: Iterable[str], as_of: int | None = None) -> dict[str, Any]:
    """JSON-able view of the facts behind ``patterns`` (plus demographics for the prompt).

    ``items`` are sorted by key. Conditions / medications are periods
    ``[start, end]`` (``None`` = before the record began / still active);
    observations are ``[time, value, unit]`` or ``[time, text]``; procedures and
    encounters are times. No event ids: the view is the same for two patients
    with the same records (the hash is not).
    """
    patterns = tuple(patterns)
    items = []
    n = 0
    for k in select_keys(state, patterns):
        fam = k.split(":", 1)[0]
        it: dict[str, Any] = {"key": k, "kind": _KIND.get(fam, fam), "display": state.labels.get(k, k)}
        if fam in ("cond", "med"):
            it["periods"] = [[_iso(s), _iso(e)] for s, e, _, _ in state.periods(k)]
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
    patient: dict[str, Any] = {"sex": state.sex,
                               "age_years": age_years(state.birth_date, as_of)
                               if (state.birth_date and as_of is not None) else None}
    for f in ("race", "ethnicity"):
        if rec.get(f):
            patient[f] = rec[f]
    return {"as_of": to_iso(as_of) if as_of is not None else None, "patient": patient,
            "deceased_at": to_iso(state.death_ts) if state.death_ts is not None else None,
            "patterns": list(patterns), "n_facts": n, "items": items}


def criterion_facts(criterion, state: PatientState, as_of: int | None = None,
                    hasher: FactHasher | None = None) -> tuple[dict[str, Any], str]:
    """``(fact view, facts_hash)`` of one text criterion for one patient - what a judge request carries."""
    pats = tuple(criterion.depends_on)
    return fact_view(state, pats, as_of), (hasher or FactHasher())(state, pats)


__all__ = ["FactHasher", "criterion_facts", "fact_view", "facts_hash", "select_keys"]
