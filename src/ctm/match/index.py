"""Dependency index: dependency key -> the criteria that read it.

Rule criteria contribute their derived ``depends_on`` keys (exact keys).
Text criteria contribute their ``text_depends_on`` patterns, which may be
exact keys, prefixes such as ``cond:*`` or ``lab:LOINC:*``, or ``*`` (every
event). A lookup is one dict hit for exact keys plus at most two dict hits for
the prefixes of the key (``fam:`` and ``fam:SYSTEM:``) plus the ``*`` set.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Iterable

from ctm.rules.model import Criterion


class DependencyIndex:
    """Maps dependency keys to criterion ids, with the reverse lookups engines need."""

    def __init__(self, criteria: Iterable[Criterion] = ()):
        self.criteria: dict[str, Criterion] = {}
        self.by_trial: dict[str, list[str]] = defaultdict(list)
        self._exact: dict[str, set[str]] = defaultdict(set)
        self._prefix: dict[str, set[str]] = defaultdict(set)
        self._wildcard: set[str] = set()
        self.version = 0
        """Incremented on every change (lets callers cache derived lookups)."""
        for c in criteria:
            self.add(c)

    # -- building ------------------------------------------------------------

    def add(self, c: Criterion) -> None:
        """Add one criterion (replacing an existing one with the same id)."""
        if c.criterion_id in self.criteria:
            self.remove(c.criterion_id)
        self.criteria[c.criterion_id] = c
        self.version += 1
        self.by_trial[c.nct_id].append(c.criterion_id)
        for k in c.depends_on:
            if k == "*":
                self._wildcard.add(c.criterion_id)
            elif k.endswith("*"):
                self._prefix[k[:-1]].add(c.criterion_id)
            else:
                self._exact[k].add(c.criterion_id)

    def remove(self, criterion_id: str) -> None:
        c = self.criteria.pop(criterion_id)
        self.version += 1
        self.by_trial[c.nct_id].remove(criterion_id)
        if not self.by_trial[c.nct_id]:
            del self.by_trial[c.nct_id]
        for k in c.depends_on:
            if k == "*":
                self._wildcard.discard(criterion_id)
            elif k.endswith("*"):
                self._prefix[k[:-1]].discard(criterion_id)
            else:
                self._exact[k].discard(criterion_id)

    def remove_trial(self, nct_id: str) -> list[str]:
        cids = list(self.by_trial.get(nct_id, ()))
        for cid in cids:
            self.remove(cid)
        return cids

    # -- lookups -------------------------------------------------------------

    def lookup(self, key: str) -> set[str]:
        """All criterion ids whose dependencies match ``key``."""
        out = set(self._exact.get(key, ()))
        if self._prefix:
            fam, _, rest = key.partition(":")
            out.update(self._prefix.get(fam + ":", ()))
            system, sep, _ = rest.partition(":")
            if sep:
                out.update(self._prefix.get(f"{fam}:{system}:", ()))
        out.update(self._wildcard)
        return out

    def trials_for_key(self, key: str) -> set[str]:
        return {self.criteria[c].nct_id for c in self.lookup(key)}

    def criteria_of(self, nct_id: str) -> list[str]:
        return list(self.by_trial.get(nct_id, ()))

    def keys_of(self, criterion_id: str) -> tuple[str, ...]:
        return self.criteria[criterion_id].depends_on

    @property
    def trials(self) -> list[str]:
        return sorted(self.by_trial)

    def stats(self) -> dict:
        """Sizes, for reports: keys, criteria, trials, mean criteria per exact key."""
        exact = {k: v for k, v in self._exact.items() if v}
        return {
            "criteria": len(self.criteria),
            "trials": len(self.by_trial),
            "exact_keys": len(exact),
            "prefix_patterns": sum(1 for v in self._prefix.values() if v),
            "wildcard_criteria": len(self._wildcard),
            "mean_criteria_per_key": (sum(len(v) for v in exact.values()) / len(exact)) if exact else 0.0,
        }
