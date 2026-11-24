"""In-memory form of rule format v1.1.

The JSON form is parsed into these small immutable classes by
:func:`ctm.rules.validate.parse_criterion`; nothing else should build them from
untrusted input. Codes are stored already normalised as ``SYSTEM:code``.

Node types (JSON ``"type"`` field):

* logic: ``and`` (``items``), ``or`` (``items``), ``not`` (``item``)
* atoms: ``age``, ``sex``, ``race``, ``ethnicity``, ``condition``, ``medication``,
  ``procedure``, ``encounter``, ``lab``

v1.1 is a strict superset of v1: every v1 rule parses to the same objects
(new fields default to "absent") and evaluates identically.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterator, Union

FORMAT_VERSION = "1.1"
"""Version of the rule format implemented here."""
FORMAT_VERSIONS = ("1", "1.1")
"""Values accepted in a record's optional ``format_version`` field."""

# Criterion-level vocabularies -------------------------------------------------

POLARITIES = ("inclusion", "exclusion", "unknown")
CRITERION_STATUSES = ("rule", "text", "unobservable", "human", "not_patient")
"""``human`` (v1.1): only a person can decide (willingness, investigator judgement,
life expectancy, language ability, consent). Never judged by the LLM; at trial
level it behaves like ``unobservable`` (pending, "to be confirmed")."""

CONDITION_STATES = ("active", "ever", "onset")
MEDICATION_STATES = ("current", "ever", "started")
LAB_SELECTS = ("latest", "any", "min", "max")
AGE_UNITS = ("years", "months")
MISSING_CHOICES = ("not_met", "unknown")
OPAQUE_WHY = ("data", "human", "text")
"""Why an ``opaque`` part cannot be checked: the data source lacks it (like status
``unobservable``), only a person can decide (``human``), or it needs reading (``text``)."""

RACES = ("white", "black", "asian", "native", "hawaiian", "other")
"""Race values of the patient table (Synthea vocabulary)."""
ETHNICITIES = ("hispanic", "nonhispanic")


# Logic nodes --------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class And:
    items: tuple["Node", ...]


@dataclass(frozen=True, slots=True)
class Or:
    items: tuple["Node", ...]


@dataclass(frozen=True, slots=True)
class Not:
    item: "Node"


# Atoms --------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Age:
    """Completed years (or months, v1.1) of age at evaluation time, inclusive bounds."""

    min: int | None = None
    max: int | None = None
    unit: str = "years"


@dataclass(frozen=True, slots=True)
class Sex:
    value: str  # "M" or "F"


@dataclass(frozen=True, slots=True)
class Race:
    """v1.1: the patient's race is one of ``values``."""

    values: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Ethnicity:
    """v1.1: the patient's ethnicity is one of ``values``."""

    values: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Condition:
    """A diagnosis from a code set.

    state ``active``: has it now (``min_duration_days``: and has had it that long).
    state ``ever``: has ever had it (``lookback_days``: at some time in the window).
    state ``onset``: was diagnosed inside the window (``lookback_days`` required);
    v1.1 ``min_count``: at least that many episodes started in the window.
    v1.1 ``first_before_days`` (states active / ever): the earliest record of the
    concept is at least that many days old.
    v1.1 ``if_missing``: overrides the policy when there is no record.
    """

    concept: str
    codes: tuple[str, ...]
    state: str = "active"
    lookback_days: int | None = None
    min_duration_days: int | None = None
    min_count: int | None = None
    first_before_days: int | None = None
    if_missing: str | None = None

    family = "cond"


@dataclass(frozen=True, slots=True)
class Medication:
    """A drug from a code set; states ``current`` / ``ever`` / ``started``.

    Same meaning as :class:`Condition` with active -> current, onset -> started.
    """

    concept: str
    codes: tuple[str, ...]
    state: str = "current"
    lookback_days: int | None = None
    min_duration_days: int | None = None
    min_count: int | None = None
    first_before_days: int | None = None
    if_missing: str | None = None

    family = "med"


@dataclass(frozen=True, slots=True)
class Procedure:
    """A procedure from a code set, ever or within ``lookback_days``.

    v1.1: ``min_count`` records in the window (default 1); ``first_before_days``:
    the earliest record (any time) is at least that many days old;
    ``if_missing`` overrides the policy when there is no record in the window.
    """

    concept: str
    codes: tuple[str, ...]
    lookback_days: int | None = None
    min_count: int | None = None
    first_before_days: int | None = None
    if_missing: str | None = None

    family = "proc"


@dataclass(frozen=True, slots=True)
class Encounter:
    """v1.1: a visit of a type from a code set (hospital admission, emergency, clinic).

    Same fields and meaning as :class:`Procedure`.
    """

    concept: str
    codes: tuple[str, ...]
    lookback_days: int | None = None
    min_count: int | None = None
    first_before_days: int | None = None
    if_missing: str | None = None

    family = "enc"


@dataclass(frozen=True, slots=True)
class Lab:
    """An observation from a code set.

    Results inside the window (``lookback_days``; all results if absent) are
    reduced by ``select``: ``latest`` (the most recent), ``any`` (at least one
    passes), ``min`` / ``max`` (the smallest / largest value). The test is one
    of: numeric bounds ``min`` / ``max`` in ``unit`` (inclusive; v1.1:
    ``min_exclusive`` / ``max_exclusive`` make them strict), a text match
    ``text_in`` (case-insensitive), or none (the patient simply has a result).
    v1.1 ``min_count`` (select ``any`` or no test): at least that many results
    pass. v1.1 ``if_missing``: overrides the policy when there is no result.
    """

    concept: str
    codes: tuple[str, ...]
    select: str = "latest"
    lookback_days: int | None = None
    min: float | None = None
    max: float | None = None
    unit: tuple[str, ...] | None = None
    text_in: tuple[str, ...] | None = None
    min_exclusive: bool = False
    max_exclusive: bool = False
    min_count: int | None = None
    if_missing: str | None = None

    family = "lab"

    @property
    def has_value_test(self) -> bool:
        return self.min is not None or self.max is not None or self.text_in is not None


@dataclass(frozen=True, slots=True)
class Opaque:
    """v1.1: a part of the criterion that cannot be checked. Always ``unknown``; no
    dependency keys; never time-sensitive. Lets a multi-item criterion be written in
    full so three-valued logic keeps it honest: ``or(A, opaque)`` is met when A is met,
    else unknown; ``and(A, opaque)`` is not met when A is not met, else unknown."""

    concept: str
    why: str


Atom = Union[Age, Sex, Race, Ethnicity, Condition, Medication, Procedure, Encounter, Lab, Opaque]
Node = Union[And, Or, Not, Atom]
CodedAtom = Union[Condition, Medication, Procedure, Encounter, Lab]

TYPE_NAMES: dict[type, str] = {
    And: "and",
    Or: "or",
    Not: "not",
    Age: "age",
    Sex: "sex",
    Race: "race",
    Ethnicity: "ethnicity",
    Condition: "condition",
    Medication: "medication",
    Procedure: "procedure",
    Encounter: "encounter",
    Lab: "lab",
    Opaque: "opaque",
}

_DEMO_KEYS = {Age: "demo:age", Sex: "demo:sex", Race: "demo:race", Ethnicity: "demo:ethnicity"}


# Tree helpers --------------------------------------------------------------------


def iter_atoms(node: Node) -> Iterator[Atom]:
    """All atoms in an expression tree, depth first."""
    if isinstance(node, (And, Or)):
        for child in node.items:
            yield from iter_atoms(child)
    elif isinstance(node, Not):
        yield from iter_atoms(node.item)
    else:
        yield node


def atom_keys(atom: Atom) -> tuple[str, ...]:
    """Dependency keys one atom reads."""
    demo = _DEMO_KEYS.get(type(atom))
    if demo is not None:
        return (demo,)
    if isinstance(atom, Opaque):
        return ()
    return tuple(f"{atom.family}:{c}" for c in atom.codes)


def atom_time_sensitive(atom: Atom) -> bool:
    """True if the atom's value can change with time alone (no new event)."""
    if isinstance(atom, Age):
        return True
    if isinstance(atom, (Sex, Race, Ethnicity, Opaque)):
        return False
    if atom.lookback_days is not None:
        return True
    return (getattr(atom, "min_duration_days", None) is not None
            or getattr(atom, "first_before_days", None) is not None)


def opaque_parts(c: "Criterion | Node | None") -> list[tuple[str, str]]:
    """``(concept, why)`` of every opaque atom in a criterion or expression (empty if none).

    A rule criterion with opaque parts is a "partial rule"."""
    node = c.expr if isinstance(c, Criterion) else c
    if node is None:
        return []
    return [(a.concept, a.why) for a in iter_atoms(node) if isinstance(a, Opaque)]


def has_opaque(c: "Criterion | Node | None") -> bool:
    return bool(opaque_parts(c))


def derive_depends_on(node: Node) -> tuple[str, ...]:
    """Sorted, de-duplicated dependency keys of an expression."""
    keys: set[str] = set()
    for atom in iter_atoms(node):
        keys.update(atom_keys(atom))
    return tuple(sorted(keys))


def derive_time_sensitive(node: Node) -> bool:
    return any(atom_time_sensitive(a) for a in iter_atoms(node))


# Criterion -------------------------------------------------------------------------


@dataclass(slots=True)
class Criterion:
    """One eligibility criterion of one trial.

    ``depends_on`` and ``time_sensitive`` are derived in ``__post_init__``:
    from ``expr`` for ``status == "rule"``, from ``text_depends_on`` (key
    patterns, ``*`` suffix allowed) for ``status == "text"``, and empty
    otherwise.
    """

    criterion_id: str
    nct_id: str
    polarity: str
    text: str
    status: str
    expr: Node | None = None
    text_depends_on: tuple[str, ...] = ()
    meta: dict | None = None
    depends_on: tuple[str, ...] = field(init=False, default=())
    time_sensitive: bool = field(init=False, default=False)

    def __post_init__(self) -> None:
        if self.status == "rule":
            assert self.expr is not None, "rule criterion needs expr"
            self.depends_on = derive_depends_on(self.expr)
            self.time_sensitive = derive_time_sensitive(self.expr)
        elif self.status == "text":
            self.depends_on = tuple(sorted(set(self.text_depends_on)))
            self.time_sensitive = False
        else:
            self.depends_on = ()
            self.time_sensitive = False
