"""In-memory form of rule format v1.

The JSON form is parsed into these small immutable classes by
:func:`ctm.rules.validate.parse_criterion`; nothing else should build them from
untrusted input. Codes are stored already normalised as ``SYSTEM:code``.

Node types (JSON ``"type"`` field):

* logic: ``and`` (``items``), ``or`` (``items``), ``not`` (``item``)
* atoms: ``age``, ``sex``, ``condition``, ``medication``, ``procedure``, ``lab``
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterator, Union

# Criterion-level vocabularies -------------------------------------------------

POLARITIES = ("inclusion", "exclusion", "unknown")
CRITERION_STATUSES = ("rule", "text", "unobservable", "not_patient")

CONDITION_STATES = ("active", "ever", "onset")
MEDICATION_STATES = ("current", "ever", "started")
LAB_SELECTS = ("latest", "any", "min", "max")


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
    """Completed years of age at evaluation time, inclusive bounds."""

    min: int | None = None
    max: int | None = None


@dataclass(frozen=True, slots=True)
class Sex:
    value: str  # "M" or "F"


@dataclass(frozen=True, slots=True)
class Condition:
    """A diagnosis from a code set.

    state ``active``: has it now (``min_duration_days``: and has had it that long).
    state ``ever``: has ever had it (``lookback_days``: at some time in the window).
    state ``onset``: was first diagnosed inside the window (``lookback_days`` required).
    """

    concept: str
    codes: tuple[str, ...]
    state: str = "active"
    lookback_days: int | None = None
    min_duration_days: int | None = None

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

    family = "med"


@dataclass(frozen=True, slots=True)
class Procedure:
    """A procedure from a code set, ever or within ``lookback_days``."""

    concept: str
    codes: tuple[str, ...]
    lookback_days: int | None = None

    family = "proc"


@dataclass(frozen=True, slots=True)
class Lab:
    """An observation from a code set.

    Results inside the window (``lookback_days``; all results if absent) are
    reduced by ``select``: ``latest`` (the most recent), ``any`` (at least one
    passes), ``min`` / ``max`` (the smallest / largest value). The test is one
    of: numeric bounds ``min`` / ``max`` in ``unit`` (inclusive), a text match
    ``text_in`` (case-insensitive), or none (the patient simply has a result).
    """

    concept: str
    codes: tuple[str, ...]
    select: str = "latest"
    lookback_days: int | None = None
    min: float | None = None
    max: float | None = None
    unit: tuple[str, ...] | None = None
    text_in: tuple[str, ...] | None = None

    family = "lab"

    @property
    def has_value_test(self) -> bool:
        return self.min is not None or self.max is not None or self.text_in is not None


Atom = Union[Age, Sex, Condition, Medication, Procedure, Lab]
Node = Union[And, Or, Not, Atom]
CodedAtom = Union[Condition, Medication, Procedure, Lab]

TYPE_NAMES: dict[type, str] = {
    And: "and",
    Or: "or",
    Not: "not",
    Age: "age",
    Sex: "sex",
    Condition: "condition",
    Medication: "medication",
    Procedure: "procedure",
    Lab: "lab",
}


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
    if isinstance(atom, Age):
        return ("demo:age",)
    if isinstance(atom, Sex):
        return ("demo:sex",)
    return tuple(f"{atom.family}:{c}" for c in atom.codes)


def atom_time_sensitive(atom: Atom) -> bool:
    """True if the atom's value can change with time alone (no new event)."""
    if isinstance(atom, Age):
        return True
    if isinstance(atom, Sex):
        return False
    if atom.lookback_days is not None:
        return True
    return getattr(atom, "min_duration_days", None) is not None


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
