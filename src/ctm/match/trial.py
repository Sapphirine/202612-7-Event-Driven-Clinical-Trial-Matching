"""Trial-level status of one (patient, trial) pair from its criterion results.

Each criterion result is turned into pass / fail / pending:

==============  ===========  ===========  ==========
polarity        met          not_met      unknown
==============  ===========  ===========  ==========
inclusion       pass         **fail**     pending
exclusion       **fail**     pass         pending
unknown         pending      pending      pending
==============  ===========  ===========  ==========

* ``not_patient`` criteria are ignored.
* ``text`` criteria take the status their judge gave (``unknown`` until a
  judge decides), so an unjudged one is pending.
* ``unobservable`` and ``human`` (v1.1) criteria are always ``unknown``: they
  never fail a pair and are pending. They are also counted in ``to_confirm``
  (criteria only a person or another data source can settle).
* Criteria whose polarity is ``unknown`` (the splitter could not tell inclusion
  from exclusion) can never fail a trial, but a human must look at them, so
  they are always pending: such a trial is at best ``possible``.

Trial status: ``ineligible`` if the patient is dead or any criterion fails;
else ``possible`` if any is pending; else ``eligible``. ``blocking`` = fails +
pendings = the number of criteria standing between the patient and
``eligible`` (``blocking == 1`` is the "one criterion away" list).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from ctm.rules.model import Criterion

from .evaluation import MET, NOT_MET, is_opaque_unknown

ELIGIBLE = "eligible"
INELIGIBLE = "ineligible"
POSSIBLE = "possible"

PASS, FAIL, PENDING = "pass", "fail", "pending"
TO_CONFIRM_STATUSES = ("unobservable", "human")


@dataclass(frozen=True, slots=True)
class TrialStatus:
    status: str
    failed: int = 0
    pending: int = 0
    deceased: bool = False
    to_confirm: int = 0
    opaque_pending: int = 0
    """Pending rule criteria whose ``unknown`` comes (at least partly) from an ``opaque``
    part (a partial rule), as opposed to missing data such as an absent lab result."""

    @property
    def blocking(self) -> int:
        return self.failed + self.pending

    def to_dict(self) -> dict:
        return {"status": self.status, "failed": self.failed, "pending": self.pending,
                "blocking": self.blocking, "deceased": self.deceased, "to_confirm": self.to_confirm,
                "opaque_pending": self.opaque_pending}


def criterion_outcome(criterion: Criterion, status: str) -> str | None:
    """pass / fail / pending for one criterion result (None if ignored)."""
    if criterion.status == "not_patient":
        return None
    if criterion.polarity == "inclusion":
        return PASS if status == MET else FAIL if status == NOT_MET else PENDING
    if criterion.polarity == "exclusion":
        return FAIL if status == MET else PASS if status == NOT_MET else PENDING
    return PENDING


def trial_status(results: Iterable[tuple], deceased: bool = False) -> TrialStatus:
    """Combine ``(criterion, criterion_status)`` pairs of one trial.

    Items may also be ``(criterion, status, result)``; then ``opaque_pending`` is counted.
    """
    failed = pending = to_confirm = opaque = 0
    for item in results:
        crit, status = item[0], item[1]
        o = criterion_outcome(crit, status)
        if o == FAIL:
            failed += 1
        elif o == PENDING:
            pending += 1
            if crit.status in TO_CONFIRM_STATUSES:
                to_confirm += 1
            elif len(item) > 2 and item[2] is not None and is_opaque_unknown(item[2]):
                opaque += 1
    if deceased or failed:
        s = INELIGIBLE
    elif pending:
        s = POSSIBLE
    else:
        s = ELIGIBLE
    return TrialStatus(s, failed, pending, deceased, to_confirm, opaque)
