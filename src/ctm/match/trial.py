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
* ``text`` and ``unobservable`` criteria take the status their evaluation gave
  (``unknown`` until a judge decides), so an unjudged one is pending.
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

from .evaluation import MET, NOT_MET

ELIGIBLE = "eligible"
INELIGIBLE = "ineligible"
POSSIBLE = "possible"

PASS, FAIL, PENDING = "pass", "fail", "pending"


@dataclass(frozen=True, slots=True)
class TrialStatus:
    status: str
    failed: int = 0
    pending: int = 0
    deceased: bool = False

    @property
    def blocking(self) -> int:
        return self.failed + self.pending

    def to_dict(self) -> dict:
        return {"status": self.status, "failed": self.failed, "pending": self.pending,
                "blocking": self.blocking, "deceased": self.deceased}


def criterion_outcome(criterion: Criterion, status: str) -> str | None:
    """pass / fail / pending for one criterion result (None if ignored)."""
    if criterion.status == "not_patient":
        return None
    if criterion.polarity == "inclusion":
        return PASS if status == MET else FAIL if status == NOT_MET else PENDING
    if criterion.polarity == "exclusion":
        return FAIL if status == MET else PASS if status == NOT_MET else PENDING
    return PENDING


def trial_status(results: Iterable[tuple[Criterion, str]], deceased: bool = False) -> TrialStatus:
    """Combine ``(criterion, criterion_status)`` pairs of one trial."""
    failed = pending = 0
    for crit, status in results:
        o = criterion_outcome(crit, status)
        if o == FAIL:
            failed += 1
        elif o == PENDING:
            pending += 1
    if deceased or failed:
        s = INELIGIBLE
    elif pending:
        s = POSSIBLE
    else:
        s = ELIGIBLE
    return TrialStatus(s, failed, pending, deceased)
