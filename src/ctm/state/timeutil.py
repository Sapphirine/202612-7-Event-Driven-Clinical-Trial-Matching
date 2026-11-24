"""Time helpers shared by the state, evaluator and engines.

All internal times are integer seconds since 1970-01-01T00:00:00Z ("epoch
seconds"). Integers keep the arithmetic exact (a 180-day lookback is exactly
180 * 86400 seconds), compare fast, and serialise to JSON without loss.

Birthdays: a patient born on date D turns N years old at 00:00:00 UTC on the
N-th anniversary of D. Someone born on 29 February turns a year older on
1 March in non-leap years (the convention used in, e.g., UK and Hong Kong law).
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from functools import lru_cache

DAY = 86_400
"""Seconds in one day."""

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_ONE_SECOND = timedelta(seconds=1)

TimeLike = int | datetime | date | str


def to_epoch(t: TimeLike) -> int:
    """Convert a time to epoch seconds.

    Accepts an int (already epoch seconds), an aware or naive ``datetime``
    (naive means UTC), a ``date`` (midnight UTC), or an ISO-8601 string such as
    ``"2026-03-01T08:30:00Z"`` or ``"2026-03-01"``. Sub-second parts are dropped.
    """
    if isinstance(t, bool):
        raise TypeError("a bool is not a time")
    if isinstance(t, int):
        return t
    if isinstance(t, str):
        s = t.strip()
        if len(s) == 10:
            return to_epoch(date.fromisoformat(s))
        t = datetime.fromisoformat(s)
    if isinstance(t, datetime):
        if t.tzinfo is None:
            t = t.replace(tzinfo=timezone.utc)
        return (t - _EPOCH) // _ONE_SECOND
    if isinstance(t, date):
        return (date_to_dt(t) - _EPOCH) // _ONE_SECOND
    raise TypeError(f"cannot interpret {t!r} as a time")


def date_to_dt(d: date) -> datetime:
    """Midnight UTC at the start of ``d``."""
    return datetime(d.year, d.month, d.day, tzinfo=timezone.utc)


def to_iso(t: int | None) -> str | None:
    """Epoch seconds -> ``YYYY-MM-DDTHH:MM:SSZ`` (None stays None)."""
    if t is None:
        return None
    return (_EPOCH + timedelta(seconds=t)).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_date(d: date | str | None) -> date | None:
    """Parse a ``YYYY-MM-DD`` date (a datetime string keeps only its date part)."""
    if d is None or d == "":
        return None
    if isinstance(d, datetime):
        return d.date()
    if isinstance(d, date):
        return d
    return date.fromisoformat(str(d)[:10])


@lru_cache(maxsize=65_536)
def anniversary(birth: date, years: int) -> int:
    """Epoch seconds at which someone born on ``birth`` turns ``years`` old.

    29 February birthdays fall on 1 March in non-leap years.
    """
    y = birth.year + years
    try:
        d = date(y, birth.month, birth.day)
    except ValueError:  # 29 Feb in a non-leap year
        d = date(y, 3, 1)
    return to_epoch(d)


@lru_cache(maxsize=65_536)
def month_anniversary(birth: date, months: int) -> int:
    """Epoch seconds at which someone born on ``birth`` turns ``months`` months old.

    Same rule as birthdays: a day that does not exist in the target month
    (31st, 30th, 29 Feb) moves to the 1st of the following month.
    """
    y, m = divmod(birth.month - 1 + months, 12)
    y += birth.year
    m += 1
    try:
        d = date(y, m, birth.day)
    except ValueError:
        d = date(y + (m == 12), m % 12 + 1, 1)
    return to_epoch(d)


def age_months(birth: date, t: int) -> int:
    """Completed months of age at epoch time ``t``."""
    d = (_EPOCH + timedelta(seconds=t)).date()
    months = (d.year - birth.year) * 12 + d.month - birth.month
    if t < month_anniversary(birth, months):
        months -= 1
    return months


def age_years(birth: date, t: int) -> int:
    """Completed years of age at epoch time ``t`` (may be negative before birth)."""
    d = (_EPOCH + timedelta(seconds=t)).date()
    years = d.year - birth.year
    if t < anniversary(birth, years):
        years -= 1
    return years
