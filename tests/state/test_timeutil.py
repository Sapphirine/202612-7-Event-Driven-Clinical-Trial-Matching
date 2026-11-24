"""Time helpers: epoch conversion, birthdays (leap years), completed age."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pytest

from ctm.state import DAY, age_years, anniversary, parse_date, to_epoch, to_iso


def test_to_epoch_forms_agree():
    want = 1_767_225_600  # 2026-01-01T00:00:00Z
    assert to_epoch("2026-01-01T00:00:00Z") == want
    assert to_epoch("2026-01-01") == want
    assert to_epoch("2026-01-01T01:00:00+01:00") == want
    assert to_epoch(datetime(2026, 1, 1)) == want  # naive = UTC
    assert to_epoch(datetime(2026, 1, 1, tzinfo=timezone.utc)) == want
    assert to_epoch(date(2026, 1, 1)) == want
    assert to_epoch(want) == want
    assert to_epoch("2026-01-01T00:00:00.900Z") == want  # sub-second dropped
    with pytest.raises(TypeError):
        to_epoch(True)
    with pytest.raises(TypeError):
        to_epoch(1.5)


def test_to_iso_roundtrip():
    for s in ("1917-03-04T05:06:07Z", "2026-11-01T00:00:00Z", "2000-02-29T23:59:59Z"):
        assert to_iso(to_epoch(s)) == s
    assert to_iso(None) is None


def test_parse_date():
    assert parse_date("1960-05-01") == date(1960, 5, 1)
    assert parse_date("1960-05-01T00:00:00Z") == date(1960, 5, 1)
    assert parse_date(None) is None and parse_date("") is None
    assert parse_date(date(2000, 1, 1)) == date(2000, 1, 1)


def test_anniversary_and_leap_birthdays():
    b = date(1960, 5, 1)
    assert anniversary(b, 65) == to_epoch("2025-05-01")
    leap = date(2004, 2, 29)
    assert anniversary(leap, 18) == to_epoch("2022-03-01")  # 2022 not a leap year
    assert anniversary(leap, 20) == to_epoch("2024-02-29")  # 2024 is
    assert anniversary(leap, 96) == to_epoch("2100-03-01")  # 2100 is not (century rule)
    assert anniversary(date(1904, 2, 29), 96) == to_epoch("2000-02-29")  # 2000 is


@pytest.mark.parametrize("birth,at,age", [
    ("1960-05-01", "2025-04-30T23:59:59Z", 64),
    ("1960-05-01", "2025-05-01T00:00:00Z", 65),
    ("2004-02-29", "2022-02-28T23:59:59Z", 17),
    ("2004-02-29", "2022-03-01T00:00:00Z", 18),
    ("2004-02-29", "2024-02-29T00:00:00Z", 20),
    ("2004-02-29", "2024-02-28T12:00:00Z", 19),
    ("2000-01-01", "1999-12-31T00:00:00Z", -1),
])
def test_age_years(birth, at, age):
    assert age_years(date.fromisoformat(birth), to_epoch(at)) == age


def test_age_matches_anniversary_everywhere():
    b = date(1996, 2, 29)
    t = to_epoch("2010-01-01")
    for d in range(0, 6 * 366):
        x = t + d * DAY
        n = age_years(b, x)
        assert anniversary(b, n) <= x < anniversary(b, n + 1)
    assert DAY == int(timedelta(days=1).total_seconds())
