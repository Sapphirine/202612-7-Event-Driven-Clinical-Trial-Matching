"""next_change_at: exact times for birthdays, windows, durations, compounds, death."""

from __future__ import annotations

import random

import pytest

from ctm.match import MET, NOT_MET, UNKNOWN, evaluate
from ctm.match.evaluation import MAX_TIMER_STEPS
from ctm.rules import parse_expr
from ctm.state import DAY, to_epoch

T = to_epoch


def ev(expr, st, at):
    return evaluate(parse_expr(expr), st, at)


def assert_flips_exactly_at(expr, st, at):
    """Status is constant on [at, next) and differs at next (checked at next-1 and next)."""
    r = ev(expr, st, at)
    n = r.next_change_at
    assert n is not None and n > T(at)
    assert ev(expr, st, n - 1).status == r.status
    assert ev(expr, st, n).status != r.status
    return r, n


# ---------------------------------------------------------------- age

def test_age_min_crossing(f):
    st = f.state(birth_date="2008-07-20")
    r, n = assert_flips_exactly_at({"type": "age", "min": 18}, st, "2026-01-01T00:00:00Z")
    assert r.status == NOT_MET and n == T("2026-07-20")
    after = ev({"type": "age", "min": 18}, st, n)
    assert after.status == MET and after.next_change_at is None


def test_age_max_crossing(f):
    st = f.state(birth_date="1960-05-01")
    # "max 65" holds until the 66th birthday
    r, n = assert_flips_exactly_at({"type": "age", "max": 65}, st, "2024-01-01T00:00:00Z")
    assert r.status == MET and n == T("2026-05-01")
    assert ev({"type": "age", "max": 65}, st, n).next_change_at is None


def test_age_range_two_crossings(f):
    st = f.state(birth_date="2010-03-10")
    q = {"type": "age", "min": 18, "max": 20}
    r = ev(q, st, "2020-01-01T00:00:00Z")
    assert r.status == NOT_MET and r.next_change_at == T("2028-03-10")
    r = ev(q, st, r.next_change_at)
    assert r.status == MET and r.next_change_at == T("2031-03-10")
    r = ev(q, st, r.next_change_at)
    assert r.status == NOT_MET and r.next_change_at is None


@pytest.mark.parametrize("birth,years,want", [
    ("2008-02-29", 18, "2026-03-01"),  # 2026 is not a leap year
    ("2004-02-29", 20, "2024-02-29"),  # 2024 is
    ("1999-12-31", 18, "2017-12-31"),
])
def test_age_leap_birthdays(f, birth, years, want):
    st = f.state(birth_date=birth)
    r = ev({"type": "age", "min": years}, st, "2000-01-01T00:00:00Z")
    assert r.next_change_at == T(want)
    assert ev({"type": "age", "min": years}, st, T(want) - 1).status == NOT_MET
    assert ev({"type": "age", "min": years}, st, T(want)).status == MET


# ---------------------------------------------------------------- lab windows

A1C = {"type": "lab", "concept": "HbA1c", "codes": ["LOINC:4548-4"], "min": 7, "max": 10, "unit": "%",
       "lookback_days": 180}


def test_lab_result_leaves_window(f):
    st = f.state(f.obs("2026-03-10T08:30:00Z", 8.2))
    r, n = assert_flips_exactly_at(A1C, st, "2026-03-10T08:30:00Z")
    assert r.status == MET and n == T("2026-03-10T08:30:00Z") + 180 * DAY
    assert ev(A1C, st, n).status == UNKNOWN
    assert ev(A1C, st, n).next_change_at is None


def test_latest_ignores_older_results_leaving(f):
    # the older (failing) result leaves first, but "latest" never looked at it
    st = f.state(f.obs("2026-01-10T00:00:00Z", 6.8), f.obs("2026-03-10T00:00:00Z", 8.2))
    r = ev(A1C, st, "2026-03-10T00:00:00Z")
    assert r.status == MET and r.next_change_at == T("2026-03-10") + 180 * DAY


def test_any_changes_when_last_passing_result_leaves(f):
    q = {**A1C, "select": "any"}
    st = f.state(f.obs("2026-01-10T00:00:00Z", 8.0), f.obs("2026-03-10T00:00:00Z", 12.0))
    r, n = assert_flips_exactly_at(q, st, "2026-03-10T00:00:00Z")
    assert r.status == MET and n == T("2026-01-10") + 180 * DAY
    assert ev(q, st, n).status == NOT_MET


def test_min_changes_when_low_value_leaves(f):
    q = {"type": "lab", "concept": "eGFR", "codes": ["LOINC:33914-3"], "select": "min", "min": 30,
         "unit": "mL/min", "lookback_days": 90}
    o = lambda ts, v: f.obs(ts, v, unit="mL/min", code="33914-3")
    st = f.state(o("2026-01-01T00:00:00Z", 25), o("2026-02-01T00:00:00Z", 40))
    r, n = assert_flips_exactly_at(q, st, "2026-02-01T00:00:00Z")
    assert r.status == NOT_MET and n == T("2026-01-01") + 90 * DAY


def test_future_result_is_a_candidate(f):
    # a result dated after the evaluation time (late clock) enters the window at its own time
    st = f.state(f.obs("2026-04-01T00:00:00Z", 8.0))
    r = ev(A1C, st, "2026-03-01T00:00:00Z")
    assert r.status == UNKNOWN and r.next_change_at == T("2026-04-01")


# ---------------------------------------------------------------- periods

INSULIN = {"type": "medication", "concept": "Insulin", "codes": ["RXNORM:106892"]}


def test_no_insulin_in_past_90_days(f):
    q = {"type": "not", "item": {**INSULIN, "state": "ever", "lookback_days": 90}}
    st = f.state(f.med_start("2026-01-01T00:00:00Z"), f.med_stop("2026-02-15T12:00:00Z"))
    r, n = assert_flips_exactly_at(q, st, "2026-02-15T12:00:00Z")
    assert r.status == NOT_MET and n == T("2026-02-15T12:00:00Z") + 90 * DAY


def test_current_medication_is_not_time_sensitive(f):
    st = f.state(f.med_start("2026-01-01T00:00:00Z"))
    assert ev(INSULIN, st, "2026-03-01T00:00:00Z").next_change_at is None


def test_min_duration_becomes_true(f):
    q = {**INSULIN, "min_duration_days": 90}
    st = f.state(f.med_start("2026-01-01T06:00:00Z"))
    r, n = assert_flips_exactly_at(q, st, "2026-01-01T06:00:00Z")
    assert r.status == NOT_MET and n == T("2026-01-01T06:00:00Z") + 90 * DAY
    assert ev(q, st, n).next_change_at is None


def test_condition_min_duration_and_onset_window(f):
    t2d = {"type": "condition", "concept": "T2D", "codes": ["SNOMED:44054006"]}
    st = f.state(f.onset("2026-01-01T00:00:00Z"))
    r = ev({**t2d, "min_duration_days": 180}, st, "2026-02-01T00:00:00Z")
    assert r.status == NOT_MET and r.next_change_at == T("2026-01-01") + 180 * DAY
    r = ev({**t2d, "state": "onset", "lookback_days": 365}, st, "2026-02-01T00:00:00Z")
    assert r.status == MET and r.next_change_at == T("2026-01-01") + 365 * DAY
    r = ev({**t2d, "state": "ever", "lookback_days": 30}, st, "2026-02-01T00:00:00Z")
    assert r.status == MET and r.next_change_at is None  # still active, never leaves


def test_procedure_window(f):
    q = {"type": "procedure", "concept": "Dialysis", "codes": ["SNOMED:265764009"], "lookback_days": 7}
    st = f.state(f.proc("2026-01-01T10:00:00Z"), f.proc("2026-01-03T10:00:00Z"))
    r, n = assert_flips_exactly_at(q, st, "2026-01-04T00:00:00Z")
    assert r.status == MET and n == T("2026-01-03T10:00:00Z") + 7 * DAY


# ---------------------------------------------------------------- compounds and death

def test_and_with_unrelated_false_child_never_changes(f):
    st = f.state(birth_date="2008-07-20", sex="F")
    q = {"type": "and", "items": [{"type": "age", "min": 18}, {"type": "sex", "value": "M"}]}
    r = ev(q, st, "2026-01-01T00:00:00Z")
    assert r.status == NOT_MET and r.next_change_at is None  # the birthday does not matter


def test_compound_skips_non_flipping_candidates(f):
    # or(age>=18, HbA1c in range): HbA1c leaves window first, but age already holds -> no change until never
    st = f.state(f.obs("2026-01-01T00:00:00Z", 8.0), birth_date="2008-07-20")
    q = {"type": "or", "items": [{"type": "age", "max": 17}, A1C]}
    r = ev(q, st, "2026-01-01T00:00:00Z")
    # age<=17 holds until 2026-07-20; HbA1c holds until 2026-06-30: the OR flips when both are gone
    assert r.status == MET and r.next_change_at == T("2026-07-20")
    assert ev(q, st, r.next_change_at).status == UNKNOWN  # HbA1c now unknown, age false


def test_death_cuts_off_future_changes(f):
    st = f.state(f.death("2026-03-01T00:00:00Z"), birth_date="2008-07-20")
    r = ev({"type": "age", "min": 18}, st, "2026-01-01T00:00:00Z")
    assert r.status == NOT_MET and r.next_change_at is None
    st2 = f.state(f.death("2026-07-20T00:00:00Z"), birth_date="2008-07-20")
    r2 = ev({"type": "age", "min": 18}, st2, "2026-01-01T00:00:00Z")
    assert r2.next_change_at == T("2026-07-20")  # flips exactly at the moment of death


def test_step_cap_returns_conservative_time(f):
    # many same-valued results leaving one by one do not change "any not in range" ... until the last
    q = {**A1C, "select": "any", "lookback_days": 1000}
    evs = [f.obs(T("2020-01-01T00:00:00Z") + i * 60, 12.0) for i in range(MAX_TIMER_STEPS + 20)]
    st = f.state(*evs)
    r = ev(q, st, evs[-1]["ts"])
    assert r.status == NOT_MET
    # capped: an early (conservative) time, which is still before the true change
    assert r.next_change_at is not None
    assert ev(q, st, r.next_change_at).status == NOT_MET


# ---------------------------------------------------------------- brute force

def _random_expr(rnd, depth=0):
    atoms = [
        lambda: {"type": "age", "min": rnd.randint(30, 50)},
        lambda: {"type": "age", "max": rnd.randint(30, 50)},
        lambda: {"type": "lab", "concept": "L", "codes": ["LOINC:1"], "select": rnd.choice(["latest", "any", "min", "max"]),
                 "min": 5, "max": 8, "unit": "u", "lookback_days": rnd.choice([10, 30, 90])},
        lambda: {"type": "medication", "concept": "M", "codes": ["RXNORM:1"], "state": "ever",
                 "lookback_days": rnd.choice([10, 30])},
        lambda: {"type": "medication", "concept": "M", "codes": ["RXNORM:1"], "min_duration_days": rnd.choice([5, 20])},
        lambda: {"type": "condition", "concept": "C", "codes": ["SNOMED:1"], "state": "onset", "lookback_days": 40},
        lambda: {"type": "procedure", "concept": "P", "codes": ["SNOMED:2"], "lookback_days": 15},
    ]
    if depth < 2 and rnd.random() < 0.5:
        op = rnd.choice(["and", "or", "not"])
        if op == "not":
            return {"type": "not", "item": _random_expr(rnd, depth + 1)}
        items = [_random_expr(rnd, depth + 1) for _ in range(rnd.randint(2, 3))]
        # v1.1: opaque parts (never first, so every expression keeps a checkable atom)
        items = [items[0]] + [{"type": "opaque", "concept": "unchecked part", "why": rnd.choice(["data", "human", "text"])} if rnd.random() < 0.2 else x for x in items[1:]]
        return {"type": op, "items": items}
    return rnd.choice(atoms)()


def test_brute_force_next_change_is_exact(f):
    """Scan day by day: the first day the status differs must equal next_change_at (rounded to days)."""
    rnd = random.Random(20261124)
    start = T("2026-01-01T00:00:00Z")
    n_with_change = 0
    for trial in range(400):
        evs = []
        for _ in range(rnd.randint(2, 8)):
            ts = start - rnd.randint(0, 60) * DAY  # whole days so a daily scan is exact
            k = rnd.choice(["obs", "start", "stop", "onset", "proc"])
            if k == "obs":
                evs.append(f.obs(ts, rnd.choice([4, 6, 9]), unit="u", code="1"))
            elif k == "start":
                evs.append(f.med_start(ts, code="1"))
            elif k == "stop":
                evs.append(f.med_stop(ts, code="1"))
            elif k == "onset":
                evs.append(f.onset(ts, code="1"))
            else:
                evs.append(f.proc(ts, code="2"))
        st = f.state(*evs, birth_date=f"19{rnd.randint(76, 96)}-0{rnd.randint(1, 9)}-{rnd.randint(10, 28)}")
        expr = parse_expr(_random_expr(rnd))
        r = evaluate(expr, st, start)
        first_change = None
        for d in range(1, 3 * 366):
            t = start + d * DAY
            if evaluate(expr, st, t).status != r.status:
                first_change = t
                break
        if r.next_change_at is None:
            assert first_change is None, (trial, expr)
        else:
            # the true change happens on a day boundary here, so the daily scan finds it exactly
            if first_change is not None:
                assert r.next_change_at == first_change, (trial, expr)
                n_with_change += 1
            else:
                assert r.next_change_at > start + 3 * 366 * DAY - DAY, (trial, expr)
    assert n_with_change >= 60, n_with_change
