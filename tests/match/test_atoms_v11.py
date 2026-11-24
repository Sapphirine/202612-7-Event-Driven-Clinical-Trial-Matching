"""v1.1 atom features: exclusive bounds, counts, first_before_days, encounters,
if_missing, ages in months, race / ethnicity, the human status; with exact
next_change_at for each time-sensitive case (unit cases and a brute-force day scan)."""

from __future__ import annotations

import random

import pytest

from ctm.match import MET, NOT_MET, OPEN_WORLD, UNKNOWN, evaluate, evaluate_criterion, trial_status
from ctm.rules import parse_criterion, parse_expr
from ctm.state import DAY, PatientState, to_epoch

T = to_epoch
NOW = "2026-06-01T00:00:00Z"


def ev(expr, st, at=NOW, policy=None):
    kw = {"policy": policy} if policy else {}
    return evaluate(parse_expr(expr), st, at, **kw)


def flips_at(expr, st, at):
    r = ev(expr, st, at)
    n = r.next_change_at
    assert n is not None and n > T(at)
    assert ev(expr, st, n - 1).status == r.status
    assert ev(expr, st, n).status != r.status
    return r, n


# ---------------------------------------------------------------- exclusive bounds

EGFR = {"type": "lab", "concept": "eGFR", "codes": ["LOINC:33914-3"], "unit": "mL/min"}


@pytest.mark.parametrize("value,lo_x,hi_x,want", [
    (15.0, False, False, MET), (15.0, True, False, NOT_MET), (15.1, True, False, MET),
    (60.0, False, False, MET), (60.0, False, True, NOT_MET), (59.9, False, True, MET),
    (14.9, True, True, NOT_MET), (60.1, False, False, NOT_MET),
])
def test_lab_exclusive_bounds(f, value, lo_x, hi_x, want):
    st = f.state(f.obs("2026-05-01T00:00:00Z", value, unit="mL/min", code="33914-3"))
    q = {**EGFR, "min": 15, "max": 60, "min_exclusive": lo_x, "max_exclusive": hi_x}
    assert ev(q, st).status == want


def test_exclusive_bounds_with_min_max_select_and_units(f):
    o = lambda ts, v, u="mL/min": f.obs(ts, v, unit=u, code="33914-3")
    st = f.state(o("2026-04-01T00:00:00Z", 30), o("2026-05-01T00:00:00Z", 45))
    q = {**EGFR, "select": "min", "min": 30, "min_exclusive": True, "lookback_days": 90}
    assert ev(q, st).status == NOT_MET  # the minimum, 30, is not > 30
    r, n = flips_at(q, st, NOW)  # once the 30 leaves the window, the minimum is 45
    assert n == T("2026-04-01") + 90 * DAY and ev(q, st, n).status == MET
    st.apply(o("2026-05-02T00:00:00Z", 50, u="mg/dL"))
    assert ev(q, st).status == UNKNOWN  # unit check comes before the bound


# ---------------------------------------------------------------- procedures / encounters

DIALYSIS = {"type": "procedure", "concept": "Dialysis", "codes": ["SNOMED:265764009"]}


def test_maintenance_dialysis_first_before_days(f):
    q = {**DIALYSIS, "lookback_days": 30, "first_before_days": 90}
    sessions = [f.proc(T("2026-03-01T08:00:00Z") + i * 2 * DAY) for i in range(60)]
    st = f.state(*sessions)
    r = ev(q, st, "2026-04-15T00:00:00Z")
    assert r.status == NOT_MET and "first record" in r.evidence[0]["reason"]
    r, n = flips_at(q, st, "2026-04-15T00:00:00Z")
    assert n == T("2026-03-01T08:00:00Z") + 90 * DAY
    # sessions stop: 30 days after the last one the window is empty
    last = sessions[-1]["ts"]
    r = ev(q, st, last + DAY)
    assert r.status == MET and r.next_change_at == last + 30 * DAY
    assert ev(q, st, last + 30 * DAY).status == NOT_MET  # closed world: no session in the window


def test_min_count_drops_when_a_record_leaves(f):
    q = {**DIALYSIS, "lookback_days": 10, "min_count": 3}
    st = f.state(*(f.proc(f"2026-05-{d:02d}T00:00:00Z") for d in (20, 22, 25, 29)))
    r = ev(q, st, "2026-05-29T12:00:00Z")
    assert r.status == MET and r.evidence[0]["count"] == 4
    # 05-20 leaves at 05-30 (count 3, still met); 05-22 leaves at 06-01 (count 2, not met)
    r, n = flips_at(q, st, "2026-05-29T12:00:00Z")
    assert n == T("2026-06-01")
    r2 = ev(q, st, n)
    assert r2.status == NOT_MET and "2 in the window" in r2.evidence[0]["reason"]


def test_min_count_rises_with_future_records(f):
    q = {**DIALYSIS, "lookback_days": 10, "min_count": 2}
    st = f.state(f.proc("2026-05-30T00:00:00Z"), f.proc("2026-06-03T00:00:00Z"))
    r = ev(q, st)
    assert r.status == NOT_MET and r.next_change_at == T("2026-06-03")


ADMIT = {"type": "encounter", "concept": "Hospital admission", "codes": ["SNOMED:32485007"]}


def test_encounter_atom(f):
    adm = lambda ts: f.enc(ts, code="32485007")
    st = f.state(adm("2025-08-01T00:00:00Z"), adm("2026-02-01T00:00:00Z"), f.enc("2026-03-01T00:00:00Z"))
    assert ev(ADMIT, st).status == MET
    q = {**ADMIT, "lookback_days": 365, "min_count": 2}
    r, n = flips_at(q, st, NOW)
    assert r.status == MET and n == T("2025-08-01") + 365 * DAY
    assert ev({**ADMIT, "lookback_days": 30}, st).status == NOT_MET
    assert ev({**ADMIT, "lookback_days": 30}, st, policy=OPEN_WORLD).status == UNKNOWN
    assert ev(ADMIT, f.state()).status == NOT_MET
    e = ev(ADMIT, st).evidence[0]
    assert e["atom"] == "encounter" and e["code"] == "enc:SNOMED:32485007"
    assert parse_criterion({"criterion_id": "NCT00000001:exc:1", "text": "t", "status": "rule",
                            "expr": ADMIT}).depends_on == ("enc:SNOMED:32485007",)


# ---------------------------------------------------------------- periods

COPD_EX = {"type": "condition", "concept": "COPD exacerbation", "codes": ["SNOMED:195951007"],
           "state": "onset", "lookback_days": 365}


def test_condition_onset_count(f):
    ex = lambda s, e: [f.onset(s, code="195951007"), f.resolved(e, code="195951007")]
    st = f.state(*ex("2025-09-01T00:00:00Z", "2025-09-10T00:00:00Z"),
                 *ex("2026-01-05T00:00:00Z", "2026-01-15T00:00:00Z"))
    assert ev({**COPD_EX, "min_count": 2}, st).status == MET
    assert ev({**COPD_EX, "min_count": 3}, st).status == NOT_MET
    r, n = flips_at({**COPD_EX, "min_count": 2}, st, NOW)
    assert n == T("2025-09-01") + 365 * DAY
    st.apply(f.onset("2026-07-01T00:00:00Z", code="195951007"))
    r = ev({**COPD_EX, "min_count": 3}, st)
    assert r.next_change_at == T("2026-07-01")


def test_medication_started_count(f):
    q = {"type": "medication", "concept": "Prednisone", "codes": ["RXNORM:312617"], "state": "started",
         "lookback_days": 365, "min_count": 2}
    course = lambda s, e: [f.med_start(s, code="312617"), f.med_stop(e, code="312617")]
    st = f.state(*course("2026-01-01T00:00:00Z", "2026-01-08T00:00:00Z"))
    assert ev(q, st).status == NOT_MET
    st2 = f.state(*course("2026-01-01T00:00:00Z", "2026-01-08T00:00:00Z"),
                  *course("2026-03-01T00:00:00Z", "2026-03-08T00:00:00Z"))
    assert ev(q, st2).status == MET


T2D = {"type": "condition", "concept": "T2D", "codes": ["SNOMED:44054006", "SNOMED:90781000119102"]}


def test_condition_first_before_days(f):
    q = {**T2D, "first_before_days": 365}
    st = f.state(f.onset("2025-09-01T00:00:00Z", code="90781000119102"))
    r, n = flips_at(q, st, NOW)
    assert r.status == NOT_MET and n == T("2025-09-01") + 365 * DAY
    # the earliest record counts even if the codes changed in between (not continuous duration)
    st2 = f.state(f.onset("2024-01-01T00:00:00Z"), f.resolved("2024-02-01T00:00:00Z"),
                  f.onset("2026-05-01T00:00:00Z", code="90781000119102"))
    assert ev(q, st2).status == MET
    assert ev({**T2D, "min_duration_days": 365}, st2).status == NOT_MET
    # unknown start: known old enough if it stopped long ago, else unknown
    old = f.state(f.resolved("2024-01-01T00:00:00Z"), f.onset("2026-05-01T00:00:00Z"))
    assert ev({**q, "state": "ever"}, old).status == MET
    # unknown start that runs on (an unmatched stop touching a new open period): never known
    running = f.state(f.resolved("2026-03-01T00:00:00Z"), f.onset("2026-03-01T00:00:00Z", code="90781000119102"))
    r = ev({**q, "state": "active"}, running)
    assert r.status == UNKNOWN and r.next_change_at is None
    recent = f.state(f.resolved("2026-03-01T00:00:00Z"), f.onset("2026-05-01T00:00:00Z"))
    r = ev({**q, "state": "ever"}, recent)
    assert r.status == UNKNOWN and r.next_change_at == T("2026-03-01") + 365 * DAY


def test_medication_first_before_days(f):
    q = {"type": "medication", "concept": "Metformin", "codes": ["RXNORM:860975"], "first_before_days": 90}
    st = f.state(f.med_start("2026-04-01T00:00:00Z", code="860975"))
    r, n = flips_at(q, st, NOW)
    assert n == T("2026-04-01") + 90 * DAY


# ---------------------------------------------------------------- lab counts and if_missing

A1C = {"type": "lab", "concept": "HbA1c", "codes": ["LOINC:4548-4"], "unit": "%"}


def test_lab_min_count(f):
    q = {**A1C, "select": "any", "min": 7, "lookback_days": 365, "min_count": 2}
    st = f.state(f.obs("2025-07-01T00:00:00Z", 7.5), f.obs("2025-12-01T00:00:00Z", 6.5),
                 f.obs("2026-03-01T00:00:00Z", 8.0))
    r, n = flips_at(q, st, NOW)
    assert r.status == MET and n == T("2025-07-01") + 365 * DAY
    st.apply(f.obs("2026-04-01T00:00:00Z", 60, unit="mmol/mol"))
    assert ev(q, st, n).status == UNKNOWN  # one passing + one unusable could still make 2
    presence = {"type": "lab", "concept": "HbA1c measured", "codes": ["LOINC:4548-4"], "lookback_days": 365,
                "min_count": 4}
    assert ev(presence, st).status == MET
    assert ev({**presence, "min_count": 5}, st).status == NOT_MET


def test_if_missing_override(f):
    hiv = {"type": "or", "items": [
        {"type": "condition", "concept": "HIV", "codes": ["SNOMED:86406008"], "state": "ever"},
        {"type": "lab", "concept": "HIV test", "codes": ["LOINC:7917-8"], "text_in": ["Positive"]}]}
    assert ev(hiv, f.state()).status == UNKNOWN  # the v1 problem
    hiv["items"][1]["if_missing"] = "not_met"
    assert ev(hiv, f.state()).status == NOT_MET
    st = f.state(f.obs("2026-05-01T00:00:00Z", None, unit=None, code="7917-8", text="positive"))
    assert ev(hiv, st).status == MET
    cond = {"type": "condition", "concept": "x", "codes": ["SNOMED:1"], "if_missing": "unknown"}
    assert ev(cond, f.state()).status == UNKNOWN
    proc = {**DIALYSIS, "if_missing": "unknown"}
    assert ev(proc, f.state()).status == UNKNOWN
    assert ev({**ADMIT, "if_missing": "unknown"}, f.state()).status == UNKNOWN
    # if_missing only applies to "no record", never to a record that fails
    st2 = f.state(f.onset("2020-01-01T00:00:00Z", code="1"), f.resolved("2021-01-01T00:00:00Z", code="1"))
    assert ev(cond, st2).status == NOT_MET


# ---------------------------------------------------------------- demographics

def test_age_in_months(f):
    st = f.state(birth_date="2025-01-31")
    q = {"type": "age", "min": 6, "max": 23, "unit": "months"}
    r = ev(q, st, "2025-07-30T00:00:00Z")
    assert r.status == NOT_MET and r.next_change_at == T("2025-07-31")
    r = ev(q, st, "2025-07-31T00:00:00Z")
    assert r.status == MET and r.evidence[0]["value"] == 6 and r.evidence[0]["unit"] == "months"
    assert r.next_change_at == T("2027-01-31")  # 24 months old: no longer "max 23"
    # born Jan 31: 1 month old on Mar 1 (Feb 31 does not exist)
    assert ev({"type": "age", "min": 1, "unit": "months"}, st, "2025-02-28T23:59:59Z").status == NOT_MET
    assert ev({"type": "age", "min": 1, "unit": "months"}, st, "2025-03-01T00:00:00Z").status == MET


def test_race_ethnicity(f):
    st = f.state(race="black", ethnicity="nonhispanic")
    assert ev({"type": "race", "values": ["black", "asian"]}, st).status == MET
    assert ev({"type": "race", "values": ["white"]}, st).status == NOT_MET
    assert ev({"type": "ethnicity", "values": ["hispanic"]}, st).status == NOT_MET
    unknown = PatientState({"patient_id": "p1"})
    assert ev({"type": "race", "values": ["white"]}, unknown).status == UNKNOWN
    assert ev({"type": "ethnicity", "values": ["hispanic"]}, unknown).status == UNKNOWN


def test_human_status_is_to_confirm(f):
    h = parse_criterion({"criterion_id": "NCT00000001:inc:2", "text": "Willing to comply", "status": "human"})
    u = parse_criterion({"criterion_id": "NCT00000001:exc:3", "text": "ECOG", "status": "unobservable"})
    inc = parse_criterion({"criterion_id": "NCT00000001:inc:1", "text": "t", "status": "rule",
                           "expr": {"type": "sex", "value": "F"}})
    calls = []
    r = evaluate_criterion(h, f.state(), NOW, judge=lambda *a: calls.append(a) or MET)
    assert r.status == UNKNOWN and calls == []  # never judged
    ts = trial_status([(inc, MET), (h, r.status), (u, UNKNOWN)])
    assert (ts.status, ts.pending, ts.to_confirm, ts.blocking) == ("possible", 2, 2, 2)
    assert ts.to_dict()["to_confirm"] == 2


# ---------------------------------------------------------------- brute force

def _rand_v11_expr(rnd):
    return rnd.choice([
        lambda: {"type": "procedure", "concept": "P", "codes": ["SNOMED:2"],
                 "lookback_days": rnd.choice([5, 20]), "min_count": rnd.choice([1, 2, 3]),
                 **({"first_before_days": rnd.choice([10, 40])} if rnd.random() < 0.5 else {})},
        lambda: {"type": "encounter", "concept": "E", "codes": ["SNOMED:3"],
                 "lookback_days": rnd.choice([5, 20]), "min_count": rnd.choice([1, 2])},
        lambda: {"type": "procedure", "concept": "P", "codes": ["SNOMED:2"], "first_before_days": rnd.choice([10, 40])},
        lambda: {"type": "condition", "concept": "C", "codes": ["SNOMED:1"], "state": "onset",
                 "lookback_days": rnd.choice([15, 40]), "min_count": rnd.choice([1, 2])},
        lambda: {"type": "condition", "concept": "C", "codes": ["SNOMED:1"], "state": rnd.choice(["active", "ever"]),
                 "first_before_days": rnd.choice([10, 40])},
        lambda: {"type": "medication", "concept": "M", "codes": ["RXNORM:1"], "state": "started",
                 "lookback_days": 30, "min_count": 2},
        lambda: {"type": "lab", "concept": "L", "codes": ["LOINC:1"], "select": "any", "min": 5,
                 "min_exclusive": rnd.random() < 0.5, "unit": "u", "lookback_days": rnd.choice([10, 30]),
                 "min_count": rnd.choice([1, 2])},
        lambda: {"type": "lab", "concept": "L", "codes": ["LOINC:1"], "select": rnd.choice(["min", "max"]),
                 "max": 6, "max_exclusive": True, "unit": "u", "lookback_days": 20},
        lambda: {"type": "age", "min": rnd.randint(100, 200), "unit": "months"},
        lambda: {"type": "age", "max": rnd.randint(100, 200), "unit": "months"},
    ])()


def test_brute_force_next_change_v11(f):
    rnd = random.Random(1124)
    start = T("2026-01-01T00:00:00Z")
    n_change = 0
    for trial in range(400):
        evs = []
        for _ in range(rnd.randint(2, 10)):
            ts = start - rnd.randint(0, 50) * DAY
            k = rnd.choice(["obs", "start", "stop", "onset", "resolved", "proc", "enc"])
            if k == "obs":
                evs.append(f.obs(ts, rnd.choice([4, 5, 6, 9]), unit="u", code="1"))
            elif k == "start":
                evs.append(f.med_start(ts, code="1"))
            elif k == "stop":
                evs.append(f.med_stop(ts, code="1"))
            elif k == "onset":
                evs.append(f.onset(ts, code="1"))
            elif k == "resolved":
                evs.append(f.resolved(ts, code="1"))
            elif k == "proc":
                evs.append(f.proc(ts, code="2"))
            else:
                evs.append(f.enc(ts, code="3"))
        st = f.state(*evs, birth_date=f"20{rnd.randint(10, 15)}-{rnd.randint(1, 12):02d}-{rnd.choice([1, 15, 28]):02d}")
        expr = parse_expr(_rand_v11_expr(rnd))
        r = evaluate(expr, st, start)
        first = None
        for d in range(1, 400):
            if evaluate(expr, st, start + d * DAY).status != r.status:
                first = start + d * DAY
                break
        if r.next_change_at is None:
            assert first is None, (trial, expr)
        elif first is not None:
            assert r.next_change_at == first, (trial, expr, r)
            n_change += 1
        else:
            assert r.next_change_at >= start + 399 * DAY, (trial, expr)
    assert n_change >= 40, n_change
