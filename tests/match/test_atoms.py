"""Every atom: met / not_met / unknown, missing-data policy, units, evidence."""

from __future__ import annotations

import pytest

from ctm.match import CLOSED_WORLD, MET, NOT_MET, OPEN_WORLD, UNKNOWN, Policy, evaluate
from ctm.rules import parse_expr
from ctm.state import PatientState, to_epoch

T = to_epoch
NOW = "2026-06-01T00:00:00Z"


def ev(expr, st, at=NOW, policy=None):
    kw = {"policy": policy} if policy else {}
    return evaluate(parse_expr(expr), st, at, **kw)


# ---------------------------------------------------------------- age / sex

@pytest.mark.parametrize("expr,status", [
    ({"type": "age", "min": 18}, MET),
    ({"type": "age", "min": 66}, MET),
    ({"type": "age", "min": 67}, NOT_MET),
    ({"type": "age", "max": 66}, MET),
    ({"type": "age", "max": 65}, NOT_MET),
    ({"type": "age", "min": 66, "max": 66}, MET),
    ({"type": "age", "min": 18, "max": 64}, NOT_MET),
])
def test_age(f, expr, status):
    st = f.state(birth_date="1960-05-01")  # 66 on NOW
    r = ev(expr, st)
    assert r.status == status
    assert r.evidence[0]["value"] == 66


def test_age_unknown_birth(f):
    st = PatientState({"patient_id": "p1"})
    r = ev({"type": "age", "min": 18}, st)
    assert r.status == UNKNOWN and r.next_change_at is None
    assert "birth" in r.evidence[0]["reason"]


def test_sex(f):
    assert ev({"type": "sex", "value": "F"}, f.state(sex="F")).status == MET
    assert ev({"type": "sex", "value": "M"}, f.state(sex="F")).status == NOT_MET
    assert ev({"type": "sex", "value": "M"}, PatientState({"patient_id": "p1"})).status == UNKNOWN


# ---------------------------------------------------------------- condition

T2D = {"type": "condition", "concept": "T2D", "codes": ["SNOMED:44054006", "SNOMED:90781000119102"]}


def test_condition_active(f):
    assert ev(T2D, f.state(f.onset("2020-01-01T00:00:00Z"))).status == MET
    r = ev(T2D, f.state(f.onset("2020-01-01T00:00:00Z"), f.resolved("2021-01-01T00:00:00Z")))
    assert r.status == NOT_MET and r.evidence[0]["reason"] == "ended"
    assert ev(T2D, f.state()).status == NOT_MET  # closed world
    assert ev(T2D, f.state(), policy=OPEN_WORLD).status == UNKNOWN
    # resolved condition is known not active even in open world
    st = f.state(f.onset("2020-01-01T00:00:00Z"), f.resolved("2021-01-01T00:00:00Z"))
    assert ev(T2D, st, policy=OPEN_WORLD).status == NOT_MET
    # onset in the future relative to evaluation time does not count
    assert ev(T2D, f.state(f.onset("2027-01-01T00:00:00Z"))).status == NOT_MET


def test_condition_code_set_and_evidence(f):
    st = f.state(f.onset("2020-01-01T00:00:00Z", code="90781000119102", display="Microalbuminuria due to T2D"))
    r = ev(T2D, st)
    assert r.status == MET
    e = r.evidence[0]
    assert e["code"] == "cond:SNOMED:90781000119102" and e["display"] == "Microalbuminuria due to T2D"
    assert e["ts"] == T("2020-01-01") and e["concept"] == "T2D" and e["event_id"]
    assert r.to_dict()["evidence"][0]["ts"] == "2020-01-01T00:00:00Z"


def test_condition_ever_and_lookback(f):
    st = f.state(f.onset("2025-01-01T00:00:00Z"), f.resolved("2025-03-01T00:00:00Z"))
    assert ev({**T2D, "state": "ever"}, st).status == MET
    assert ev({**T2D, "state": "ever", "lookback_days": 100}, st).status == NOT_MET  # ended > 100 days ago
    assert ev({**T2D, "state": "ever", "lookback_days": 100}, st, policy=OPEN_WORLD).status == UNKNOWN
    assert ev({**T2D, "state": "ever", "lookback_days": 100}, st, at="2025-06-08T23:59:59Z").status == MET
    assert ev({**T2D, "state": "ever", "lookback_days": 100}, st, at="2025-06-09T00:00:00Z").status == NOT_MET


def test_condition_onset(f):
    st = f.state(f.onset("2026-03-01T00:00:00Z"))
    assert ev({**T2D, "state": "onset", "lookback_days": 365}, st).status == MET
    assert ev({**T2D, "state": "onset", "lookback_days": 30}, st).status == NOT_MET
    # unknown-start periods never count as a recent onset
    st2 = f.state(f.resolved("2026-05-01T00:00:00Z"))
    assert ev({**T2D, "state": "onset", "lookback_days": 365}, st2).status == NOT_MET
    assert ev({**T2D, "state": "ever"}, st2).status == MET


def test_condition_min_duration(f):
    st = f.state(f.onset("2026-01-01T00:00:00Z"))
    assert ev({**T2D, "min_duration_days": 90}, st).status == MET
    r = ev({**T2D, "min_duration_days": 180}, st)
    assert r.status == NOT_MET and "needs 180" in r.evidence[0]["reason"]
    # duration is measured over the union of the code set's periods
    st2 = f.state(f.onset("2025-01-01T00:00:00Z"), f.resolved("2026-02-01T00:00:00Z"),
                  f.onset("2026-02-01T00:00:00Z", code="90781000119102"))
    assert ev({**T2D, "min_duration_days": 365}, st2).status == MET
    # start not recorded -> unknown
    st3 = f.state(f.resolved("2027-01-01T00:00:00Z"))
    assert ev({**T2D, "min_duration_days": 30}, st3).status == UNKNOWN


# ---------------------------------------------------------------- medication

INSULIN = {"type": "medication", "concept": "Insulin", "codes": ["RXNORM:106892", "RXNORM:311034"]}


def test_medication_states(f):
    on = f.state(f.med_start("2026-01-01T00:00:00Z"))
    off = f.state(f.med_start("2025-01-01T00:00:00Z"), f.med_stop("2026-04-01T00:00:00Z"))
    assert ev(INSULIN, on).status == MET
    assert ev(INSULIN, off).status == NOT_MET
    assert ev(INSULIN, f.state()).status == NOT_MET
    assert ev(INSULIN, f.state(), policy=OPEN_WORLD).status == UNKNOWN
    assert ev({**INSULIN, "state": "ever"}, off).status == MET
    assert ev({**INSULIN, "state": "ever", "lookback_days": 90}, off).status == MET
    assert ev({**INSULIN, "state": "ever", "lookback_days": 30}, off).status == NOT_MET
    assert ev({**INSULIN, "state": "started", "lookback_days": 180}, on).status == MET
    assert ev({**INSULIN, "state": "started", "lookback_days": 100}, on).status == NOT_MET
    assert ev({**INSULIN, "min_duration_days": 150}, on).status == MET
    assert ev({**INSULIN, "min_duration_days": 160}, on).status == NOT_MET


def test_medication_stop_is_exclusive_and_zero_length_counts_as_ever(f):
    st = f.state(f.med_start("2026-01-01T00:00:00Z"), f.med_stop("2026-06-01T00:00:00Z"))
    assert ev(INSULIN, st, at="2026-05-31T23:59:59Z").status == MET
    assert ev(INSULIN, st, at=NOW).status == NOT_MET
    z = f.state(f.med_start("2026-05-01T00:00:00Z"), f.med_stop("2026-05-01T00:00:00Z"))
    assert ev(INSULIN, z).status == NOT_MET
    assert ev({**INSULIN, "state": "ever", "lookback_days": 60}, z).status == MET


# ---------------------------------------------------------------- procedure

DIALYSIS = {"type": "procedure", "concept": "Dialysis", "codes": ["SNOMED:265764009"]}


def test_procedure(f):
    st = f.state(f.proc("2026-01-15T00:00:00Z"))
    assert ev(DIALYSIS, st).status == MET
    assert ev({**DIALYSIS, "lookback_days": 200}, st).status == MET
    assert ev({**DIALYSIS, "lookback_days": 30}, st).status == NOT_MET
    assert ev({**DIALYSIS, "lookback_days": 30}, st, policy=OPEN_WORLD).status == UNKNOWN
    assert ev(DIALYSIS, f.state()).status == NOT_MET
    assert ev(DIALYSIS, f.state(f.proc("2027-01-01T00:00:00Z"))).status == NOT_MET
    r = ev(DIALYSIS, st)
    assert r.evidence[0]["event_id"] == st.points["proc:SNOMED:265764009"][0][1]


# ---------------------------------------------------------------- lab

A1C = {"type": "lab", "concept": "HbA1c", "codes": ["LOINC:4548-4"], "min": 7, "max": 10, "unit": "%",
       "lookback_days": 180}


def test_lab_latest(f):
    st = f.state(f.obs("2026-01-10T00:00:00Z", 6.8), f.obs("2026-03-10T00:00:00Z", 8.2))
    r = ev(A1C, st)
    assert r.status == MET and r.evidence[0]["value"] == 8.2 and r.evidence[0]["unit"] == "%"
    st.apply(f.obs("2026-05-10T00:00:00Z", 10.5))
    assert ev(A1C, st).status == NOT_MET
    st.apply(f.obs("2026-05-11T00:00:00Z", 10.0))  # bounds inclusive
    assert ev(A1C, st).status == MET
    st.apply(f.obs("2026-05-12T00:00:00Z", 7.0))
    assert ev(A1C, st).status == MET


def test_lab_missing_policy(f):
    assert ev(A1C, f.state()).status == UNKNOWN
    assert ev(A1C, f.state(), policy=CLOSED_WORLD).status == NOT_MET
    old = f.state(f.obs("2025-01-01T00:00:00Z", 8.0))
    r = ev(A1C, old)
    assert r.status == UNKNOWN and "180 days" in r.evidence[0]["reason"]
    no_window = {k: v for k, v in A1C.items() if k != "lookback_days"}
    assert ev(no_window, old).status == MET
    custom = Policy(absent_record=UNKNOWN, absent_lab=NOT_MET)
    assert ev(A1C, f.state(), policy=custom).status == NOT_MET


def test_lab_presence(f):
    has = {"type": "lab", "concept": "HbA1c measured", "codes": ["LOINC:4548-4"], "lookback_days": 90}
    assert ev(has, f.state(f.obs("2026-05-01T00:00:00Z", 6.0))).status == MET
    assert ev(has, f.state()).status == NOT_MET  # presence follows absent_record
    assert ev(has, f.state(), policy=OPEN_WORLD).status == UNKNOWN
    # a text-only result still counts as "has a result"
    assert ev(has, f.state(f.obs("2026-05-01T00:00:00Z", None, unit=None, text="pending"))).status == MET


def test_lab_unit_mismatch(f):
    st = f.state(f.obs("2026-05-01T00:00:00Z", 53.0, unit="mmol/mol"))
    r = ev(A1C, st)
    assert r.status == UNKNOWN and "unit mismatch" in r.evidence[0]["reason"]
    st2 = f.state(f.obs("2026-05-01T00:00:00Z", 8.0, unit=None))
    assert ev(A1C, st2).status == UNKNOWN
    # comparison is trimmed and case-insensitive; a list accepts equivalent spellings
    egfr = {"type": "lab", "concept": "eGFR", "codes": ["LOINC:33914-3"], "min": 30,
            "unit": ["mL/min/{1.73_m2}", "mL/min"]}
    for u in ("mL/min/{1.73_m2}", "ML/MIN", " mL/min "):
        assert ev(egfr, f.state(f.obs("2026-05-01T00:00:00Z", 45, unit=u, code="33914-3"))).status == MET


def test_lab_non_numeric(f):
    st = f.state(f.obs("2026-05-01T00:00:00Z", None, unit=None, text="high"))
    r = ev(A1C, st)
    assert r.status == UNKNOWN and "not numeric" in r.evidence[0]["reason"]


def test_lab_text_match(f):
    smoke = {"type": "lab", "concept": "Smoker", "codes": ["LOINC:72166-2"],
             "text_in": ["Smokes tobacco daily (finding)", "Current every day smoker"]}
    s = lambda txt: f.obs("2026-05-01T00:00:00Z", None, unit=None, code="72166-2", text=txt)
    assert ev(smoke, f.state(s("smokes tobacco daily (finding) "))).status == MET
    assert ev(smoke, f.state(s("Never smoked tobacco (finding)"))).status == NOT_MET
    assert ev(smoke, f.state(f.obs("2026-05-01T00:00:00Z", 1.0, code="72166-2"))).status == UNKNOWN


def test_lab_select_any(f):
    anyq = {**A1C, "select": "any"}
    st = f.state(f.obs("2026-02-01T00:00:00Z", 8.0), f.obs("2026-05-01T00:00:00Z", 11.0))
    r = ev(anyq, st)
    assert r.status == MET and r.evidence[0]["value"] == 8.0
    st2 = f.state(f.obs("2026-02-01T00:00:00Z", 6.0), f.obs("2026-05-01T00:00:00Z", 11.0))
    assert ev(anyq, st2).status == NOT_MET
    st3 = f.state(f.obs("2026-02-01T00:00:00Z", 6.0), f.obs("2026-05-01T00:00:00Z", 60, unit="mmol/mol"))
    assert ev(anyq, st3).status == UNKNOWN
    st3.apply(f.obs("2026-05-02T00:00:00Z", 9.0))
    assert ev(anyq, st3).status == MET


def test_lab_select_min_max(f):
    egfr = {"type": "lab", "concept": "eGFR", "codes": ["LOINC:33914-3"], "select": "min", "min": 30,
            "unit": "mL/min", "lookback_days": 365}
    o = lambda ts, v, unit="mL/min": f.obs(ts, v, unit=unit, code="33914-3")
    st = f.state(o("2025-09-01T00:00:00Z", 45), o("2026-01-01T00:00:00Z", 28), o("2026-05-01T00:00:00Z", 60))
    r = ev(egfr, st)
    assert r.status == NOT_MET and r.evidence[0]["value"] == 28
    assert ev({**egfr, "select": "max", "min": 59}, st).status == MET
    assert ev({**egfr, "select": "max", "min": 61}, st).status == NOT_MET
    st.apply(o("2026-05-02T00:00:00Z", 70, unit="mg/dL"))
    assert ev({**egfr, "select": "max", "min": 59}, st).status == UNKNOWN
    st.apply(o("2026-05-03T00:00:00Z", None))
    assert ev(egfr, st).status == UNKNOWN


def test_lab_code_set_merges_by_time(f):
    q = {"type": "lab", "concept": "x", "codes": ["LOINC:1", "LOINC:2"], "min": 5, "unit": "u"}
    st = f.state(f.obs("2026-01-01T00:00:00Z", 9, unit="u", code="1"),
                 f.obs("2026-02-01T00:00:00Z", 1, unit="u", code="2"),
                 f.obs("2026-03-01T00:00:00Z", 6, unit="u", code="1"))
    r = ev(q, st)
    assert r.status == MET and r.evidence[0]["code"] == "lab:LOINC:1" and r.evidence[0]["value"] == 6


def test_same_timestamp_results_are_deterministic(f):
    # two results at the same instant: the tie is broken by event_id, regardless of arrival order
    a = f.obs("2026-05-01T00:00:00Z", 6.0, event_id="b-low")
    b = f.obs("2026-05-01T00:00:00Z", 8.0, event_id="a-high")
    s1 = f.state(a, b)
    s2 = f.state(b, a)
    assert ev(A1C, s1).status == ev(A1C, s2).status == NOT_MET  # latest = max(ts, event_id) = "b-low"


def test_result_dict_roundtrip(f):
    from ctm.match import Result

    st = f.state(f.obs("2026-03-10T00:00:00Z", 8.2))
    r = ev(A1C, st)
    assert r.next_change_at is not None
    d = r.to_dict()
    assert isinstance(d["next_change_at"], str)
    assert Result.from_dict(d) == r


def test_policy_validation():
    with pytest.raises(ValueError):
        Policy(absent_record="met")


# ---------------------------------------------------------------- death

def test_dead_patient_frozen_at_death(f):
    st = f.state(f.med_start("2026-01-01T00:00:00Z"), f.death("2026-03-01T00:00:00Z"),
                 f.med_stop("2026-04-01T00:00:00Z"), birth_date="1960-03-15")
    r = ev(INSULIN, st, at="2030-01-01T00:00:00Z")
    assert r.status == MET and r.next_change_at is None  # on insulin when they died
    assert r.evidence[0]["atom"] == "death"
    age = ev({"type": "age", "max": 65}, st, at="2030-01-01T00:00:00Z")
    assert age.status == MET and age.next_change_at is None  # 65 at death
    alive = ev({"type": "age", "max": 65}, st, at="2026-02-01T00:00:00Z")
    assert alive.status == MET and alive.next_change_at is None  # turns 66 only after death
