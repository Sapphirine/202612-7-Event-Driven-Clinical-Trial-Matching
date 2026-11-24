"""PatientState: what is stored, quirks of real data, serialisation."""

from __future__ import annotations

import itertools
import json
import random

import pytest

from ctm.state import OPEN_END, UNKNOWN_START, PatientState, merge_periods, to_epoch

T = to_epoch
COND = "cond:SNOMED:44054006"
MED = "med:RXNORM:106892"
LAB = "lab:LOINC:4548-4"


def test_record_fields(f):
    st = PatientState(f.patient(sex="m", birth_date="1950-01-02T00:00:00Z", death_date="2020-01-01"))
    assert st.sex == "M" and str(st.birth_date) == "1950-01-02"
    assert st.record["death_date"] == "2020-01-01"
    assert st.death is None  # record death_date alone does not kill
    assert PatientState({"patient_id": "x", "sex": "U"}).sex is None
    with pytest.raises(ValueError):
        PatientState({"sex": "F"})


def test_each_kind_is_stored(f):
    st = f.state(
        f.onset("2020-01-01T10:00:00Z"),
        f.med_start("2020-02-01T10:00:00Z"),
        f.obs("2020-03-01T10:00:00Z", 7.5),
        f.obs("2020-03-02T10:00:00Z", None, unit=None, code="72166-2", text="Never smoked"),
        f.proc("2020-04-01T10:00:00Z"),
        f.enc("2020-05-01T10:00:00Z"),
        f.death("2021-01-01T00:00:00Z"),
    )
    assert st.periods(COND) == [(T("2020-01-01T10:00:00Z"), OPEN_END, "e00001", None)]
    assert st.periods(MED)[0][0] == T("2020-02-01T10:00:00Z")
    assert st.obs[LAB] == [(T("2020-03-01T10:00:00Z"), "e00003", 7.5, None, "%")]
    assert st.obs["lab:LOINC:72166-2"][0][3] == "Never smoked"
    assert st.points["proc:SNOMED:265764009"] == [(T("2020-04-01T10:00:00Z"), "e00005")]
    assert "enc:SNOMED:185349003" in st.points
    assert st.death_ts == T("2021-01-01T00:00:00Z")
    assert st.labels[LAB] == "LOINC:4548-4"
    assert st.n_events == 7


def test_duplicates_are_noops(f):
    e = f.obs("2020-03-01T10:00:00Z", 7.5)
    st = f.state()
    assert st.apply(e) is True
    before = st.to_dict()
    assert st.apply(e) is False
    assert st.apply(dict(e, value_num=99.0)) is False  # same id, different content: still ignored
    assert st.to_dict() == before
    assert st.has_event(e["event_id"])


def test_bad_events_rejected(f):
    st = f.state()
    with pytest.raises(ValueError, match="patient"):
        st.apply(f.obs("2020-01-01T00:00:00Z", 1, patient_id="p2"))
    with pytest.raises(ValueError, match="kind"):
        st.apply(f.event("allergy", "2020-01-01T00:00:00Z", "SNOMED", "1"))
    with pytest.raises(ValueError, match="event_id"):
        st.apply({**f.obs("2020-01-01T00:00:00Z", 1), "event_id": ""})
    with pytest.raises(ValueError):
        st.apply(f.event("observation", "2020-01-01T00:00:00Z", None, "1"))


def test_period_pairing(f):
    st = f.state(f.onset("2020-01-01T00:00:00Z"), f.resolved("2020-06-01T00:00:00Z"),
                 f.onset("2021-01-01T00:00:00Z"))
    ps = st.periods(COND)
    assert [(p[0], p[1]) for p in ps] == [(T("2020-01-01"), T("2020-06-01")), (T("2021-01-01"), OPEN_END)]


def test_unmatched_stop_means_earlier_unknown_start(f):
    st = f.state(f.med_stop("2020-03-01T00:00:00Z"))
    assert st.periods(MED) == [(UNKNOWN_START, T("2020-03-01"), None, "e00001")]


def test_same_timestamp_renewal_is_one_period(f):
    st = f.state(f.med_start("2020-01-01T00:00:00Z"), f.med_stop("2020-04-01T00:00:00Z"),
                 f.med_start("2020-04-01T00:00:00Z"), f.med_stop("2020-07-01T00:00:00Z"))
    assert [(p[0], p[1]) for p in st.periods(MED)] == [(T("2020-01-01"), T("2020-07-01"))]


def test_same_timestamp_start_stop_is_zero_length(f):
    st = f.state(f.med_start("2020-01-01T00:00:00Z"), f.med_stop("2020-01-01T00:00:00Z"))
    assert [(p[0], p[1]) for p in st.periods(MED)] == [(T("2020-01-01"), T("2020-01-01"))]


def test_overlapping_starts_nest(f):
    st = f.state(f.med_start("2020-01-01T00:00:00Z"), f.med_start("2020-02-01T00:00:00Z"),
                 f.med_stop("2020-03-01T00:00:00Z"), f.med_stop("2020-05-01T00:00:00Z"))
    assert [(p[0], p[1]) for p in st.periods(MED)] == [(T("2020-01-01"), T("2020-05-01"))]


def test_period_cache_invalidated(f):
    st = f.state(f.med_start("2020-01-01T00:00:00Z"))
    assert st.periods(MED)[0][1] == OPEN_END
    st.apply(f.med_stop("2020-02-01T00:00:00Z"))
    assert st.periods(MED)[0][1] == T("2020-02-01")
    assert st.periods("med:RXNORM:000") == []


def test_merge_periods():
    ps = [(5, 10, "a", "b"), (0, 5, "c", "d"), (20, OPEN_END, "e", None), (UNKNOWN_START, 1, None, "f")]
    assert merge_periods(ps) == [(UNKNOWN_START, 10, None, "b"), (20, OPEN_END, "e", None)]
    assert merge_periods([]) == []
    assert merge_periods([(1, 3, "a", "b"), (1, 2, "c", "d")]) == [(1, 3, "c", "b")]


def test_death_keeps_earliest(f):
    st = f.state(f.death("2021-01-02T00:00:00Z"), f.death("2021-01-01T00:00:00Z"))
    assert st.death_ts == T("2021-01-01")


def _quirky_events(f):
    return [
        f.onset("2020-01-01T00:00:00Z"), f.resolved("2020-06-01T00:00:00Z"),
        f.resolved("2019-01-01T00:00:00Z", code="1"),  # unmatched
        f.med_start("2020-01-01T00:00:00Z"), f.med_stop("2020-04-01T00:00:00Z"),
        f.med_start("2020-04-01T00:00:00Z"),  # renewal at same ts
        f.med_start("2020-05-01T00:00:00Z", code="2"), f.med_stop("2020-05-01T00:00:00Z", code="2"),
        f.obs("2020-03-01T00:00:00Z", 7.0), f.obs("2020-03-01T00:00:00Z", 8.0),  # same ts
        f.proc("2020-03-01T00:00:00Z"), f.enc("2020-03-01T00:00:00Z"),
        f.death("2022-01-01T00:00:00Z"),
    ]


def test_order_independence_all_permutations_of_a_burst(f):
    evs = _quirky_events(f)[:8]
    ref = f.state(*evs).to_dict()
    for perm in itertools.permutations(evs):
        assert f.state(*perm).to_dict() == ref


def test_order_independence_random_shuffles_with_duplicates(f):
    evs = _quirky_events(f)
    ref = f.state(*evs)
    rnd = random.Random(7)
    for _ in range(200):
        stream = evs + rnd.sample(evs, 5)  # some duplicates
        rnd.shuffle(stream)
        st = f.state(*stream)
        assert st.content_equal(ref)
        for key in (COND, MED, "med:RXNORM:2", "cond:SNOMED:1"):
            assert st.periods(key) == ref.periods(key)


def test_json_roundtrip(f):
    st = f.state(*_quirky_events(f))
    s = st.to_json()
    json.loads(s)  # valid JSON
    back = PatientState.from_json(s)
    assert back.content_equal(st)
    assert back.periods(MED) == st.periods(MED)
    assert back.n_events == st.n_events
    dup = _quirky_events(f)[0]
    # ids from the factory are fresh, so re-apply an original one to check dedup survives the roundtrip
    first = st.obs[LAB][0][1]
    assert back.has_event(first)
    assert back.apply(dict(dup, event_id=first)) is False
    with pytest.raises(ValueError, match="version"):
        PatientState.from_dict({**st.to_dict(), "v": 99})


def test_json_is_compact(f):
    evs = [f.obs(f"2020-01-{d:02d}T00:00:00Z", 7.0 + d / 10) for d in range(1, 29)]
    st = f.state(*evs)
    per_event = len(st.to_json()) / len(evs)
    assert per_event < 60, per_event
