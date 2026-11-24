"""IncrementalEngine / RecheckAllEngine behaviour and counters."""

from __future__ import annotations

import pytest

from ctm.match import (
    ELIGIBLE,
    INELIGIBLE,
    MET,
    NOT_MET,
    POSSIBLE,
    UNKNOWN,
    IncrementalEngine,
    RecheckAllEngine,
    Result,
)
from ctm.rules import parse_criteria
from ctm.state import DAY, to_epoch

T = to_epoch
ENGINES = [IncrementalEngine, RecheckAllEngine]

RULES = [
    {"criterion_id": "NCT00000001:inc:1", "text": "Adults 18-65", "status": "rule",
     "expr": {"type": "age", "min": 18, "max": 65}},
    {"criterion_id": "NCT00000001:inc:2", "text": "HbA1c 7-10% in past 6 months", "status": "rule",
     "expr": {"type": "lab", "concept": "HbA1c", "codes": ["LOINC:4548-4"], "min": 7, "max": 10, "unit": "%",
              "lookback_days": 180}},
    {"criterion_id": "NCT00000001:exc:1", "text": "On insulin", "status": "rule",
     "expr": {"type": "medication", "concept": "Insulin", "codes": ["RXNORM:106892"]}},
    {"criterion_id": "NCT00000001:exc:2", "text": "Site has an MRI", "status": "not_patient"},
    {"criterion_id": "NCT00000002:inc:1", "text": "Women", "status": "rule",
     "expr": {"type": "sex", "value": "F"}},
    {"criterion_id": "NCT00000002:exc:1", "text": "No serious illness in the judgement of the investigator",
     "status": "text", "text_depends_on": ["cond:*"]},
    {"criterion_id": "NCT00000002:exc:2", "text": "ECOG > 2", "status": "unobservable"},
]


@pytest.fixture
def crits():
    return parse_criteria(RULES)


def start(engine_cls, crits, f, **kw):
    e = engine_cls(crits, **kw)
    changes = e.add_patient(f.patient(birth_date="1980-01-01"), as_of="2026-01-01T00:00:00Z")
    return e, changes


@pytest.mark.parametrize("E", ENGINES)
def test_add_patient_evaluates_everything_once(E, crits, f):
    e, changes = start(E, crits, f)
    assert {(c.nct_id, c.new_status) for c in changes} == {("NCT00000001", POSSIBLE), ("NCT00000002", POSSIBLE)}
    c = e.counters
    assert c.criterion_evaluations == 6  # not_patient skipped
    assert c.evaluations_by_status == {"rule": 4, "text": 1, "unobservable": 1}
    assert c.evaluations_by_trigger["init"] == 6
    assert c.judge_calls == c.llm_calls_needed == 1
    assert e.trial_status("p1", "NCT00000001").blocking == 1  # HbA1c unknown
    assert e.criterion_result("p1", "NCT00000001:inc:2").status == UNKNOWN
    assert e.criterion_result("p1", "NCT00000001:exc:2") is None
    with pytest.raises(ValueError):
        e.add_patient(f.patient())


def test_first_add_needs_a_time(crits, f):
    with pytest.raises(ValueError, match="as_of"):
        IncrementalEngine(crits).add_patient(f.patient())


def test_incremental_reevaluates_only_matching_criteria(crits, f):
    e, _ = start(IncrementalEngine, crits, f)
    base = e.counters.criterion_evaluations
    e.process(f.obs("2026-01-10T00:00:00Z", 8.0))
    assert e.counters.criterion_evaluations == base + 1
    assert e.trial_status("p1", "NCT00000001").status == ELIGIBLE
    e.process(f.enc("2026-01-11T00:00:00Z"))  # nothing depends on encounters
    assert e.counters.criterion_evaluations == base + 1
    e.process(f.onset("2026-01-12T00:00:00Z", code="444814009"))  # only the text criterion (cond:*)
    assert e.counters.criterion_evaluations == base + 2
    assert e.counters.judge_calls == 2
    assert e.counters.evaluations_by_trigger["event"] == 2


def test_recheck_all_reevaluates_everything(crits, f):
    e, _ = start(RecheckAllEngine, crits, f)
    base = e.counters.criterion_evaluations
    e.process(f.enc("2026-01-11T00:00:00Z"))
    assert e.counters.criterion_evaluations == base + 6
    assert e.counters.judge_calls == 2
    assert e.counters.llm_calls_needed == 2


@pytest.mark.parametrize("E", ENGINES)
def test_duplicates_counted_and_ignored(E, crits, f):
    e, _ = start(E, crits, f)
    x = f.obs("2026-01-10T00:00:00Z", 8.0)
    e.process(x)
    n = e.counters.criterion_evaluations
    assert e.process(x) == []
    assert e.counters.duplicate_events == 1 and e.counters.events_received == 2 and e.counters.events_applied == 1
    assert e.counters.criterion_evaluations == n


@pytest.mark.parametrize("E", ENGINES)
def test_timer_fires_when_lab_leaves_window(E, crits, f):
    e, _ = start(E, crits, f)
    e.process(f.obs("2026-01-10T00:00:00Z", 8.0))
    assert e.trial_status("p1", "NCT00000001").status == ELIGIBLE
    assert e.pending_timers >= 2  # age max + lab window
    changes = e.advance_time(T("2026-01-10") + 180 * DAY - 1)
    assert changes == [] and e.counters.timers_fired == 0
    changes = e.advance_time(T("2026-01-10") + 180 * DAY)
    assert [(c.nct_id, c.old_status, c.new_status, c.trigger) for c in changes] == \
        [("NCT00000001", ELIGIBLE, POSSIBLE, "timer")]
    assert changes[0].ts == T("2026-01-10") + 180 * DAY
    assert e.counters.timers_fired == 1
    assert e.full_recompute().diff(e.snapshot()) == []


@pytest.mark.parametrize("E", ENGINES)
def test_age_timer_and_clock(E, crits, f):
    e, _ = start(E, crits, f)
    e.process(f.obs("2026-01-10T00:00:00Z", 8.0))
    e.process(f.obs("2045-12-01T00:00:00Z", 8.0))  # timers on the way fire first
    assert e.clock == T("2045-12-01")
    assert e.counters.timers_fired >= 1  # the 2026 result left its window on the way
    # born 1980-01-01: turned 66 on 2046-01-01 -> not yet
    assert e.trial_status("p1", "NCT00000001").status == ELIGIBLE
    changes = e.advance_time("2046-01-01T00:00:00Z")
    assert [(c.old_status, c.new_status) for c in changes] == [(ELIGIBLE, INELIGIBLE)]
    assert e.full_recompute().diff(e.snapshot()) == []


def test_timers_off_misses_time_changes(crits, f):
    e, _ = start(IncrementalEngine, crits, f, use_timers=False)
    e.process(f.obs("2026-01-10T00:00:00Z", 8.0))
    assert e.pending_timers == 0
    e.advance_time("2026-12-01T00:00:00Z")
    assert e.trial_status("p1", "NCT00000001").status == ELIGIBLE  # stale
    diff = e.full_recompute().diff(e.snapshot())
    assert ("criterion", ("p1", "NCT00000001:inc:2"), UNKNOWN, MET) in diff


@pytest.mark.parametrize("E", ENGINES)
def test_same_timestamp_burst_is_one_step(E, crits, f):
    e, _ = start(E, crits, f)
    e.process(f.med_start("2026-01-05T00:00:00Z"))
    e.process(f.obs("2026-01-06T00:00:00Z", 8.0))
    assert e.trial_status("p1", "NCT00000001").status == INELIGIBLE
    # stop and renew insulin at one instant: processed as one batch -> no flicker
    changes = e.process_batch([f.med_stop("2026-02-01T00:00:00Z"), f.med_start("2026-02-01T00:00:00Z")])
    assert changes == []
    assert e.criterion_result("p1", "NCT00000001:exc:1").status == MET


@pytest.mark.parametrize("E", ENGINES)
def test_out_of_order_event(E, crits, f):
    e, _ = start(E, crits, f)
    e.process(f.enc("2026-03-01T00:00:00Z"))
    changes = e.process(f.obs("2026-02-01T00:00:00Z", 8.0))  # late
    assert changes[0].new_status == ELIGIBLE and changes[0].ts == T("2026-03-01")
    # its window is counted from its own time
    e.advance_time(T("2026-02-01") + 180 * DAY)
    assert e.trial_status("p1", "NCT00000001").status == POSSIBLE
    assert e.full_recompute().diff(e.snapshot()) == []


@pytest.mark.parametrize("E", ENGINES)
def test_death_makes_everything_ineligible(E, crits, f):
    e, _ = start(E, crits, f)
    e.process(f.obs("2026-01-10T00:00:00Z", 8.0))
    changes = e.process(f.death("2026-02-01T00:00:00Z"))
    assert {(c.nct_id, c.new_status) for c in changes} == {("NCT00000001", INELIGIBLE), ("NCT00000002", INELIGIBLE)}
    assert e.trial_status("p1", "NCT00000001").deceased
    e.process(f.med_start("2026-03-01T00:00:00Z"))  # after death: no effect on results
    assert e.criterion_result("p1", "NCT00000001:exc:1").status == NOT_MET
    e.advance_time("2030-01-01T00:00:00Z")
    assert e.full_recompute().diff(e.snapshot()) == []


def test_judge_is_called_and_recorded(crits, f):
    calls = []

    def judge(criterion, state, as_of):
        calls.append((criterion.criterion_id, as_of))
        return NOT_MET if "cond:SNOMED:444814009" in state.bounds else UNKNOWN

    e = IncrementalEngine(crits, judge=judge)
    e.add_patient(f.patient(), as_of="2026-01-01T00:00:00Z")
    assert e.trial_status("p1", "NCT00000002").status == POSSIBLE
    e.process(f.onset("2026-01-12T00:00:00Z", code="444814009"))
    assert calls == [("NCT00000002:exc:1", T("2026-01-01")), ("NCT00000002:exc:1", T("2026-01-12"))]
    assert e.criterion_result("p1", "NCT00000002:exc:1").status == NOT_MET
    assert e.counters.judge_calls == 2
    with pytest.raises(ValueError):
        IncrementalEngine(crits, judge=lambda *a: Result("maybe")).add_patient(f.patient(), as_of=0)


def test_gate_and_track_untrack(crits, f):
    gate = lambda st, nct: nct == "NCT00000002" or st.sex == "M"
    e = IncrementalEngine(crits, gate=gate)
    e.add_patient(f.patient(), as_of="2026-01-01T00:00:00Z")
    assert e.tracked["p1"] == {"NCT00000002"}
    n = e.counters.criterion_evaluations
    e.process(f.obs("2026-01-10T00:00:00Z", 8.0))  # only NCT00000001 cares: not tracked
    assert e.counters.criterion_evaluations == n
    changes = e.track("p1", "NCT00000001")
    assert changes[0].new_status == ELIGIBLE  # history is already in the state
    changes = e.untrack("p1", "NCT00000001")
    assert changes[0].new_status is None and e.trial_status("p1", "NCT00000001") is None
    assert e.full_recompute().diff(e.snapshot()) == []


def test_unknown_patient_gets_a_stub(crits, f):
    e = IncrementalEngine(crits)
    e.process(f.obs("2026-01-10T00:00:00Z", 8.0, patient_id="zz"))
    assert e.counters.unknown_patient_events == 1 and "zz" in e.states
    assert e.criterion_result("zz", "NCT00000001:inc:1").status == UNKNOWN  # no birth date


def test_add_and_remove_trial(crits, f):
    e = IncrementalEngine(crits[:4])
    e.add_patient(f.patient(), as_of="2026-01-01T00:00:00Z")
    e.process(f.obs("2026-01-10T00:00:00Z", 8.0))
    changes = e.add_trial(crits[4:])
    assert {c.nct_id for c in changes} == {"NCT00000002"}
    # replacing a trial re-evaluates it with the new criteria
    new = parse_criteria([{"criterion_id": "NCT00000002:inc:1", "text": "Men", "status": "rule",
                           "expr": {"type": "sex", "value": "M"}}])
    e.add_trial(new)
    assert e.trial_status("p1", "NCT00000002").status == INELIGIBLE
    assert e.index.criteria_of("NCT00000002") == ["NCT00000002:inc:1"]
    e.remove_trial("NCT00000002")
    assert e.trial_status("p1", "NCT00000002") is None and "NCT00000002" not in e.tracked["p1"]
    assert e.full_recompute().diff(e.snapshot()) == []


def test_status_change_and_counters_serialise(crits, f):
    e, changes = start(IncrementalEngine, crits, f)
    d = changes[0].to_dict()
    assert d["ts"] == "2026-01-01T00:00:00Z" and d["old_status"] is None
    c = e.counters.to_dict()
    assert c["llm_calls_needed"] == 1 and c["evaluations_by_status"]["text"] == 1
