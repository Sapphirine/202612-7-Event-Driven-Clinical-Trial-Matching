"""The example from the proposal slide, as an executable test.

Trial: type 2 diabetes, HbA1c 7-10 % in the past 6 months, not on insulin.
Patient: T2D since 2019.
  Jan  HbA1c 6.8 %           -> ineligible
  Feb  a cold, a dental visit -> nothing re-checked
  Mar  HbA1c 8.2 %           -> eligible
  May  starts insulin        -> ineligible
Extended with two more steps to show the timer:
  Jun  stops insulin         -> eligible
  Sep  March HbA1c is now older than 180 days -> possible (no event, timer)
"""

from __future__ import annotations

from ctm.match import ELIGIBLE, INELIGIBLE, POSSIBLE, IncrementalEngine, RecheckAllEngine
from ctm.rules import parse_criteria
from ctm.state import DAY, to_epoch

TRIAL = [
    {"criterion_id": "NCT09000001:inc:1", "text": "Type 2 diabetes mellitus", "status": "rule",
     "expr": {"type": "condition", "concept": "Type 2 diabetes",
              "codes": ["SNOMED:44054006", "SNOMED:90781000119102", "SNOMED:157141000119108",
                        "SNOMED:368581000119106"]}},
    {"criterion_id": "NCT09000001:inc:2", "text": "HbA1c between 7% and 10% within the past 6 months",
     "status": "rule",
     "expr": {"type": "lab", "concept": "Hemoglobin A1c", "codes": ["LOINC:4548-4"], "min": 7.0, "max": 10.0,
              "unit": "%", "lookback_days": 180}},
    {"criterion_id": "NCT09000001:inc:3", "text": "Age 18 to 75 years", "status": "rule",
     "expr": {"type": "age", "min": 18, "max": 75}},
    {"criterion_id": "NCT09000001:exc:1", "text": "Current insulin therapy", "status": "rule",
     "expr": {"type": "medication", "concept": "Insulin", "codes": ["RXNORM:106892", "RXNORM:311034"]}},
]


def test_proposal_slide_scenario(f):
    crits = parse_criteria(TRIAL)
    inc, rca = IncrementalEngine(crits), RecheckAllEngine(crits)
    patient = f.patient(birth_date="1965-08-14")
    history = f.onset("2019-03-01T14:00:00Z", phase="history")
    steps = [
        ("jan", [f.obs("2026-01-15T09:00:00Z", 6.8)], INELIGIBLE),
        ("feb", [f.onset("2026-02-03T10:00:00Z", code="444814009", display="Viral sinusitis (disorder)"),
                 f.enc("2026-02-20T15:00:00Z", code="185349003"),
                 f.proc("2026-02-20T15:00:00Z", system="CDT", code="D0120")], INELIGIBLE),
        ("mar", [f.obs("2026-03-12T09:00:00Z", 8.2)], ELIGIBLE),
        ("may", [f.med_start("2026-05-05T11:00:00Z")], INELIGIBLE),
        ("jun", [f.med_stop("2026-06-20T11:00:00Z")], ELIGIBLE),
    ]
    evals = {}
    for eng in (inc, rca):
        eng.add_patient(patient, as_of="2025-12-31T00:00:00Z")
        eng.process(history)
        assert eng.trial_status("p1", "NCT09000001").status == POSSIBLE  # T2D yes, no HbA1c yet
        for name, events, want in steps:
            before = eng.counters.criterion_evaluations
            for e in events:
                eng.process(e)
            assert eng.trial_status("p1", "NCT09000001").status == want, (eng.name, name)
            evals[(eng.name, name)] = eng.counters.criterion_evaluations - before
        # September: no event, the March result leaves the 180-day window
        leaves = to_epoch("2026-03-12T09:00:00Z") + 180 * DAY
        assert eng.advance_time(leaves - 1) == []
        changes = eng.advance_time(leaves)
        assert [(c.old_status, c.new_status, c.trigger) for c in changes] == [(ELIGIBLE, POSSIBLE, "timer")]
        assert eng.full_recompute().diff(eng.snapshot()) == []

    # the incremental engine re-checks exactly one criterion per relevant event and none in February
    assert evals[("incremental", "feb")] == 0
    assert [evals[("incremental", s)] for s in ("jan", "mar", "may", "jun")] == [1, 1, 1, 1]
    # the baseline re-checks all four criteria on every event
    assert evals[("recheck_all", "feb")] == 3 * 4
    ci, cr = inc.counters, rca.counters
    assert ci.evaluations_by_trigger["event"] == 1 + 4  # history onset + 4 relevant events
    assert cr.evaluations_by_trigger["event"] == 4 * 8  # 8 events x 4 criteria
    assert ci.evaluations_by_trigger["event"] * 5 < cr.evaluations_by_trigger["event"]
    assert ci.timers_fired == cr.timers_fired == 1
    assert inc.snapshot() == rca.snapshot()
