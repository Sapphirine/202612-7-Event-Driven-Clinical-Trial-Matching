"""lazy_text cascade and untrack_at_death: behaviour, counters, bookkeeping."""

from __future__ import annotations

import pytest

from ctm.match import INELIGIBLE, MET, NOT_MET, POSSIBLE, UNKNOWN, IncrementalEngine, RecheckAllEngine
from ctm.match.engine import DEFERRED
from ctm.rules import parse_criteria
from ctm.state import to_epoch

T = to_epoch

RULES = [
    {"criterion_id": "NCT00000001:inc:1", "text": "Adults", "status": "rule",
     "expr": {"type": "age", "min": 18}},
    {"criterion_id": "NCT00000001:inc:2", "text": "Women", "status": "rule",
     "expr": {"type": "sex", "value": "F"}},
    {"criterion_id": "NCT00000001:exc:1", "text": "Serious illness", "status": "text",
     "text_depends_on": ["cond:*"]},
    {"criterion_id": "NCT00000001:exc:2", "text": "Abnormal labs", "status": "text",
     "text_depends_on": ["lab:LOINC:*"]},
    {"criterion_id": "NCT00000001:inc:3", "text": "Willing to comply", "status": "human"},
]


class Judge:
    """Answers from a table (default unknown) and records every call."""

    def __init__(self, answers=None):
        self.answers = answers or {}
        self.calls: list[tuple[str, int]] = []

    def __call__(self, crit, state, as_of):
        self.calls.append((crit.criterion_id, as_of))
        return self.answers.get(crit.criterion_id, UNKNOWN)


@pytest.fixture
def crits():
    return parse_criteria(RULES)


def make(crits, f, *, lazy=True, birth="1980-01-01", sex="M", judge=None, **kw):
    j = judge or Judge()
    e = IncrementalEngine(crits, judge=j, lazy_text=lazy, **kw)
    e.add_patient(f.patient(birth_date=birth, sex=sex), as_of="2026-01-01T00:00:00Z")
    return e, j


def test_ruled_out_pair_is_not_judged(crits, f):
    e, j = make(crits, f, sex="M")  # inc:2 fails
    assert j.calls == []
    c = e.counters
    assert (c.text_touches, c.judge_calls, c.judge_calls_avoided, c.stale_marks) == (2, 0, 2, 2)
    assert e.trial_status("p1", "NCT00000001").status == INELIGIBLE
    assert e.criterion_result("p1", "NCT00000001:exc:1") == DEFERRED
    e.process(f.onset("2026-02-01T00:00:00Z", code="1"))
    assert j.calls == [] and c.stale_marks == 3 and c.text_touches == 3
    # the non-lazy engine judges every time
    e2, j2 = make(crits, f, lazy=False, sex="M")
    e2.process(f.onset("2026-02-01T00:00:00Z", code="1", event_id="x"))
    assert len(j2.calls) == 3 and e2.counters.judge_calls_avoided == 0
    assert e2.trial_status("p1", "NCT00000001").status == INELIGIBLE


def test_eligible_side_is_judged_immediately(crits, f):
    e, j = make(crits, f, sex="F")
    assert sorted(cid for cid, _ in j.calls) == ["NCT00000001:exc:1", "NCT00000001:exc:2"]
    assert e.counters.stale_marks == 0 and e.counters.deferred_judge_calls == 0
    assert e.trial_status("p1", "NCT00000001").status == POSSIBLE


def test_judge_failure_stops_the_rest(crits, f):
    j = Judge({"NCT00000001:exc:1": MET})  # exclusion met -> ruled out
    e, _ = make(crits, f, sex="F", judge=j)
    assert [cid for cid, _ in j.calls] == ["NCT00000001:exc:1"]
    assert e.trial_status("p1", "NCT00000001").status == INELIGIBLE
    assert "NCT00000001:exc:2" in e._stale["p1"]
    e.process(f.obs("2026-02-01T00:00:00Z", 7.0))  # touches exc:2 only: still ruled out by exc:1
    assert len(j.calls) == 1
    # exc:1 is re-judged when its dependency changes; if it now passes, exc:2 is judged too
    j.answers["NCT00000001:exc:1"] = NOT_MET
    e.process(f.onset("2026-03-01T00:00:00Z", code="1"))
    assert [cid for cid, _ in j.calls] == ["NCT00000001:exc:1", "NCT00000001:exc:1", "NCT00000001:exc:2"]
    assert e.counters.deferred_judge_calls == 1
    assert e.trial_status("p1", "NCT00000001").status == POSSIBLE


def test_unblocked_by_timer_judges_before_reporting(crits, f):
    e, j = make(crits, f, sex="F", birth="2008-07-20")  # 17: inc:1 fails until the birthday
    assert j.calls == []
    e.process(f.onset("2026-02-01T00:00:00Z", code="1"))
    assert j.calls == []
    changes = e.advance_time("2026-07-20T00:00:00Z")
    assert [(c.old_status, c.new_status, c.trigger) for c in changes] == [(INELIGIBLE, POSSIBLE, "timer")]
    assert sorted(j.calls) == [("NCT00000001:exc:1", T("2026-07-20")), ("NCT00000001:exc:2", T("2026-07-20"))]
    assert e.counters.deferred_judge_calls == 2 and not e._stale["p1"]
    # identical trial-status history to the non-lazy engine
    e2, _ = make(crits, f, lazy=False, sex="F", birth="2008-07-20")
    e2.process(f.onset("2026-02-01T00:00:00Z", code="1", event_id="x"))
    ch2 = e2.advance_time("2026-07-20T00:00:00Z")
    assert [(c.old_status, c.new_status) for c in ch2] == [(INELIGIBLE, POSSIBLE)]


def test_trial_status_matches_full_recompute(crits, f):
    j = Judge({"NCT00000001:exc:2": MET})
    e, _ = make(crits, f, sex="M", judge=j)
    e.process(f.obs("2026-02-01T00:00:00Z", 7.0))
    full = e.full_recompute()
    snap = e.snapshot()
    assert {k: v[0] for k, v in full.trials.items()} == {k: v[0] for k, v in snap.trials.items()}
    stale = {("p1", c) for c in e._stale["p1"]}
    crit_diffs = [d[1] for d in snap.diff(full) if d[0] == "criterion"]
    assert crit_diffs and all(k in stale for k in crit_diffs)


def test_recheck_and_death(crits, f):
    e, j = make(crits, f, sex="F")
    n = len(j.calls)
    e.recheck("p1")
    assert len(j.calls) == n + 2  # not ruled out: rechecked text criteria are judged
    e.process(f.death("2026-03-01T00:00:00Z"))
    assert len(j.calls) == n + 2  # dead: ruled out, nothing judged
    assert e.trial_status("p1", "NCT00000001").status == INELIGIBLE


def test_export_import_keeps_stale(crits, f):
    e, j = make(crits, f, sex="M")
    blob = e.export_patient("p1")
    assert blob["stale"] == ["NCT00000001:exc:1", "NCT00000001:exc:2"]
    e2 = IncrementalEngine(crits, judge=j, lazy_text=True)
    e2.clock = e.clock
    e2.import_patient(blob)
    assert e2._stale["p1"].keys() == e._stale["p1"].keys()
    assert e2.criterion_result("p1", "NCT00000001:exc:1") == DEFERRED
    plain, _ = make(crits, f, lazy=False)
    assert "stale" not in plain.export_patient("p1")


@pytest.mark.parametrize("ignore", [False, True])
def test_untrack_at_death(crits, f, ignore):
    e, j = make(crits, f, sex="F", untrack_at_death=True, ignore_after_death=ignore)
    changes = e.process(f.death("2026-03-01T00:00:00Z"))
    assert [(c.new_status, c.trigger) for c in changes] == [(INELIGIBLE, "event")]
    assert e.tracked["p1"] == set() and e.trial_statuses["p1"] == {} and e.results["p1"] == {}
    assert e.counters.pairs_dropped_at_death == 1 and e.pending_timers == 0
    n = e.counters.criterion_evaluations
    e.process(f.onset("2026-04-01T00:00:00Z", code="1"))
    assert e.counters.criterion_evaluations == n
    assert e.counters.events_after_death == (1 if ignore else 0)
    assert e.track("p1", "NCT00000001") == []  # dead patients are not tracked again
    assert e.full_recompute().diff(e.snapshot()) == []


def test_untrack_at_death_off_keeps_pairs(crits, f):
    e, _ = make(crits, f, sex="F")
    e.process(f.death("2026-03-01T00:00:00Z"))
    assert e.tracked["p1"] == {"NCT00000001"}


def test_recheck_all_engine_supports_lazy(crits, f):
    j = Judge()
    e = RecheckAllEngine(crits, judge=j, lazy_text=True)
    e.add_patient(f.patient(sex="M"), as_of="2026-01-01T00:00:00Z")
    e.process(f.enc("2026-02-01T00:00:00Z"))
    assert j.calls == [] and e.counters.text_touches == 4
