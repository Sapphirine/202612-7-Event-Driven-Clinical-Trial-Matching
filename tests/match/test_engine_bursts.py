"""Additive engine features used by the local replay (src/ctm/replay):
post-death events, process_burst, recheck, on_evaluate, per-patient export/import."""

from __future__ import annotations

import pytest

from ctm.match import IncrementalEngine, RecheckAllEngine
from ctm.rules import parse_criteria
from ctm.state import DAY, to_epoch

T = to_epoch

RULES = [
    {"criterion_id": "NCT00000001:inc:1", "text": "Adults 18-65", "status": "rule",
     "expr": {"type": "age", "min": 18, "max": 65}},
    {"criterion_id": "NCT00000001:inc:2", "text": "HbA1c 7-10% in past 6 months", "status": "rule",
     "expr": {"type": "lab", "concept": "HbA1c", "codes": ["LOINC:4548-4"], "min": 7, "max": 10, "unit": "%",
              "lookback_days": 180}},
    {"criterion_id": "NCT00000001:exc:1", "text": "On insulin", "status": "rule",
     "expr": {"type": "medication", "concept": "Insulin", "codes": ["RXNORM:106892"]}},
    {"criterion_id": "NCT00000001:exc:2", "text": "Insulin or HbA1c in the past 90 days", "status": "rule",
     "expr": {"type": "or", "items": [
         {"type": "medication", "concept": "Insulin", "codes": ["RXNORM:106892"], "state": "ever",
          "lookback_days": 90},
         {"type": "lab", "concept": "HbA1c", "codes": ["LOINC:4548-4"], "lookback_days": 90}]}},
    {"criterion_id": "NCT00000002:exc:1", "text": "Serious illness", "status": "text",
     "text_depends_on": ["cond:*"]},
    {"criterion_id": "NCT00000002:inc:1", "text": "ECOG 0-1", "status": "unobservable"},
]


@pytest.fixture
def crits():
    return parse_criteria(RULES)


def stream(f):
    """Two bursts with same-second events, a death, and records after death."""
    return [
        f.obs("2026-01-10T09:00:00Z", 8.0),
        f.med_start("2026-01-10T09:00:00Z"),
        f.onset("2026-01-10T09:00:00Z"),
        f.obs("2026-03-01T10:00:00Z", 11.0),
        f.med_stop("2026-03-01T10:00:00Z"),
        f.death("2026-05-01T00:00:00Z"),
        f.enc("2026-05-08T00:00:00Z"),
        f.obs("2026-05-08T00:00:00Z", 9.0),
    ]


def bursts(events):
    out: dict = {}
    for e in events:
        out.setdefault((T(e["ts"]), e["patient_id"]), []).append(e)
    return [out[k] for k in sorted(out)]


def new(E, crits, f, **kw):
    e = E(crits, **kw)
    e.add_patient(f.patient(birth_date="1980-01-01"), as_of="2026-01-01T00:00:00Z")
    return e


def test_default_keeps_old_behaviour_for_events_after_death(crits, f):
    e = new(IncrementalEngine, crits, f)
    for ev in stream(f):
        e.process(ev)
    assert e.counters.events_after_death == 0
    assert e.counters.events_applied == 8
    assert e.full_recompute().diff(e.snapshot()) == []


@pytest.mark.parametrize("E", [IncrementalEngine, RecheckAllEngine])
def test_ignore_after_death_skips_and_counts(E, crits, f):
    e = new(E, crits, f, ignore_after_death=True)
    evs = stream(f)
    for ev in evs:
        e.process(ev)
    c = e.counters
    assert c.events_after_death == 2
    assert c.events_applied == 6
    assert not e.states["p1"].has_event(evs[-1]["event_id"])
    before = c.criterion_evaluations
    e.process(f.obs("2026-06-01T00:00:00Z", 7.5))
    assert c.criterion_evaluations == before and c.events_after_death == 3
    assert e.full_recompute().diff(e.snapshot()) == []
    assert all(ts.status == "ineligible" for ts in e.trial_statuses["p1"].values())


def test_process_burst_evaluates_union_once(crits, f):
    evs = stream(f)
    per_event = new(IncrementalEngine, crits, f)
    per_burst = new(IncrementalEngine, crits, f)
    for b in bursts(evs):
        for ev in b:
            per_event.process(ev)
        per_burst.process_burst(b)
    # first burst touches exc:2 through two events -> evaluated twice per event, once per burst
    assert per_burst.counters.criterion_evaluations < per_event.counters.criterion_evaluations
    assert per_burst.snapshot().diff(per_event.snapshot()) == []
    assert per_burst.full_recompute().diff(per_burst.snapshot()) == []


def test_process_burst_rejects_non_bursts(crits, f):
    e = new(IncrementalEngine, crits, f)
    with pytest.raises(ValueError):
        e.process_burst([f.obs("2026-01-10T09:00:00Z", 8.0), f.obs("2026-01-10T09:00:01Z", 8.0)])
    with pytest.raises(ValueError):
        e.process_burst([f.obs("2026-01-10T09:00:00Z", 8.0),
                         f.obs("2026-01-10T09:00:00Z", 8.0, patient_id="p2")])
    assert e.process_burst([]) == []


def test_recheck_evaluates_every_tracked_criterion(crits, f):
    e = new(RecheckAllEngine, crits, f, use_timers=False)
    st = e.states["p1"]
    st.apply(f.obs("2026-01-10T09:00:00Z", 8.0))
    n = e.counters.criterion_evaluations
    changes = e.recheck("p1", as_of="2026-01-11T00:00:00Z")
    assert e.counters.criterion_evaluations == n + 6
    assert e.criterion_result("p1", "NCT00000001:inc:2").status == "met"
    assert {c.nct_id for c in changes} == {"NCT00000001"}
    assert e.full_recompute().diff(e.snapshot()) == []


def test_on_evaluate_hook_sees_every_evaluation(crits, f):
    seen = []
    e = IncrementalEngine(crits, on_evaluate=lambda *a: seen.append(a))
    e.add_patient(f.patient(birth_date="1980-01-01"), as_of="2026-01-01T00:00:00Z")
    for ev in stream(f)[:3]:
        e.process(ev)
    e.advance_time(T("2026-01-10T09:00:00Z") + 200 * DAY)
    assert len(seen) == e.counters.criterion_evaluations
    triggers = {s[3] for s in seen}
    assert triggers == {"init", "event", "timer"}
    pid, cid, t, trig, old, new_ = seen[0]
    assert pid == "p1" and old is None and trig == "init"
    assert sum(1 for s in seen if s[4] is not None and s[4].status != s[5].status) == \
        e.counters.evaluations_changed


@pytest.mark.parametrize("E", [IncrementalEngine, RecheckAllEngine])
def test_per_patient_step_via_export_import_matches_continuous_run(E, crits, f):
    """A per-patient step that only sees (blob, burst) gives the same results as one long run."""
    evs = stream(f) + [f.obs("2026-02-01T00:00:00Z", 6.0, patient_id="p2"),
                       f.med_start("2026-02-01T00:00:00Z", patient_id="p2")]
    evs.sort(key=lambda e: T(e["ts"]))
    p2 = f.patient(patient_id="p2", birth_date="2008-03-01")

    cont = E(crits, ignore_after_death=True)
    cont_changes = cont.add_patient(f.patient(birth_date="1980-01-01"), as_of="2026-01-01T00:00:00Z")
    cont_changes += cont.add_patient(p2)
    for b in bursts(evs):
        cont_changes += cont.process_burst(b)
    end = T("2027-06-01T00:00:00Z")
    cont_changes += cont.advance_time(end)

    # the same thing, one patient at a time, holding only JSON blobs between steps
    import json
    blobs = {}
    step_changes = []
    for rec in (f.patient(birth_date="1980-01-01"), p2):
        eng = E(crits, ignore_after_death=True)
        step_changes += eng.add_patient(rec, as_of="2026-01-01T00:00:00Z")
        blobs[rec["patient_id"]] = json.dumps(eng.export_patient(rec["patient_id"]))
    for b in bursts(evs) + [None]:
        pids = [b[0]["patient_id"]] if b else sorted(blobs)
        for pid in pids:
            eng = E(crits, ignore_after_death=True)
            eng.clock = T("2026-01-01T00:00:00Z")
            eng.import_patient(json.loads(blobs[pid]))
            if b:
                step_changes += eng.process_burst(b)
            else:
                step_changes += eng.advance_time(end)
            blobs[pid] = json.dumps(eng.export_patient(pid))
            eng.drop_patient(pid)
            assert eng.pending_timers == 0 and pid not in eng.states

    final = E(crits, ignore_after_death=True)
    final.clock = end
    for pid in sorted(blobs):
        final.import_patient(json.loads(blobs[pid]))
    assert final.snapshot().diff(cont.snapshot()) == []
    assert final.full_recompute().diff(cont.snapshot()) == []
    key = lambda c: (c.ts, c.patient_id, c.nct_id)  # noqa: E731
    assert sorted(step_changes, key=key) == sorted(cont_changes, key=key)


def test_full_recompute_and_snapshot_can_be_restricted(crits, f):
    e = new(IncrementalEngine, crits, f)
    e.add_patient(f.patient(patient_id="p2"))
    full = e.full_recompute()
    part = e.full_recompute(patients=["p2", "nobody"])
    assert part.criteria and all(k[0] == "p2" for k in part.criteria)
    assert all(k[0] == "p2" for k in e.snapshot(patients=["p2"]).trials)
    assert e.snapshot(patients=["p2"]).diff(part) == []
    assert len(full.criteria) == 2 * len(part.criteria)
