"""Candidate gate, rule-set loading, event source."""

from __future__ import annotations

import json
from collections import Counter

import pytest

from ctm.replay.gate import CandidateGate
from ctm.replay.rulesets import TrialMeta, default_trials_path, load_criteria, load_ruleset, load_trials
from ctm.replay.source import iter_bursts, iter_events, load_patients, sample_patients
from ctm.state import PatientState, to_epoch

from .conftest import RULES, TRIALS

W0, W1 = to_epoch("2016-11-01"), to_epoch("2026-11-01")
T2D = frozenset({"cond:SNOMED:44054006", "cond:SNOMED:127013003"})
TRIAL = TrialMeta("NCT00000001", min_age=40, max_age=75, sex="FEMALE", diseases=("type2_diabetes",),
                  disease_keys=T2D)


def st(f, birth="1980-06-15", sex="F", *events):
    s = PatientState(f.patient(birth_date=birth, sex=sex))
    for e in events:
        s.apply(e)
    return s


def test_gate_window_mode(f):
    g = CandidateGate({TRIAL.nct_id: TRIAL}, "window", (W0, W1))
    onset = f.onset("2015-01-01T00:00:00Z", code="127013003")
    # 36 at window start, 46 at the end: overlaps 40-75
    assert g.admits(st(f, "1980-06-15", "F", onset), TRIAL.nct_id, W0)
    assert not g.admits(st(f, "1980-06-15", "M", onset), TRIAL.nct_id, W0)        # sex
    assert not g.admits(st(f, "1980-06-15", "F"), TRIAL.nct_id, W0)               # no disease
    assert not g.admits(st(f, "1995-01-01", "F", onset), TRIAL.nct_id, W0)        # never 40 in window
    assert not g.admits(st(f, "1930-01-01", "F", onset), TRIAL.nct_id, W0)        # always over 75
    dead = st(f, "1980-06-15", "F", onset, f.death("2016-01-01T00:00:00Z"))
    assert not g.admits(dead, TRIAL.nct_id, W0)                                   # dead before
    assert g.admits(st(f, "1980-06-15", None, onset), TRIAL.nct_id, W0)           # unknown sex passes
    assert g.age_timer(st(f, "1980-06-15", "F", onset), TRIAL.nct_id, W0) is None  # no timers in this mode


def test_gate_now_mode_uses_age_timers(f):
    g = CandidateGate({TRIAL.nct_id: TRIAL}, "now", (W0, W1))
    s = st(f, "1980-06-15", "F", f.onset("2015-01-01T00:00:00Z", code="127013003"))
    assert not g.admits(s, TRIAL.nct_id, W0)  # 36 years old
    when = g.age_timer(s, TRIAL.nct_id, W0)
    assert when == to_epoch("2020-06-15")
    assert g.admits(s, TRIAL.nct_id, when) and not g.admits(s, TRIAL.nct_id, when - 1)
    admit, timers = g.initial(s, W0)
    assert admit == [] and timers == [(when, TRIAL.nct_id)]


def test_gate_is_driven_by_disease_events(f):
    other = TrialMeta("NCT00000002", diseases=("hypertension",), disease_keys=frozenset({"cond:SNOMED:59621000"}))
    g = CandidateGate({TRIAL.nct_id: TRIAL, other.nct_id: other}, "window", (W0, W1))
    s = st(f, "1970-01-01", "F")
    assert g.initial(s, W0) == ([], [])
    lab = f.obs("2018-01-01T00:00:00Z", 8.0)
    assert g.candidates([lab]) == set()
    on = f.onset("2018-01-01T00:00:00Z", code="44054006")
    s.apply(on)
    assert g.candidates([lab, on]) == {TRIAL.nct_id}
    assert g.on_burst(s, [lab, on], to_epoch("2018-01-01"), set()) == ([TRIAL.nct_id], [])
    assert g.on_burst(s, [lab, on], to_epoch("2018-01-01"), {TRIAL.nct_id}) == ([], [])
    none = CandidateGate({TRIAL.nct_id: TRIAL}, "none", (W0, W1))
    assert none.initial(st(f, "2010-01-01", "M"), W0) == ([TRIAL.nct_id], [])
    with pytest.raises(ValueError):
        CandidateGate({}, "sometimes", (W0, W1))


def test_handwritten_fixture_is_valid_and_realistic(dataset):
    crits, info = load_criteria(RULES)
    by = Counter(c.status for c in crits)
    assert 55 <= len(crits) <= 80
    assert by["rule"] > by["text"] > 0 and by["unobservable"] > 0 and by["not_patient"] > 0
    assert any(c.polarity == "unknown" for c in crits)
    assert sum(1 for c in crits if c.time_sensitive) >= 15
    rs = load_ruleset(RULES, TRIALS, dataset / "events" / "_MANIFEST.json")
    assert len(rs.trials) == 7 and not rs.info["trials_without_disease"]
    assert rs.trials["NCT91000007"].sex == "FEMALE" and rs.trials["NCT91000005"].min_age == 12
    assert default_trials_path(RULES) == TRIALS


def test_trials_loader_accepts_other_spellings(tmp_path):
    crits, _ = load_criteria(RULES)
    recs = {"trials": [
        {"nct_id": "NCT91000001", "conditions": ["Type 2 Diabetes Mellitus"], "min_age": "18 Years",
         "max_age": None, "gender": "All"},
        {"nct_id": "NCT91000002", "focus": "T2D", "min_age_years": 40, "sex": "MALE"},
        {"nct_id": "NCT91000006", "conditions": ["COPD"], "min_age": "6 Months"},
    ]}
    p = tmp_path / "t.json"
    p.write_text(json.dumps(recs), encoding="utf-8")
    sets = {"type2_diabetes": frozenset({"cond:SNOMED:44054006"}), "copd": frozenset({"cond:SNOMED:87433001"})}
    tm, info = load_trials(p, crits, sets)
    assert tm["NCT91000001"].diseases == ("type2_diabetes",) and tm["NCT91000001"].min_age == 18
    assert tm["NCT91000002"].sex == "MALE" and tm["NCT91000002"].disease_keys == sets["type2_diabetes"]
    assert tm["NCT91000006"].diseases == ("copd",) and tm["NCT91000006"].min_age == pytest.approx(0.5)
    assert "NCT91000003" in info["trials_missing_from_file"]


def test_extra_fields_are_dropped_and_counted(tmp_path):
    line = {"criterion_id": "NCT00000001:inc:1", "text": "x", "status": "unobservable", "converter_note": "hi"}
    p = tmp_path / "r.jsonl"
    p.write_text(json.dumps(line) + "\n\n", encoding="utf-8")
    crits, info = load_criteria(p)
    assert len(crits) == 1 and info["dropped_fields"] == {"converter_note": 1}


def test_source_streams_in_time_order_and_bursts(dataset):
    pts = load_patients(dataset / "patients")
    seen = []
    for _, rows in iter_events(dataset / "events", "replay"):
        for ts, pid, evs in iter_bursts(rows):
            assert all(e["ts"] == ts and e["patient_id"] == pid for e in evs)
            assert isinstance(ts, int)
            seen.append((ts, pid))
    assert seen == sorted(seen) and len(seen) == len(set(seen))
    assert all(ts >= W0 for ts, _ in seen)
    one = pts[0]["patient_id"]
    only = [r for _, rows in iter_events(dataset / "events", "replay", [one]) for r in rows]
    assert only and {r["patient_id"] for r in only} == {one}
    lim = [ym for ym, _ in iter_events(dataset / "events", "replay", months=("2017-01", "2017-03"))]
    assert lim and all("2017-01" <= ym <= "2017-03" for ym in lim)


def test_stratified_sample():
    pts = [{"patient_id": f"b{i:03d}", "cohort": "base"} for i in range(80)] + \
          [{"patient_id": f"e{i:03d}", "cohort": "enriched"} for i in range(20)]
    s = sample_patients(pts, 10, seed=1)
    assert len(s) == 10 and Counter(p["cohort"] for p in s) == {"base": 8, "enriched": 2}
    assert s == sample_patients(list(reversed(pts)), 10, seed=1)
    assert len(sample_patients(pts, None)) == 100
