"""Asynchronous judging: requests, answers, the answer book, and equality with full recomputation."""

from __future__ import annotations

import json
from collections import Counter

import pytest

from ctm.match import IncrementalEngine
from ctm.match.facts import FactHasher, criterion_facts, fact_view, facts_hash, select_keys
from ctm.match.judging import stub_answer, stub_verdict
from ctm.replay.partition import Partition
from ctm.replay.rulesets import load_ruleset
from ctm.replay.source import iter_bursts, iter_events, load_patients
from ctm.replay.step import StepContext, new_patient, patient_answers, patient_step
from ctm.state import to_epoch


def _run(make_cfg, dataset, **kw):
    cfg = make_cfg(gate="now", lazy_text=True, untrack_at_death=True, record_status_changes=True, **kw)
    rs = load_ruleset(cfg.rules, cfg.trials, cfg.manifest)
    part = Partition(cfg, rs, load_patients(dataset / "patients"))
    part.run()
    return part


def _mismatches(part):
    return sum(sum(c["mismatches"].values()) + c["trial_mismatches"] + c["event_vs_burst_mismatches"]
               for c in part.consistency)


def test_no_answers_changes_nothing(make_cfg, dataset):
    """Async mode without answers: same rows and counters as before; every text evaluation is a new request."""
    base = _run(make_cfg, dataset)
    cfg =make_cfg(gate="now", lazy_text=True, untrack_at_death=True, record_status_changes=True)
    rs = load_ruleset(cfg.rules, cfg.trials, cfg.manifest)
    p = Partition(cfg, rs, load_patients(dataset / "patients"))
    for e in p.eng.values():  # switch on async judging without delivering anything
        e.async_judge = True
        e._hasher = FactHasher()
    p.run()
    assert p.rows == base.rows
    a, b = p.eng_b.counters.to_dict(), base.eng_b.counters.to_dict()
    for k in ("judge_calls", "criterion_evaluations", "status_changes", "text_touches", "stale_marks",
              "deferred_judge_calls", "evaluations_by_status", "evaluations_by_trigger"):
        assert a[k] == b[k], k
    assert a["judge_requests"] + a["judge_requests_repeated"] == b["judge_calls"]


@pytest.mark.parametrize("delay", [0, 30 * 86400])
def test_answers_equal_full_recompute(make_cfg, dataset, delay):
    part = _run(make_cfg, dataset, judge="stub", answer_delay=delay)
    c = part.eng_b.counters
    assert part.answers_delivered > 0 and c.answers_applied > 0
    assert _mismatches(part) == 0
    if delay:
        assert c.answers_stale > 0
    else:
        assert c.answers_stale == 0
    # some text criteria now decided by an answer, with the model's evidence in the result
    decided = [r for rs in part.eng_b.results.values() for r in rs.values()
               if r.evidence and r.evidence[0].get("atom") == "text" and r.evidence[0].get("model")]
    assert decided and {r.status for r in decided} <= {"met", "not_met", "unknown"}
    assert any(row[9] == "answer" for row in part.rows)


def test_answers_cut_requests(make_cfg, dataset):
    none = _run(make_cfg, dataset)
    stub = _run(make_cfg, dataset, judge="stub")
    assert stub.eng_b.counters.judge_requests < none.eng_b.counters.judge_calls


def test_fact_view_and_hash(dataset):
    patients = load_patients(dataset / "patients")
    st_by = {}
    from ctm.state import PatientState

    for p in patients:
        st_by[p["patient_id"]] = PatientState(p)
    for _, rows in iter_events(str(dataset / "events"), "history"):
        for r in rows:
            st_by[r["patient_id"]].apply(r)
    h = FactHasher()
    for st in list(st_by.values())[:8]:
        for pats in (("lab:LOINC:4548-4",), ("cond:*",), ("*",), ("med:RXNORM:106892", "lab:LOINC:33914-3")):
            assert facts_hash(st, pats) == h(st, pats)
            v = fact_view(st, pats, to_epoch("2016-11-01"))
            assert [it["key"] for it in v["items"]] == select_keys(st, pats)
            assert "event_id" not in json.dumps(v)  # readable view: no ids


def test_step_answers_roundtrip(make_cfg, dataset):
    """patient_answers through JSON blobs keeps the book, the open requests and the results."""
    cfg = make_cfg(gate="now", lazy_text=True, untrack_at_death=True)
    rs = load_ruleset(cfg.rules, cfg.trials, cfg.manifest)
    ctx = StepContext.from_ruleset(rs, "now", (to_epoch(cfg.window_start), to_epoch(cfg.window_end)),
                                   lazy_text=True, untrack_at_death=True, async_judge=True)
    patients = load_patients(dataset / "patients")
    hist = {p["patient_id"]: [] for p in patients}
    for _, rows in iter_events(cfg.events_dir, "history"):
        for r in rows:
            hist[r["patient_id"]].append(r)
    applied = 0
    for p in patients:
        blob, _ = new_patient(ctx, p, hist[p["patient_id"]], to_epoch(cfg.window_start))
        asked = blob["engine"].get("asked", {})
        if not asked:
            continue
        answers = [stub_answer({"criterion_id": cid, "facts_hash": h}) for cid, (h, _t) in asked.items()]
        blob2, ch = patient_answers(ctx, json.loads(json.dumps(blob)), answers)
        book = blob2["engine"].get("answers", {})
        assert set(book) == set(asked) and not blob2["engine"].get("asked")
        for cid, (h, a) in book.items():
            assert blob2["engine"]["results"][cid]["status"] == stub_verdict(cid, h) == a["verdict"]
        # the same answers again are duplicates; nothing changes
        blob3, ch3 = patient_answers(ctx, json.loads(json.dumps(blob2)), answers)
        assert ch3 == [] and blob3["engine"] == blob2["engine"]
        applied += len(book)
    assert applied > 0


def test_stale_answer_dropped(make_cfg, dataset):
    cfg = make_cfg(gate="none", lazy_text=False, untrack_at_death=True)
    rs = load_ruleset(cfg.rules, cfg.trials, cfg.manifest)
    reqs = []
    eng = IncrementalEngine(rs.criteria, async_judge=True, on_request=lambda *x: reqs.append(x))
    patients = load_patients(dataset / "patients")
    eng.add_patient(patients[0], as_of=to_epoch("2016-11-01"))
    assert reqs
    pid, crit, t, h, _ = reqs[0]
    bad = stub_answer({"criterion_id": crit.criterion_id, "facts_hash": "0" * 40})
    eng.apply_answers(pid, [bad])
    assert eng.counters.answers_stale == 1 and eng.counters.answers_applied == 0
    good = stub_answer({"criterion_id": crit.criterion_id, "facts_hash": h})
    eng.apply_answers(pid, [good, good])
    assert eng.counters.answers_applied == 1 and eng.counters.answers_duplicate == 1
    v, h2 = criterion_facts(crit, eng.states[pid], t)
    assert h2 == h == eng.facts_hash(pid, crit)
    full = eng.full_recompute()
    assert full.criteria[(pid, crit.criterion_id)] == stub_verdict(crit.criterion_id, h)
    assert Counter(eng.snapshot().diff(full)) == Counter()
