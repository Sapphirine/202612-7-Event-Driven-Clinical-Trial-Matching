"""scripts/ask_order_analysis.py on small hand-made cases."""

from __future__ import annotations

import importlib.util
from pathlib import Path

_P = Path(__file__).resolve().parents[2] / "scripts" / "ask_order_analysis.py"
spec = importlib.util.spec_from_file_location("ask_order_analysis", _P)
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
Item = m.Item


def it(cid, kind, verdict, task=None, n_facts=3):
    return Item(cid, task or (cid, "h"), kind, n_facts, verdict)


def paid(facts):
    return lambda t: facts.get(t, 3) > 0


def test_rules_out_definition():
    assert m.rules_out("inclusion", "not_met") and m.rules_out("exclusion", "met")
    assert not m.rules_out("inclusion", "met") and not m.rules_out("exclusion", "not_met")
    assert not m.rules_out("inclusion", "unknown") and not m.rules_out("unknown", "met")
    assert not m.rules_out("exclusion", None)


def test_stop_at_first_rule_out_and_order_matters():
    # inclusion 1 is unknown, exclusion 2 is met (rules out), inclusion 3 met
    pairs = {("p", "N"): [it("N:inc:1", "inclusion", "unknown"), it("N:exc:2", "exclusion", "met"),
                          it("N:inc:3", "inclusion", "met")]}
    g = m.simulate(pairs, m.ORDERS["given"], paid({}))
    # given: inc:1, inc:3, then exc:2 -> three rounds, three paid
    assert g == {**g, "paid": 3, "rounds": 3, "pairs_ruled_out": 1}
    x = m.simulate(pairs, m.ORDERS["exclusions-first"], paid({}))
    assert x["paid"] == 1 and x["rounds"] == 1 and x["pairs_ruled_out"] == 1
    e = m.ask_everything(pairs, paid({}))
    assert e["paid"] == 3 and e["pairs_ruled_out"] == 1
    o = m.oracle(pairs, paid({}))
    assert o["paid"] == 1


def test_pairs_never_ruled_out_need_everything_under_every_order():
    pairs = {("p", "N"): [it("N:inc:1", "inclusion", "met"), it("N:exc:1", "exclusion", "not_met"),
                          it("N:inc:2", "inclusion", "unknown")]}
    for name, key in m.ORDERS.items():
        r = m.simulate(pairs, key, paid({}))
        assert r["paid"] == 3 and r["rounds"] == 3 and r["pairs_ruled_out"] == 0, name
    assert m.oracle(pairs, paid({}))["paid"] == 3


def test_shared_task_is_asked_once_and_serves_every_pair():
    shared = ("N:exc:9", "empty")
    pairs = {("p1", "N"): [it("N:exc:9", "exclusion", "met", task=shared, n_facts=0),
                           it("N:inc:1", "inclusion", "met")],
             ("p2", "N"): [it("N:exc:9", "exclusion", "met", task=shared, n_facts=0),
                           it("N:inc:2", "inclusion", "met", task=("N:inc:2", "h2"))]}
    facts = {shared: 0}
    r = m.simulate(pairs, m.ORDERS["exclusions-first"], paid(facts))
    # round 1: both ask the shared task (one batch item), it rules both out; it has no facts -> not paid
    assert r["tasks_asked"] == 1 and r["paid"] == 0 and r["rounds"] == 1 and r["pairs_ruled_out"] == 2
    r = m.simulate(pairs, m.ORDERS["given"], paid(facts))
    # given asks the inclusions first (one per pair), then the shared exclusion
    assert r["tasks_asked"] == 3 and r["paid"] == 2 and r["rounds"] == 2
    e = m.ask_everything(pairs, paid(facts))
    assert e["tasks_asked"] == 3 and e["paid"] == 2


def test_an_answer_from_another_pair_ends_a_pair_without_asking():
    t = ("N:exc:1", "h")
    pairs = {("p1", "N"): [it("N:exc:1", "exclusion", "met", task=t)],
             ("p2", "N"): [it("N:inc:1", "inclusion", "unknown", task=("N:inc:1", "x")),
                           it("N:exc:1", "exclusion", "met", task=t)]}
    r = m.simulate(pairs, m.ORDERS["given"], paid({}))
    # round 1: p1 asks t, p2 asks inc:1; round 2: p2 already knows t -> ruled out, nothing more asked
    assert r["tasks_asked"] == 2 and r["rounds"] == 1 and r["pairs_ruled_out"] == 2


def test_analyse_reports_savings_and_random_runs():
    pairs = {("p", f"N{i}"): [it(f"N{i}:inc:1", "inclusion", "not_met"), it(f"N{i}:exc:1", "exclusion", "unknown")]
             for i in range(5)}
    out = m.analyse(pairs, paid({}), seeds=(1, 2))
    assert out["ask_everything"]["paid"] == 10
    assert out["given"]["paid"] == 5 and out["given"]["saving_vs_ask_everything"] == 0.5
    assert out["inclusions-first"]["paid"] == 5 and out["exclusions-first"]["paid"] == 10
    assert 5 <= out["random"]["paid_mean"] <= 10 and out["oracle"]["paid"] == 5
