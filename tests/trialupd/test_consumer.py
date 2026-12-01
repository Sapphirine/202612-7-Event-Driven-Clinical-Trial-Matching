"""The consumer's micro-batch logic with the in-memory store: outcomes, pair changes, idempotence
(a replayed message and a re-run batch change nothing), a later version replaces an earlier one, and the
stored pairs equal a from-scratch evaluation of the last version of every trial."""

from __future__ import annotations

import json

import pytest

from ctm.trialupd.consumer import Consumer, decode_items
from ctm.trialupd.match import TrialEvaluator
from ctm.trialupd.reference import evaluate_from_scratch
from ctm.trialupd.store import MemoryStore

from .conftest import AS_OF, CODE_SETS, TEXTS, WINDOW, message, study


class Topic:
    """Messages with Kafka-like partition / offset (key = nct_id)."""

    def __init__(self):
        self.offsets = [0, 0, 0, 0]

    def rows(self, *msgs):
        out = []
        for m in msgs:
            p = sum(map(ord, m["nct_id"])) % 4
            out.append({"value": json.dumps(m), "partition": p, "offset": self.offsets[p], "kafka_ts": 1_700_000_000_000})
            self.offsets[p] += 1
        return out


@pytest.fixture
def setup(resolver, states):
    def evaluate(bundles):
        ev = TrialEvaluator(bundles, CODE_SETS, AS_OF, WINDOW)
        return [r for st in states for r in ev.evaluate(st)]

    db = MemoryStore()
    return Consumer(resolver, evaluate, db, as_of=AS_OF, log=lambda *_: None), db, Topic()


def _pairs(db, nct):
    return {pid: r for (pid, n), r in db.pairs.items() if n == nct}


def _snapshot(db):
    return (json.dumps(sorted(db.pairs.items()), default=str), json.dumps(sorted(db.versions.items()), default=str),
            len(db.changes))


def test_first_seen_same_as_base_is_stored_without_changes(setup):
    c, db, t = setup
    m = c.process(0, t.rows(message(study())))
    assert m["info"]["outcomes"] == {"same_as_base": 1}
    assert set(_pairs(db, "NCT00000001")) == {"p1", "p2", "p6"}
    assert not db.changes


def test_replayed_message_and_rerun_batch_change_nothing(setup):
    c, db, t = setup
    c.process(0, t.rows(message(study(exc=[TEXTS["exc1"], TEXTS["exc2"], TEXTS["new"]]))))
    before = _snapshot(db)
    m = c.process(1, t.rows(message(study(exc=[TEXTS["exc1"], TEXTS["exc2"], TEXTS["new"]]))))
    assert m["info"]["outcomes"] == {"unchanged": 1} and m["pairs_written"] == 0 and m["pair_changes"] == 0
    assert _snapshot(db) == before
    assert c.process(1, t.rows(message(study(max_age="20 Years"))))["skipped"]    # batch 1 is committed
    assert _snapshot(db) == before


def test_changed_trial_diff_against_base(setup):
    c, db, t = setup
    m = c.process(0, t.rows(message(study(max_age="50 Years"))))       # p1, p2 now too old
    assert m["info"]["outcomes"] == {"changed": 1}
    ch = {(x["patient_id"], x["change"]) for x in db.changes.values()}
    assert ch == {("p1", "removed"), ("p2", "removed")}
    assert set(_pairs(db, "NCT00000001")) == {"p6"}


def test_later_version_replaces_earlier_and_back(setup):
    c, db, t = setup
    a = message(study())
    b = message(study(exc=[TEXTS["exc2"], TEXTS["new"]]))           # CKD exclusion dropped, a new text added
    c.process(0, t.rows(a))
    first = {k: dict(v, batch_id=None) for k, v in db.pairs.items()}
    m = c.process(1, t.rows(b))
    assert m["info"]["outcomes"] == {"changed": 1}
    assert m["info"]["criteria"]["unconverted"] == 1
    p = _pairs(db, "NCT00000001")
    assert p["p2"]["status"] == "possible" and p["p2"]["unconverted"] == 1   # no longer ruled out by CKD
    kinds = {x["patient_id"]: x["change"] for x in db.changes.values() if x["nct_id"] == "NCT00000001"}
    assert kinds == {"p1": "changed", "p2": "changed", "p6": "changed"}
    c.process(2, t.rows(a))
    assert {k: dict(v, batch_id=None) for k, v in db.pairs.items()} == first


def test_last_message_of_a_batch_wins(setup):
    c, db, t = setup
    m = c.process(0, t.rows(message(study(max_age="50 Years")), message(study())))
    outcomes = sorted(x["outcome"] for x in db.log.values())
    assert outcomes == ["same_as_base", "superseded"]
    assert set(_pairs(db, "NCT00000001")) == {"p1", "p2", "p6"}
    assert m["versions_evaluated"] == 1


def test_withdraw_and_leaving_scope_remove_pairs(setup):
    c, db, t = setup
    c.process(0, t.rows(message(study("NCT00000002", conditions=["Hypertension"]))))
    assert m_outcome(db, 0) == ["new"]
    assert set(_pairs(db, "NCT00000002")) == {"p4"}
    c.process(1, t.rows(message(study("NCT00000002", conditions=["Hypertension"]), op="withdraw")))
    assert _pairs(db, "NCT00000002") == {}
    assert [x["change"] for x in db.changes.values() if x["nct_id"] == "NCT00000002"] == ["new", "removed"]
    # a base trial that stops recruiting: its base pairs are removed
    c.process(2, t.rows(message(study(status="ACTIVE_NOT_RECRUITING"))))
    assert m_outcome(db, 2) == ["left_scope"]
    assert {x["patient_id"] for x in db.changes.values() if x["nct_id"] == "NCT00000001"} == {"p1", "p2", "p6"}
    assert _pairs(db, "NCT00000001") == {} and db.versions["NCT00000001"]["in_scope"] is False
    c.process(3, t.rows(message(study(status="COMPLETED"))))
    assert m_outcome(db, 3) == ["unchanged"]


def m_outcome(db, batch_id):
    return sorted(x["outcome"] for x in db.log.values() if x["batch_id"] == batch_id)


def test_out_of_scope_and_bad_messages_are_logged_only(setup):
    c, db, t = setup
    rows = t.rows(message(study("NCT00000003", conditions=["Breast Cancer"])))
    rows.append({"value": "{not json", "partition": 0, "offset": 99, "kafka_ts": None})
    m = c.process(0, rows)
    assert m["info"]["outcomes"] == {"out_of_scope": 1}
    assert sorted(x["outcome"] for x in db.log.values()) == ["bad_message", "out_of_scope"]
    assert not db.pairs and not db.versions


def test_stored_pairs_equal_from_scratch(setup, resolver, states):
    c, db, t = setup
    msgs = [message(study()), message(study("NCT00000002", conditions=["Hypertension"], exc=[TEXTS["new"]])),
            message(study(exc=[TEXTS["exc2"]], min_age="40 Years"))]
    for i, m in enumerate(msgs):
        c.process(i, t.rows(m))
    last = {m["nct_id"]: m for m in msgs}
    bundles = [resolver.resolve(m).to_bundle() for m in last.values()]
    ref = {(r["patient_id"], r["nct_id"]): r for r in evaluate_from_scratch(bundles, states, CODE_SETS, AS_OF, WINDOW)}
    fields = ("version", "status", "blocking", "failed", "pending", "to_confirm", "opaque_pending", "unconverted")
    assert {k: tuple(v[f] for f in fields) for k, v in db.pairs.items()} == \
           {k: tuple(v[f] for f in fields) for k, v in ref.items()}


def test_decode_items_orders_by_offset():
    rows = [{"value": json.dumps({"nct_id": "A"}), "partition": 1, "offset": 5, "kafka_ts": 1},
            {"value": json.dumps({"nct_id": "B"}), "partition": 0, "offset": 9, "kafka_ts": 1},
            {"value": json.dumps({"nct_id": "A"}), "partition": 1, "offset": 2, "kafka_ts": 1}]
    assert [(x["partition"], x["offset"]) for x in decode_items(rows)] == [(0, 9), (1, 2), (1, 5)]


def test_crash_before_commit_writes_nothing_and_rerun_completes(setup):
    c, db, t = setup
    rows = t.rows(message(study(max_age="50 Years")))

    def crash():
        raise SystemExit("killed")

    c.before_commit = crash
    with pytest.raises(SystemExit):
        c.process(0, rows)
    assert not db.pairs and not db.batches and not db.log
    c.before_commit = None
    m = c.process(0, rows)                     # the same batch again, as after a restart
    assert m["info"]["outcomes"] == {"changed": 1} and set(_pairs(db, "NCT00000001")) == {"p6"}
