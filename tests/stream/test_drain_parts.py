"""Pieces of the batch drain that need no database: fact-view requests to the operator, the latest-request
rows of the sink, and the stub batch judge."""

from __future__ import annotations

import json

from ctm.match.judging import stub_judge_batch, stub_verdict
from ctm.store.sink import latest_tuples, view_tuples
from ctm.stream.localsim import LocalStream
from ctm.stream.messages import decode, encode_view_request
from ctm.stream.processor import Envelope, unpack_facts

from .test_equivalence import _stream


def test_view_requests_answer_from_state_and_change_nothing(stream_cfg, stream_dataset):
    ls, boot = _stream(stream_cfg(), stream_dataset, async_judge=True)
    reqs = [r for r in boot + ls.rows if r["kind"] == "judge"]
    # the newest request per (patient, criterion)
    latest = {}
    for r in reqs:
        latest[(r["patient_id"], r["criterion_id"])] = r
    before = dict(ls.state)
    msgs = [decode(encode_view_request(r["patient_id"], r["criterion_id"], r["facts_hash"], r["ts"])[1])
            for r in latest.values()]
    msgs.append(decode(encode_view_request(next(iter(latest.values()))["patient_id"], "NOPE:inc:1", "x", None)[1]))
    out = LocalStream.run_batch(ls, msgs)
    views = [r for r in out if r["kind"] == "view"]
    assert len(views) == len(msgs)
    st = {r["trigger"] for r in views}
    assert "current" in st and "untracked" in st
    for r in views:
        if r["trigger"] == "current":
            v = unpack_facts(r["data"])
            assert {"as_of", "items", "n_facts"} <= set(v)
        else:
            assert r.get("data") is None
    # no state change: same blobs, no change rows, no new requests
    assert [r for r in out if r["kind"] in ("change", "judge", "answer")] == []
    for pid, packed in before.items():
        assert Envelope.unpack(ls.state[pid]).blob == Envelope.unpack(packed).blob
    vt = view_tuples(out)
    assert len(vt) == len({(r["criterion_id"], r["facts_hash"]) for r in views})


def test_latest_tuples_keep_the_newest_row_per_patient_and_criterion():
    rows = [{"kind": "judge", "patient_id": "p", "criterion_id": "c", "nct_id": "N", "src": "i", "seq": 3, "ts": 10,
             "facts_hash": "h1", "trigger": "event", "payload": json.dumps({"request_id": "r1"})},
            {"kind": "judge", "patient_id": "p", "criterion_id": "c", "nct_id": "N", "src": "t", "seq": 0, "ts": 20,
             "facts_hash": "h2", "trigger": "timer", "payload": json.dumps({"request_id": "r2"})},
            {"kind": "judge", "patient_id": "q", "criterion_id": "c", "nct_id": "N", "src": "i", "seq": 1, "ts": 5,
             "facts_hash": "h3", "trigger": "event"}]  # sync row: no payload, not a request
    out = latest_tuples(7, rows)
    assert len(out) == 1 and out[0][3] == "h2" and out[0][4] == "r2" and out[0][8] == 7


def test_criterion_order_given_and_likely_rule_out():
    from ctm.stream.drain import criterion_order

    items = [("N:inc:2", "inclusion", 3), ("N:exc:10", "exclusion", 0), ("N:exc:3", "exclusion", 5),
             ("N:inc:1", "inclusion", 0), ("N:inc:10", "inclusion", 1)]
    given = sorted(items, key=lambda x: criterion_order(x[0], x[1], x[2], "given"))
    assert [x[0] for x in given] == ["N:inc:1", "N:inc:2", "N:inc:10", "N:exc:3", "N:exc:10"]
    prior = sorted(items, key=lambda x: criterion_order(x[0], x[1], x[2], "likely-rule-out"))
    assert [x[0] for x in prior] == ["N:exc:3", "N:inc:1", "N:inc:2", "N:inc:10", "N:exc:10"]


def test_stub_batch_judge_reorders_and_leaves_some_pending():
    reqs = [{"request_id": str(i), "patient_id": "p", "trial_id": "N", "criterion_id": f"c{i}", "facts_hash": "h"}
            for i in range(400)]
    a = stub_judge_batch(reqs, chunk_id=1)
    assert 0 < len(reqs) - len(a) < 60
    assert [x["criterion_id"] for x in a] != [r["criterion_id"] for r in reqs if r["criterion_id"] in
                                              {x["criterion_id"] for x in a}]
    assert all(x["verdict"] == stub_verdict(x["criterion_id"], "h") for x in a)
    b = stub_judge_batch(reqs, chunk_id=2)
    assert {x["criterion_id"] for x in a} != {x["criterion_id"] for x in b}
