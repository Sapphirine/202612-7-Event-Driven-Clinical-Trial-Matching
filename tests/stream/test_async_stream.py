"""Asynchronous judging in the stream: requests out, answers back in on the patient's key.

A local bridge answers the judge-request rows of each micro-batch with the deterministic stub
(``ctm.match.judging``) and puts the answers into a later micro-batch (``lag`` batches later, so some
answers arrive after the facts changed and must be dropped as stale). The answer rows the operator
writes are the schedule (patient, bursts applied before, simulated time); the offline replay fed that
schedule (``judge="schedule"``) must produce the same status changes, final pairs and counters.
"""

from __future__ import annotations

import json
from collections import Counter

import pytest

from ctm.match.judging import stub_answer
from ctm.replay.partition import ROW_COLUMNS, Partition
from ctm.replay.rulesets import load_ruleset
from ctm.replay.source import load_patients
from ctm.stream import compare
from ctm.stream.localsim import LocalStream
from ctm.stream.messages import ANSWER, decode, encode_answer
from ctm.stream.processor import unpack_facts

from .test_equivalence import _counters, _stream


def answers_for(rows, seen: set, dup: bool = False) -> list[dict]:
    """The bridge: stub answers (as decoded Kafka messages) for the new requests among ``rows``
    (``dup``: every answer twice in a row)."""
    out = []
    for r in rows:
        if r["kind"] != "judge" or not r.get("payload"):
            continue
        p = json.loads(r["payload"])
        if p["request_id"] in seen:
            continue
        seen.add(p["request_id"])
        a = stub_answer({"request_id": p["request_id"], "patient_id": r["patient_id"], "trial_id": r["nct_id"],
                         "criterion_id": r["criterion_id"], "facts_hash": r["facts_hash"]})
        out += [decode(encode_answer(a)[1])] * (2 if dup else 1)
    return out


def bridged(lag: int, dup: bool = False):
    class Bridged(LocalStream):
        """Each batch: the events test_equivalence sends, plus the answers to requests of ``lag`` batches ago."""

        def __init__(self, *a, **k):
            super().__init__(*a, **k)
            self.queue: list[list[dict]] = []
            self.seen: set = set()

        def boot_rows(self, rows):
            self.queue.append(answers_for(rows, self.seen, dup))

        def run_batch(self, msgs):
            ready = self.queue.pop(0) if len(self.queue) >= lag else []
            out = super().run_batch(list(msgs) + ready)
            self.queue.append(answers_for(out, self.seen, dup))
            return out

    return Bridged


def _async_stream(cfg, dataset, lag: int, dup: bool = False, **kw):
    ls, boot = _stream(cfg, dataset, async_judge=True, stream_cls=bridged(lag, dup), **kw)
    q = ls.queue
    ls.queue = []
    pending = [a for x in q for a in x]
    for _ in range(200):
        if not pending:
            break
        out = LocalStream.run_batch(ls, pending)
        pending = answers_for(out, ls.seen, dup)
        ls.drain()
    return ls, boot


def _schedule(rows, path):
    n = 0
    with open(path, "w", encoding="utf-8") as fh:
        for r in rows:
            if r["kind"] == "answer":
                p = json.loads(r["payload"])
                fh.write(json.dumps({"patient_id": r["patient_id"], "after_bursts": p["after_bursts"], "at": r["ts"],
                                     "grp": p["grp"], "answer": p["answer"]}) + "\n")
                n += 1
    return n


@pytest.mark.parametrize("lag,step_mode,cut", [(1, "session", False), (3, "session", False),
                                               (3, "session", True), (2, "pure", True)])
def test_stream_with_answers_equals_offline_fed_the_same_answers(stream_cfg, stream_dataset, tmp_path, lag,
                                                                step_mode, cut):
    ls, boot = _async_stream(stream_cfg(), stream_dataset, lag, step_mode=step_mode, cut_bursts=cut, seed=5)
    rows = boot + ls.rows
    assert ls.dropped_late == 0
    reqs = [r for r in rows if r["kind"] == "judge"]
    assert reqs and all(r.get("payload") and r.get("data") is not None for r in reqs)
    v = unpack_facts(reqs[0]["data"])
    assert {"as_of", "patient", "items", "n_facts"} <= set(v)
    ans = [r for r in rows if r["kind"] == "answer"]
    outcomes = Counter(r["trigger"] for r in ans)
    assert outcomes["applied"] > 0
    if lag == 3:
        assert outcomes["stale"] > 0
    if cut:
        assert _counters(rows).get("pending_events", 0) > 0
    sched = tmp_path / "schedule.jsonl"
    assert _schedule(rows, sched) == len(ans)

    cfg = stream_cfg(judge="schedule", answer_schedule=str(sched))
    rs = load_ruleset(cfg.rules, cfg.trials, cfg.manifest)
    part = Partition(cfg, rs, load_patients(stream_dataset / "patients"))
    part.run()
    off_rows = [dict(zip(ROW_COLUMNS, r)) for r in part.rows]
    st_changes = [r for r in rows if r["kind"] == "change"]
    rep = compare.compare_all(off_rows, st_changes, None, None)
    assert rep["status_changes"]["identical"], rep["status_changes"]
    assert rep["final_pairs"]["identical"], rep["final_pairs"]
    c = _counters(rows)
    eng = part.eng_b.counters.to_dict()
    for k in ("answers_received", "answers_applied", "answers_stale", "answers_duplicate", "answers_untracked",
              "judge_answers_reused", "judge_requests_repeated", "status_changes", "criterion_evaluations"):
        assert c.get(k, 0) == eng.get(k, 0), (k, c.get(k, 0), eng.get(k, 0))
    assert len(reqs) == eng["judge_requests"]
    # nothing is asked twice; every request got an answer
    rids = [json.loads(r["payload"])["request_id"] for r in reqs]
    assert len(rids) == len(set(rids))
    assert {json.loads(r["payload"])["answer"]["request_id"] for r in ans} == set(rids)


def test_answer_changes_point_to_their_answers(stream_cfg, stream_dataset):
    from ctm.store.sink import change_tuple

    ls, _ = _async_stream(stream_cfg(), stream_dataset, lag=1)
    applied = {(r["patient_id"], json.loads(r["payload"])["answer"]["request_id"]) for r in ls.rows
               if r["kind"] == "answer" and r["trigger"] == "applied"}
    ch = [r for r in ls.rows if r["kind"] == "change" and r["trigger"] == "answer"]
    assert ch
    for r in ch:
        grp, reqs = change_tuple(0, r)[-2:]
        assert grp is not None and reqs
        assert all((r["patient_id"], q) in applied for q in reqs.split("|"))


def test_answers_neither_move_the_watermark_nor_are_late(stream_cfg, stream_dataset):
    """An answer message has no ts: LocalStream (like Spark with a null event time) never drops it."""
    ls, _ = _async_stream(stream_cfg(), stream_dataset, lag=1)
    wm = ls.watermark_ms()
    a = {"kind": ANSWER, "patient_id": "nobody", "criterion_id": "x", "facts_hash": "h", "verdict": "met"}
    LocalStream.run_batch(ls, [a])
    assert ls.watermark_ms() == wm and ls.dropped_late == 0
    st = [r for r in ls.rows if r["kind"] == "stat" and r["patient_id"] == "nobody"]
    assert json.loads(st[-1]["payload"])["c"]["answers_untracked"] == 1


def test_duplicate_answer_messages_change_nothing(stream_cfg, stream_dataset):
    """A bridge that delivers every answer twice (restart between produce and bookkeeping) gives the same
    status changes as one that delivers once; the copies are counted as duplicates (or stale)."""
    once, boot1 = _async_stream(stream_cfg(), stream_dataset, lag=1)
    twice, boot2 = _async_stream(stream_cfg(), stream_dataset, lag=1, dup=True)
    key = lambda r: (r["patient_id"], r["nct_id"], r["ts"], r["from_status"], r["to_status"], r["trigger"])  # noqa
    a = sorted((key(r) for r in boot1 + once.rows if r["kind"] == "change"), key=repr)
    b = sorted((key(r) for r in boot2 + twice.rows if r["kind"] == "change"), key=repr)
    assert a == b
    o1 = Counter(r["trigger"] for r in once.rows if r["kind"] == "answer")
    o2 = Counter(r["trigger"] for r in twice.rows if r["kind"] == "answer")
    assert o2["applied"] == o1["applied"] and o2["duplicate"] > 0
    assert sum(o2.values()) == 2 * sum(o1.values())
