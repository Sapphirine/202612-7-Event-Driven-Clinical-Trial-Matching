"""Batch judge resume for the stream drain (chunk ids, intents, listing lookup, timeouts). Fake API only."""
from __future__ import annotations

import json

import pytest

import ctm.judge.bridge_adapter as ba
from ctm.judge.batch_judge import BatchResumeError
from tests.judge.test_batch_judge import FakeAPI, ledger, make, req

EMPTY = {"n_facts": 0, "items": [], "patient": {"sex": "F", "age_years": 50}}


class Crash(Exception):
    pass


def boom(*_):
    raise Crash()


def files(tmp_path, pattern):
    return sorted((tmp_path / "batches").glob(pattern))


def test_kill_between_intent_and_create(tmp_path):
    api = FakeAPI()
    j = make(tmp_path, api)
    j.before_create = boom
    with pytest.raises(Crash):
        j([req(1), req(2)], chunk_id=7, run="schemaA")
    assert api.created == [] and len(files(tmp_path, "intent-*.json")) == 1
    with pytest.raises(BatchResumeError, match="only"):            # too young to rule out a lagging listing
        make(tmp_path, api)([req(1), req(2)], chunk_id=7, run="schemaA")
    assert api.created == []
    j2 = make(tmp_path, api, abandon_after_s=0)
    out = j2([req(1), req(2)], chunk_id=7, run="schemaA")
    assert len(api.created) == 1 and len(out) == 2 and j2.stats["intents_abandoned"] == 1 and api.listed == 2
    assert not files(tmp_path, "intent-*.json") and len(files(tmp_path, "abandoned-intent-*.json")) == 1
    st = json.loads(files(tmp_path, "msgbatch_*.json")[0].read_text())
    assert st["chunk_key"] == "schemaA:7" and st["run"] == "schemaA" and st["chunk_id"] == 7


def test_kill_between_create_and_file_write_found_through_listing(tmp_path):
    api = FakeAPI(ends_after=1)
    j = make(tmp_path, api)
    j.after_create = boom
    with pytest.raises(Crash):
        j([req(1), req(2)], chunk_id=3, run="s")
    assert len(api.created) == 1 and not files(tmp_path, "msgbatch_*.json")
    # the batch is still running and has the same size: undecidable -> refuse, submit nothing
    with pytest.raises(BatchResumeError, match="Nothing was submitted"):
        make(tmp_path, api)([req(1), req(2)], chunk_id=3, run="s")
    assert len(api.created) == 1
    api.retrieves["msgbatch_fake000"] = 5                 # it ended meanwhile
    j3 = make(tmp_path, api)
    out = j3([req(1), req(2)], chunk_id=3, run="s")
    assert len(api.created) == 1 and len(out) == 2 and j3.stats["intents_adopted"] == 1
    assert len(ledger(tmp_path)) == 2 and not files(tmp_path, "intent-*.json")


def test_listing_failure_refuses_to_resubmit(tmp_path):
    api = FakeAPI()
    j = make(tmp_path, api)
    j.after_create = boom
    with pytest.raises(Crash):
        j([req(1)])
    api.list_fails = True
    with pytest.raises(BatchResumeError, match="could not list"):
        make(tmp_path, api)([req(1)])
    assert len(api.created) == 1


def test_kill_while_polling_then_same_chunk(tmp_path):
    api = FakeAPI(ends_after=3)
    j = make(tmp_path, api)
    j.sleep = boom
    with pytest.raises(Crash):
        j([req(1), req(2)], chunk_id=1, run="s")
    j2 = make(tmp_path, api)
    out = j2([req(1), req(2)], chunk_id=1, run="s")
    assert len(api.created) == 1 and len(out) == 2 and j2.stats["batches_resumed"] == 1
    assert len(ledger(tmp_path)) == 2


@pytest.mark.parametrize("chunk", [5, None])
def test_timeout_returns_what_it_has_and_never_resubmits_in_flight(tmp_path, chunk):
    api = FakeAPI(ends_after=4)
    j = make(tmp_path, api, max_wait_s=-1)              # give up waiting immediately
    reqs = [req(1), req(2), req(3, facts=EMPTY)]
    kw = {"chunk_id": chunk, "run": "s"} if chunk is not None else {}
    out = j(reqs, **kw)
    assert [a["tier"] for a in out] == ["rule"] and len(api.created) == 1      # only the no-facts shortcut
    out = make(tmp_path, api, max_wait_s=-1)(reqs, **kw)                         # still running: nothing new sent
    assert len(out) == 1 and len(api.created) == 1
    out = make(tmp_path, api, max_wait_s=-1)(reqs[:2], **({"chunk_id": 99, "run": "s"} if chunk else {}))
    assert out == [] and len(api.created) == 1                                   # other chunk id: still not resent
    out = make(tmp_path, api)(reqs, **kw)                                        # ended now
    assert sorted(a["tier"] for a in out) == ["cloud", "cloud", "rule"] and len(api.created) == 1
    assert len(ledger(tmp_path)) == 2


def test_at_most_twice_across_resumes(tmp_path):
    api = FakeAPI(fail_ids=("Criterion 1 ",))
    make(tmp_path, api)([req(1)], chunk_id=1, run="s")                           # attempt 1: errored
    j = make(tmp_path, api)
    j.after_create = boom
    with pytest.raises(Crash):
        j([req(1)], chunk_id=1, run="s")                                         # attempt 2 created, file lost
    api.retrieves["msgbatch_fake001"] = 5
    assert make(tmp_path, api)([req(1)], chunk_id=1, run="s") == []              # adopted; errored again
    j4 = make(tmp_path, api)
    assert j4([req(1)], chunk_id=1, run="s") == [] and len(api.created) == 2 and j4.stats["gave_up"] == 1


def test_runs_do_not_collide_and_adapter_needs_run(tmp_path, monkeypatch):
    for k in list(__import__("os").environ):
        if k.startswith("CTM_JUDGE_"):
            monkeypatch.delenv(k)
    api = FakeAPI()
    import ctm.convert.llm as llm
    monkeypatch.setattr(llm, "make_client", lambda: api)
    env = {"CTM_JUDGE_CLOUD": "1", "CTM_JUDGE_MAX_USD": "1", "CTM_JUDGE_LEDGER": str(tmp_path / "ledger.jsonl"),
           "CTM_JUDGE_BATCH_DIR": str(tmp_path / "batches"), "CTM_JUDGE_CACHE": str(tmp_path / "cache.sqlite"),
           "CTM_JUDGE_BATCH_POLL_S": "0"}
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(ba, "_BATCH", None)
    with pytest.raises(ba.ConfigError, match="CTM_JUDGE_RUN"):
        ba.judge_batch([req(1)], chunk_id=1)
    assert api.created == []
    import inspect
    assert "chunk_id" in inspect.signature(ba.judge_batch).parameters               # the drain's detection

    monkeypatch.setenv("CTM_JUDGE_RUN", "schemaA")
    monkeypatch.setattr(ba, "_BATCH", None)
    a = ba.judge_batch([req(1), req(2)], chunk_id=1)
    monkeypatch.setenv("CTM_JUDGE_RUN", "schemaB")
    monkeypatch.setattr(ba, "_BATCH", None)
    b = ba.judge_batch([req(3), req(4)], chunk_id=1)                                 # same chunk id, other run
    assert len(a) == len(b) == 2 and len(api.created) == 2
    keys = sorted(json.loads(p.read_text())["chunk_key"] for p in (tmp_path / "batches").glob("msgbatch_*.json"))
    assert keys == ["schemaA:1", "schemaB:1"]
    # repeat after completion: costs nothing, submits nothing (cache); the same questions in run B reuse A's answers
    n_led = len(ledger(tmp_path))
    again = ba.judge_batch([req(3), req(4)], chunk_id=1)
    reuse = ba.judge_batch([req(1), req(2)], chunk_id=2)
    assert {x["tier"] for x in again + reuse} == {"cache"} and len(api.created) == 2 and len(ledger(tmp_path)) == n_led
    monkeypatch.setattr(ba, "_BATCH", None)
