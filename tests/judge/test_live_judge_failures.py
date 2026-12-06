"""The live demo judge when the API fails mid-run: retries, released questions, stop reasons, ledger, status.

The real ``CloudAsker`` (spend guard and ledger included) runs against a fake SDK client that raises the
installed SDK's own exception classes on chosen calls. No network, no key, no cost.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import anthropic
import httpx2
import pytest

from ctm.judge.live import (LIVE_TIMEOUT_S, CapReached, LiveJudge, LiveJudgeConfig, classify_error, make_asker,
                            read_status, short_error)

FACTS = {"n_facts": 1,
         "items": [{"key": "cond:SNOMED:1", "kind": "condition", "display": "x", "periods": [["2017-01-01", None]]}]}
REQ = httpx2.Request("POST", "https://api.invalid/v1/messages")
FAKE_KEY = "sk-" + "ant-api03-" + "NOTAREALKEY" * 2   # built in parts so secret scanners do not flag it


def req(cid="N1:inc:1", h="h1"):
    return {"request_id": f"r-{cid}-{h}", "patient_id": "p1", "trial_id": cid.split(":")[0], "criterion_id": cid,
            "criterion_text": "some text", "criterion_kind": "inclusion", "ts": 0, "facts_hash": h, "facts": FACTS}


def status_error(cls, code, headers=None, message="short message"):
    resp = httpx2.Response(code, request=REQ, headers=headers or {})
    return cls(f"Error code: {code}", response=resp, body={"type": "error", "error": {"type": "x", "message": message}})


def reply(text='{"verdict": "met", "confidence": 0.9, "evidence": "e"}', stop="end_turn"):
    content = [SimpleNamespace(type="text", text=text)] if text is not None else []
    return SimpleNamespace(content=content, stop_reason=stop,
                           usage={"input_tokens": 650, "output_tokens": 320, "cache_read_input_tokens": 770})


class FakeSDK:
    """``messages.create`` takes the next item of a script: an exception is raised, a reply is returned."""

    def __init__(self, script):
        self.script = list(script)
        self.calls = 0
        self.messages = self

    def create(self, **params):
        self.calls += 1
        item = self.script.pop(0) if self.script else reply()
        if isinstance(item, BaseException):
            raise item
        return item


def setup(tmp_path, script, **kw):
    sdk = FakeSDK(script)
    ledger = tmp_path / "ledger.jsonl"
    asker = make_asker("live", 0.50, ledger=ledger, client_factory=lambda: sdk)
    t, slept = [1000.0], []

    def sleep(s):
        slept.append(round(s, 3))
        t[0] += s

    cfg = LiveJudgeConfig(mode="live", status_path=tmp_path / "status.json", asked_path=tmp_path / "asked.jsonl",
                          **kw)
    lj = LiveJudge(None, None, "topic", asker, cfg, clock=lambda: t[0], sleep=sleep, log=lambda m: None)
    return lj, sdk, ledger, slept, t


def ledger_rows(ledger):
    return [json.loads(x) for x in ledger.read_text().splitlines()] if ledger.exists() else []


def test_the_sdk_does_not_retry_for_this_worker(tmp_path):
    from ctm.convert.llm import SpendGuard
    from ctm.judge.live import CloudAsker

    a = CloudAsker(SpendGuard(tmp_path / "ledger.jsonl", 0.0))
    # the SDK client is built on the first call only; its options: one attempt, 30 s
    assert a.client._factory.keywords == {"timeout": LIVE_TIMEOUT_S, "max_retries": 0}
    assert a.client._client is None


@pytest.mark.parametrize("err,kind", [
    (status_error(anthropic.RateLimitError, 429), "transient"),
    (status_error(anthropic.InternalServerError, 500), "transient"),
    (status_error(anthropic.OverloadedError, 529), "transient"),
    (status_error(anthropic.RequestTimeoutError, 408), "transient"),
    (anthropic.APIConnectionError(request=REQ), "transient"),
    (anthropic.APITimeoutError(request=REQ), "transient"),
    (status_error(anthropic.AuthenticationError, 401), "fatal"),
    (status_error(anthropic.PermissionDeniedError, 403), "fatal"),
    (SystemExit("ANTHROPIC_API_KEY missing in .env"), "fatal"),
    (status_error(anthropic.BadRequestError, 400), "question"),
    (status_error(anthropic.InternalServerError, 500, {"x-should-retry": "false"}), "question"),
    (ValueError("something else"), "question"),
])
def test_errors_are_sorted_like_the_sdk_sorts_them(err, kind):
    assert classify_error(err) == kind


def test_a_transient_error_is_retried_with_backoff_and_only_the_reply_is_billed(tmp_path):
    lj, sdk, ledger, slept, _ = setup(tmp_path, [status_error(anthropic.RateLimitError, 429, {"retry-after": "3"}),
                                                 status_error(anthropic.OverloadedError, 529), reply()])
    (a,) = lj._judge_one([req()])
    assert a["verdict"] == "met" and sdk.calls == 3
    assert slept == [3.0, 2.0]                               # the API's retry-after, then 1 s x 2
    assert lj.stats["retries"] == 2 and lj.stats["errors"] == 2 and lj.stats["model_calls"] == 1
    rows = ledger_rows(ledger)
    assert len(rows) == 1 and lj.spent == pytest.approx(rows[0]["usd"]) and lj.spent > 0
    st = read_status(tmp_path / "status.json")
    assert st["errors"] == 2 and st["last_error"]["class"] == "OverloadedError"
    assert st["last_error"]["message"] == "HTTP 529: short message" and st["phase"] == "answering"


def test_a_long_retry_after_is_cut_short(tmp_path):
    lj, sdk, *_, slept, _t = setup(tmp_path, [status_error(anthropic.RateLimitError, 429, {"retry-after": "600"})])
    lj._judge_one([req()])
    assert slept == [10.0]


@pytest.mark.parametrize("err", [anthropic.APIConnectionError(request=REQ), anthropic.APITimeoutError(request=REQ),
                                 status_error(anthropic.InternalServerError, 500),
                                 status_error(anthropic.OverloadedError, 529),
                                 status_error(anthropic.RateLimitError, 429)])
def test_a_question_that_keeps_failing_is_left_pending_and_nothing_is_billed(tmp_path, err):
    lj, sdk, ledger, slept, t = setup(tmp_path, [err] * 3)
    assert lj._judge_one([req()]) == []
    assert sdk.calls == 3 and len(slept) == 2 and lj.stats["released"] == 1 and lj.stats["model_calls"] == 0
    assert ledger_rows(ledger) == [] and lj.spent == 0.0
    k = ("N1:inc:1", "h1")
    assert k not in lj.asked and lj._skip(k)                 # open again, after a cool-down
    t[0] += lj.cfg.retry_cooldown_s + 1
    assert not lj._skip(k)
    lines = [json.loads(x) for x in (tmp_path / "asked.jsonl").read_text().splitlines()]
    assert [x["how"] for x in lines] == ["model", "released"]
    lj2, *_ = setup(tmp_path, [])
    assert k not in lj2.asked                                # also open for a restarted worker
    (a,) = lj._judge_one([req()])                            # the API is back: answered
    assert a["verdict"] == "met" and len(ledger_rows(ledger)) == 1


def test_an_authentication_error_stops_the_worker_with_a_clear_reason(tmp_path):
    err = status_error(anthropic.AuthenticationError, 401, message=f"invalid x-api-key {FAKE_KEY}")
    lj, sdk, ledger, slept, _ = setup(tmp_path, [err, reply()])
    with pytest.raises(CapReached):
        lj._judge_one([req()])
    assert sdk.calls == 1 and slept == []                    # no retry, no loop
    assert "AuthenticationError" in lj.stop_reason and "ANTHROPIC_API_KEY" in lj.stop_reason
    assert ledger_rows(ledger) == []
    text = (tmp_path / "status.json").read_text()
    assert "NOTAREALKEY" not in text and "[masked]" in text and "x-api-key" in text


def test_a_missing_key_stops_the_worker(tmp_path):
    lj, *_ = setup(tmp_path, [])

    def no_key():
        raise SystemExit("ANTHROPIC_API_KEY missing in .env")

    lj.asker.client._factory = no_key
    with pytest.raises(CapReached):
        lj._judge_one([req()])
    assert "SystemExit" in lj.stop_reason and "missing in .env" in lj.stop_reason


def test_one_bad_question_is_skipped_and_the_worker_goes_on(tmp_path):
    lj, sdk, ledger, slept, _ = setup(tmp_path, [status_error(anthropic.BadRequestError, 400), reply()])
    assert lj._judge_one([req(h="bad")]) == []
    assert ("N1:inc:1", "bad") in lj.asked and slept == []    # not retried, not asked again
    (a,) = lj._judge_one([req(h="good")])
    assert a["verdict"] == "met" and lj.stop_reason is None and lj.stats["errors"] == 1
    assert len(ledger_rows(ledger)) == 1


def test_many_refused_requests_in_a_row_stop_the_worker(tmp_path):
    lj, *_ = setup(tmp_path, [status_error(anthropic.NotFoundError, 404)] * 5)
    for i in range(4):
        assert lj._judge_one([req(h=f"x{i}")]) == []
    with pytest.raises(CapReached):
        lj._judge_one([req(h="x4")])
    assert "5 calls in a row failed" in lj.stop_reason and "NotFoundError" in lj.stop_reason


@pytest.mark.parametrize("msg,stop", [(reply('{"verdict": "me', "max_tokens"), "max_tokens"),
                                      (reply(None, "refusal"), "refusal")])
def test_an_unusable_reply_is_billed_counted_and_not_asked_again(tmp_path, msg, stop):
    lj, sdk, ledger, *_ = setup(tmp_path, [msg])
    assert lj._judge_one([req()]) == []
    rows = ledger_rows(ledger)
    assert len(rows) == 1 and lj.spent == pytest.approx(rows[0]["usd"]) and lj.spent > 0   # billed: counted
    assert lj.stats["unparseable"] == 1 and lj.stats["model_calls"] == 1 and ("N1:inc:1", "h1") in lj.asked
    assert lj.last_error["class"] == "Unparseable" and stop in lj.last_error["message"]


class OneQuestionDrain:
    """Two pending background questions, enough to run ``LiveJudge.run`` for a few rounds."""

    def __init__(self, lj, rows):
        self.lj, self.rows, self.stats, self.producer = lj, rows, {"answers_stored": 0}, self
        self.judged = []

    def flush(self, timeout=None):
        return 0

    def _q(self, sql, params=()):
        if "to_regclass" in sql:
            return [(False,)]
        if "ORDER BY (l.patient_id = ANY(%s)), p.blocking" in sql:
            return list(self.rows)
        if "max(sim_ts)" in sql or "view_status IS NULL" in sql:
            return []
        if "FROM judge_tasks t LEFT JOIN criteria" in sql:
            return [(r[1], r[3], None, "inclusion", "text") for r in self.rows]
        raise AssertionError(sql)

    def _ensure_tasks(self, rows):
        pass

    def _request(self, k, r, fz, kind, text):
        return req(k[0], k[1])

    def _new_chunk(self, keys, reqs):
        return 1

    def _judge_chunk(self, cid, reqs):
        for a in self.lj._judge_one(reqs):
            self.judged.append(a["criterion_id"])
            self.stats["answers_stored"] += 1


def test_a_failing_question_does_not_end_the_run(tmp_path):
    lj, sdk, *_ = setup(tmp_path, [ValueError("unexpected"), reply()])
    rows = [(f"p{i}", f"N{i}:inc:1", f"N{i}", "h", f"r{i}", "inclusion", 0, 1, "possible", None, None) for i in (1, 2)]
    lj.drain = OneQuestionDrain(lj, rows)
    lj.count_pending = lambda: 2
    rounds = iter(range(3))
    st = lj.run(should_stop=lambda: next(rounds, None) is None)
    assert lj.drain.judged == ["N2:inc:1"] and st["errors"] == 1 and st["last_error"]["class"] == "ValueError"
    assert st["stop_reason"] == "stop requested"


def test_a_crash_outside_the_calls_is_written_to_the_status_file(tmp_path):
    lj, *_ = setup(tmp_path, [])

    def broken():
        raise RuntimeError("database went away")

    lj.step = broken
    lj.count_pending = lambda: 0
    with pytest.raises(RuntimeError):
        lj.run()
    st = read_status(tmp_path / "status.json")
    assert st["stopped"] is True and "RuntimeError" in st["stop_reason"]


def test_the_short_error_masks_anything_like_a_key():
    e = RuntimeError(f"failed with {FAKE_KEY} in it\nsecond line")
    assert short_error(e) == "failed with [masked] in it second line"
