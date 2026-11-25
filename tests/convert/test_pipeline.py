"""Pipeline tests with a fake Anthropic client (no network)."""
from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from ctm.convert.llm import BudgetExceeded, SpendGuard, cost_usd, parse_json_object, request_params, usage_dict
from ctm.convert.pipeline import Converter, RunConfig, WorkItem, pack_requests, read_done
from ctm.convert.prompt import system_prompt
from ctm.rules import validate_criterion



def _msg(text: str, inp=100, out=50, cr=0, cw=0):
    return SimpleNamespace(content=[SimpleNamespace(type="text", text=text)], stop_reason="end_turn",
                           usage={"input_tokens": inp, "output_tokens": out, "cache_read_input_tokens": cr,
                                  "cache_creation_input_tokens": cw})


class FakeMessages:
    def __init__(self, answer_fn):
        self.answer_fn = answer_fn
        self.calls = []
        self.batches = FakeBatches(self)

    def create(self, **params):
        self.calls.append(params)
        return self.answer_fn(params)


class FakeBatches:
    def __init__(self, parent):
        self.parent = parent
        self.created = []

    def create(self, requests):
        self.created.append(requests)
        return SimpleNamespace(id="msgbatch_test")

    def retrieve(self, bid):
        return SimpleNamespace(processing_status="ended", request_counts={}, ended_at="x")

    def results(self, bid):
        for r in self.created[-1]:
            m = self.parent.answer_fn(r["params"])
            yield SimpleNamespace(custom_id=r["custom_id"], result=SimpleNamespace(type="succeeded", message=m))


class FakeClient:
    def __init__(self, answer_fn):
        self.messages = FakeMessages(answer_fn)


def _items(n=3, trial="NCT00000001"):
    return [WorkItem(f"h{i}", f"criterion {i}", "inclusion", trial, "t", ["Diabetes"], ["pilot"]) for i in range(n)]


def _cfg(cat):
    return RunConfig(model="claude-sonnet-5-5", system_text=system_prompt(cat.render()), prefix_tokens=5000,
                     per_request=10, max_tokens=2000, workers=1)


def test_pack_requests_keeps_trials_together():
    items = _items(4, "NCT1") + _items(8, "NCT2") + _items(23, "NCT3")
    for i, it in enumerate(items):
        it.text_hash = f"x{i}"
    chunks = pack_requests(items, 10)
    assert [len(c) for c in chunks] == [4, 8, 10, 10, 3]
    assert {it.nct_id for it in chunks[1]} == {"NCT2"}
    assert sum(len(c) for c in chunks) == len(items)


def test_ordinary_run_writes_valid_records_and_repairs(cat, tmp_path):
    t2 = cat.find("cond", "Type 2 diabetes")

    def answer(params):
        user = params["messages"][0]["content"]
        if user.startswith("Your earlier answers"):
            return _msg(json.dumps({"results": [{"id": 1, "status": "rule",
                                                 "expr": {"type": "condition", "ref": t2, "name": "Type 2 diabetes", "state": "ever",
                                                          "lookback_days": 90}, "reason": "fixed"}]}))
        return _msg("```json\n" + json.dumps({"results": [
            {"id": 1, "status": "rule", "expr": {"type": "condition", "ref": t2, "name": "Type 2 diabetes", "lookback_days": 90}},
            {"id": 2, "status": "not_patient", "reason": "consent"},
            {"id": 3, "status": "unobservable", "missing": ["ECOG"]},
        ]}) + "\n```", cw=5000)

    fake = FakeClient(answer)
    guard = SpendGuard(tmp_path / "ledger.jsonl", 1.0)
    out = tmp_path / "converted.jsonl"
    conv = Converter(cat, _cfg(cat), guard, out, lambda: fake, log=lambda m: None)
    conv.run_ordinary(_items())
    done = read_done(out)
    assert set(done) == {"h0", "h1", "h2"}
    r0 = done["h0"]
    assert r0["status"] == "rule" and r0["repair_rounds"] == 1 and not r0["valid_first"] and not r0["fallback"]
    assert r0["expr"]["codes"] == ["SNOMED:44054006", "SNOMED:90781000119102"]
    assert done["h2"]["missing_concepts"] == ["ECOG"]
    # every record becomes a valid criterion
    for i, h in enumerate(("h0", "h1", "h2"), 1):
        rec = {"criterion_id": f"NCT00000001:inc:{i}", "text": done[h]["text"], "status": done[h]["status"]}
        if done[h]["status"] == "rule":
            rec["expr"] = done[h]["expr"]
        assert validate_criterion(rec) == []
    # ledger has two priced calls; thinking is off; system prompt cached
    led = [json.loads(x) for x in (tmp_path / "ledger.jsonl").read_text().splitlines()]
    assert len(led) == 2 and led[1]["purpose"].endswith(":repair")
    p = fake.messages.calls[0]
    assert p["thinking"] == {"type": "between_tools"}
    assert p["system"][0]["cache_control"] == {"type": "ephemeral"}
    # resume: nothing left to do, no new calls
    n_calls = len(fake.messages.calls)
    conv.run_ordinary(_items())
    assert len(fake.messages.calls) == n_calls


def test_failed_repair_falls_back_to_text(cat, tmp_path):
    def answer(params):
        return _msg(json.dumps({"results": [{"id": 1, "status": "rule", "expr": {"type": "condition", "ref": "C999"}}]}))

    fake = FakeClient(answer)
    conv = Converter(cat, _cfg(cat), SpendGuard(tmp_path / "l.jsonl", 1.0), tmp_path / "c.jsonl", lambda: fake,
                     log=lambda m: None)
    conv.run_ordinary(_items(1))
    r = read_done(tmp_path / "c.jsonl")["h0"]
    assert r["status"] == "text" and r["fallback"] and r["text_depends_on"] == ["*"]
    assert any("unknown catalogue id" in e for e in r["final_errors"])


def test_spend_guard_blocks_before_calling(cat, tmp_path):
    fake = FakeClient(lambda p: pytest.fail("must not be called"))
    guard = SpendGuard(tmp_path / "l.jsonl", 0.001)
    conv = Converter(cat, _cfg(cat), guard, tmp_path / "c.jsonl", lambda: fake, log=lambda m: None)
    with pytest.raises(BudgetExceeded):
        conv.run_ordinary(_items(2))
    assert fake.messages.calls == []


def test_batch_run_collects_and_records_batch_price(cat, tmp_path):
    def answer(params):
        return _msg(json.dumps({"results": [{"id": i, "status": "not_patient"} for i in range(1, 4)]}), cr=4000)

    fake = FakeClient(answer)
    guard = SpendGuard(tmp_path / "l.jsonl", 5.0)
    conv = Converter(cat, _cfg(cat), guard, tmp_path / "c.jsonl", lambda: fake, log=lambda m: None)
    conv.run_batch(_items(3), tmp_path / "batches.json", poll_s=0)
    done = read_done(tmp_path / "c.jsonl")
    assert len(done) == 3 and all(r["mode"] == "batch" for r in done.values())
    led = [json.loads(x) for x in (tmp_path / "l.jsonl").read_text().splitlines()]
    assert led[0]["mode"] == "batch"
    assert led[0]["usd"] == pytest.approx(cost_usd("claude-sonnet-5-5", led[0]["usage"], batch=True))
    state = json.loads((tmp_path / "batches.json").read_text())
    assert state["batches"][0]["collected"] is True
    conv.run_batch(_items(3), tmp_path / "batches.json", poll_s=0)  # resume: nothing new submitted
    assert len(fake.messages.batches.created) == 1


def test_prices_and_usage():
    u = usage_dict({"input_tokens": 1000, "output_tokens": 100, "cache_read_input_tokens": 10000,
                    "cache_creation_input_tokens": 0})
    assert cost_usd("claude-sonnet-5-5", u) == pytest.approx((1000 * 2 + 100 * 10 + 10000 * 0.1) / 1e6)
    assert cost_usd("claude-sonnet-5-5", u, batch=True) == pytest.approx(cost_usd("claude-sonnet-5-5", u) / 2)
    u2 = usage_dict({"input_tokens": 0, "output_tokens": 0, "cache_creation_input_tokens": 100,
                     "cache_creation": {"ephemeral_1h_input_tokens": 100, "ephemeral_5m_input_tokens": 0}})
    assert cost_usd("claude-sonnet-5-5", u2) == pytest.approx(100 * 4.0 / 1e6)


def test_parse_json_and_params():
    assert parse_json_object('```json\n{"a": 1}\n```') == {"a": 1}
    assert parse_json_object('Here: {"a": 2} done') == {"a": 2}
    assert parse_json_object("nope") is None
    p = request_params("claude-sonnet-5-5", "sys", "user", 100, ttl="1h")
    assert p["system"][0]["cache_control"] == {"type": "ephemeral", "ttl": "1h"}
    assert p["thinking"] == {"type": "between_tools"}


def test_make_client_ignores_shell_base_url(monkeypatch):
    import ctm.convert.llm as llm
    monkeypatch.setenv("ANTHROPIC_BASE_URL", "http://example.invalid")
    monkeypatch.setattr(llm, "load_env_file", lambda path=None: {"ANTHROPIC_API_KEY": "sk-test-not-real"})
    c = llm.make_client()
    assert str(c.base_url).rstrip("/") == "https://api.anthropic.com"


def test_parse_json_takes_the_last_complete_results_object():
    t = ('{"results":[{"id":1,"status":"or_placeholder"}]}\n\nCorrection - here is the complete output:\n\n'
         '{"results":[{"id":1,"status":"human"}]}')
    assert parse_json_object(t) == {"results": [{"id": 1, "status": "human"}]}


class MultiBatches:
    """Fake Batch API with distinct ids; every batch ends at once."""

    def __init__(self, answer_fn):
        self.answer_fn = answer_fn
        self.created = {}

    def create(self, requests):
        bid = f"msgbatch_{len(self.created):03d}"
        self.created[bid] = requests
        return SimpleNamespace(id=bid)

    def retrieve(self, bid):
        return SimpleNamespace(processing_status="ended", ended_at="x",
                               request_counts=SimpleNamespace(succeeded=len(self.created[bid])))

    def results(self, bid):
        for r in self.created[bid]:
            yield SimpleNamespace(custom_id=r["custom_id"],
                                  result=SimpleNamespace(type="succeeded", message=self.answer_fn(r["params"])))


def test_pipelined_batches_respect_guard_and_resume(cat, tmp_path):
    def answer(params):
        n = params["messages"][0]["content"].count("\n") - 1
        return _msg(json.dumps({"results": [{"id": i, "status": "not_patient"} for i in range(1, 12)]}), cr=4000)

    batches = MultiBatches(answer)
    fake = SimpleNamespace(messages=SimpleNamespace(batches=batches, create=lambda **p: pytest.fail("no ordinary")))
    items = []
    for t in range(6):
        items += [WorkItem(f"h{t}-{i}", f"criterion {t} {i}", "inclusion", f"NCT0000000{t}", "t", [], ["x"])
                  for i in range(5)]
    cfg = _cfg(cat)
    cfg.per_request = 5
    guard = SpendGuard(tmp_path / "l.jsonl", 0.25)      # room for only a few requests' worst case at a time
    conv = Converter(cat, cfg, guard, tmp_path / "c.jsonl", lambda: fake, log=lambda m: None)
    conv.run_batch_pipelined(items, tmp_path / "b.json", poll_s=0, max_requests=2, min_requests=1)
    done = read_done(tmp_path / "c.jsonl")
    assert len(done) == 30 and len(batches.created) == 3          # 6 requests, at most 2 per batch
    assert guard.total() <= 0.25
    led = [json.loads(x) for x in (tmp_path / "l.jsonl").read_text().splitlines()]
    assert len(led) == 6
    # resume: nothing new is submitted or booked
    conv.run_batch_pipelined(items, tmp_path / "b.json", poll_s=0, max_requests=2, min_requests=1)
    assert len(batches.created) == 3
    assert len((tmp_path / "l.jsonl").read_text().splitlines()) == 6
