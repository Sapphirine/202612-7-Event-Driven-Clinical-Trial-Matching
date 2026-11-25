"""The bridge adapter (ctm.judge.bridge_adapter) with fake clients only: no network, no model."""
from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

import ctm.judge.bridge_adapter as ba
from ctm.convert.llm import SpendGuard
from ctm.judge.clients import CloudClient, ModelReply
from ctm.stream.bridge import ANSWER_STORE, load_judge

FACTS = {"n_facts": 2, "items": [{"key": "cond:SNOMED:1", "kind": "condition", "display": "x",
                                  "periods": [["2020-01-01T00:00:00Z", None]]}],
         "patient": {"sex": "F", "age_years": 50}, "as_of": "2026-01-01T00:00:00Z"}
EMPTY = {"n_facts": 0, "items": [], "patient": {"sex": "F", "age_years": 50}}


def breq(cid, kind="exclusion", fh="h1", facts=FACTS, to_confirm=None, text=None):
    """A request exactly as ctm.stream.bridge builds it."""
    return {"request_id": f"r-{cid}", "patient_id": "p1", "trial_id": "NCT1", "criterion_id": cid,
            "criterion_text": text or f"Criterion text {cid}", "criterion_kind": kind, "ts": 1_700_000_000, "facts_hash": fh,
            "facts": facts, "pair_blocking": 0, "pair_to_confirm": to_confirm}


class FakeLocal:
    def __init__(self, verdicts):
        self.verdicts = verdicts     # criterion_id -> verdict
        self.calls = []

    def ask_many(self, reqs, concurrency=4, **kw):
        self.calls += [r.criterion_id for r in reqs]
        return [ModelReply(self.verdicts[r.criterion_id], 0.8, "local", 100.0, model="qwen",
                           signal={"p_verdict": 0.97}) for r in reqs]


class FakeCloud:
    def __init__(self, verdict="not_met"):
        self.verdict = verdict
        self.calls = []

    def ask(self, req):
        self.calls.append(req.criterion_id)
        return ModelReply(self.verdict, 0.9, "cloud", 900.0, cost_usd=0.002, model="claude-sonnet-5-5")


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def cfg(**kw):
    c = ba.AdapterConfig(cache="none")
    for k, v in kw.items():
        setattr(c, k, v)
    return c


def test_default_config_is_local_only_and_cloud_needs_a_limit(tmp_path):
    c = ba.AdapterConfig.from_env({})
    assert c.local and not c.cloud and c.max_usd is None and c.escalate == "rule_out"
    with pytest.raises(ba.ConfigError):
        ba.AdapterConfig.from_env({"CTM_JUDGE_CLOUD": "1"})
    with pytest.raises(ba.ConfigError):
        ba.AdapterConfig.from_env({"CTM_JUDGE_LOCAL": "0"})
    with pytest.raises(ba.ConfigError):
        ba.AdapterConfig.from_env({"CTM_JUDGE_LOCAL_URL": "http://example.com:11434"})
    c = ba.AdapterConfig.from_env({"CTM_JUDGE_CLOUD": "1", "CTM_JUDGE_MAX_USD": "5", "CTM_JUDGE_CLOUD_PER_HOUR": "30"})
    assert c.cloud and c.max_usd == 5.0 and c.cloud_per_hour == 30
    f = tmp_path / "judge.json"
    f.write_text(json.dumps({"cloud": True, "max_usd": 2.5, "on_cloud_skip": "unknown"}), encoding="utf-8")
    c = ba.AdapterConfig.from_env({"CTM_JUDGE_CONFIG": str(f)})
    assert c.cloud and c.max_usd == 2.5 and c.on_cloud_skip == "unknown"


def test_local_only_never_touches_the_cloud():
    local = FakeLocal({"c1": "met", "c2": "not_met"})
    j = ba.build(cfg(), local=local, cloud=FakeCloud(), log=lambda s: None)   # cloud given but switched off
    ans = {a["criterion_id"]: a for a in j([breq("c1"), breq("c2", kind="inclusion")])}
    assert ans["c1"]["tier"] == "local" and ans["c1"]["verdict"] == "met"
    assert ans["c2"]["tier"] == "local" and j.service.cloud is None
    for a in ans.values():
        assert set(ANSWER_STORE) <= set(a) and {"criterion_id", "facts_hash"} <= set(a)


def test_cloud_rechecks_only_rule_outs_and_shortcuts():
    local = FakeLocal({"exc_met": "met", "exc_no": "not_met", "inc_no": "not_met", "inc_met": "met"})
    cloud = FakeCloud("not_met")
    j = ba.build(cfg(cloud=True, max_usd=1.0), local=local, cloud=cloud, log=lambda s: None)
    reqs = [breq("exc_met"), breq("exc_no"), breq("inc_no", kind="inclusion"), breq("inc_met", kind="inclusion"),
            breq("empty", facts=EMPTY), breq("noview", facts=None)]
    ans = {a["criterion_id"]: a for a in j(reqs)}
    assert sorted(cloud.calls) == ["exc_met", "inc_no"]            # the two answers that would rule out
    assert ans["exc_met"]["tier"] == "cloud" and ans["exc_met"]["verdict"] == "not_met"
    assert ans["exc_no"]["tier"] == "local" and ans["inc_met"]["tier"] == "local"
    assert ans["empty"]["tier"] == "rule" and ans["empty"]["verdict"] == "not_met"   # no-facts shortcut
    assert ans["noview"]["tier"] == "rule" and ans["noview"]["verdict"] == "unknown"
    assert "empty" not in local.calls and "noview" not in local.calls
    # same questions again: cache, no model calls
    again = j([breq("exc_met"), breq("exc_no")])
    assert {a["tier"] for a in again} == {"cache"} and len(cloud.calls) == 2


def test_hourly_cap_keeps_local_answer_uncached_and_prefers_close_pairs():
    clock = Clock()
    local = FakeLocal({"a": "met", "b": "met"})
    cloud = FakeCloud("not_met")
    j = ba.build(cfg(cloud=True, max_usd=1.0, cloud_per_hour=1), local=local, cloud=cloud, clock=clock,
                 log=lambda s: None)
    ans = {a["criterion_id"]: a for a in j([breq("a", to_confirm=5), breq("b", to_confirm=1)])}
    assert cloud.calls == ["b"]                                    # the pair closest to a decision first
    assert ans["b"]["tier"] == "cloud"
    assert ans["a"]["tier"] == "local" and ans["a"]["verdict"] == "met"
    assert ans["a"]["extra"]["cloud_skipped"] == "cloud cap reached"
    assert j.stats["cloud_skipped"] == 1
    # not cached: asked again within the hour -> still capped; after the hour -> re-checked in the cloud
    j([breq("a")])
    assert cloud.calls == ["b"]
    clock.t += 3601
    ans2 = j([breq("a")])
    assert cloud.calls == ["b", "a"] and ans2[0]["tier"] == "cloud"


def test_on_cloud_skip_unknown():
    clock = Clock()
    j = ba.build(cfg(cloud=True, max_usd=1.0, cloud_per_hour=0, on_cloud_skip="unknown"),
                 local=FakeLocal({"a": "met"}), cloud=FakeCloud(), clock=clock, log=lambda s: None)
    a = j([breq("a")])[0]
    assert a["verdict"] == "unknown" and a["extra"]["cloud_skipped"] == "cloud cap reached"


def test_spend_guard_refusal_keeps_local_answer(tmp_path):
    calls = []
    fake = SimpleNamespace(messages=SimpleNamespace(create=lambda **p: calls.append(p)))
    guard = SpendGuard(tmp_path / "ledger.jsonl", 0.000001)          # nothing fits under this limit
    cloud = CloudClient(guard, client_factory=lambda: fake)
    j = ba.build(cfg(cloud=True, max_usd=0.000001), local=FakeLocal({"a": "met"}), cloud=cloud, log=lambda s: None)
    a = j([breq("a")])[0]
    assert a["tier"] == "local" and a["verdict"] == "met" and a["extra"]["cloud_skipped"].startswith("spend guard")
    assert calls == [] and not (tmp_path / "ledger.jsonl").exists()


def test_entry_point_is_loadable_and_defaults_to_local_only(monkeypatch):
    for k in list(__import__("os").environ):
        if k.startswith("CTM_JUDGE_"):
            monkeypatch.delenv(k)
    monkeypatch.setenv("CTM_JUDGE_CACHE", "none")
    made = {}

    class StubLocal(FakeLocal):
        def __init__(self, model, url):
            made["local"] = (model, url)
            super().__init__({"c1": "met"})

    import ctm.judge.clients as clients
    monkeypatch.setattr(clients, "LocalClient", StubLocal)
    monkeypatch.setattr(clients, "CloudClient", lambda *a, **k: pytest.fail("cloud client built"))
    monkeypatch.setattr(ba, "_DEFAULT", None)
    fn = load_judge("ctm.judge.bridge_adapter:judge")
    assert fn is ba.judge
    out = fn([breq("c1")])
    assert out[0]["tier"] == "local" and made["local"][1] == "http://localhost:11434"
    assert ba._DEFAULT.service.cloud is None
    monkeypatch.setattr(ba, "_DEFAULT", None)
