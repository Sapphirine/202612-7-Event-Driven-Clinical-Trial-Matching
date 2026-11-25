"""Judging service: fact view, prompt parsing, tiering, cache, policy. No network, no GPU."""
from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from ctm.convert.llm import SpendGuard
from ctm.judge.clients import CloudClient, ModelReply, verdict_prob_from_logprobs
from ctm.judge.contract import JudgeRequest
from ctm.judge.facts import fact_view, facts_hash, render_view, select_keys
from ctm.judge.policy import latest_only, prioritise
from ctm.judge.prompt import parse_answer, user_message
from ctm.judge.service import AnswerCache, EscalationPolicy, JudgeService
from ctm.state import to_epoch

T = to_epoch("2026-01-01T00:00:00Z")


def _state(f):
    return f.state(
        f.onset("2020-01-01T00:00:00Z", code="44054006", display="Diabetes mellitus type 2"),
        f.obs("2025-06-01T00:00:00Z", value=7.4, unit="%", code="4548-4", display="HbA1c"),
        f.obs("2025-12-01T00:00:00Z", value=6.9, unit="%", code="4548-4", display="HbA1c"),
        f.med_start("2021-03-01T00:00:00Z", code="860975", display="metformin"),
        f.proc("2024-05-05T00:00:00Z", code="265764009", display="Renal dialysis"),
    )


PATTERN_SETS = [("cond:SNOMED:44054006",), ("lab:LOINC:4548-4", "demo:age"), ("cond:*",), ("lab:*", "med:*"),
                ("*",), ("demo:age", "demo:sex"), ("proc:SNOMED:265764009", "enc:*"), ("cond:SNOMED:999",)]


@pytest.mark.parametrize("patterns", PATTERN_SETS)
def test_view_changes_exactly_when_engine_hash_changes(f, patterns):
    st = _state(f)
    h0, v0 = facts_hash(st, patterns), fact_view(st, patterns, T)
    extras = [f.onset("2025-02-02T00:00:00Z", code="38341003", display="Hypertension"),
              f.obs("2025-12-15T00:00:00Z", value=7.1, unit="%", code="4548-4"),
              f.med_start("2025-01-01T00:00:00Z", code="314076"),
              f.enc("2025-03-03T00:00:00Z", code="32485007"),
              f.proc("2025-07-07T00:00:00Z", code="265764009")]
    for e in extras:
        st.apply(e)
        h1, v1 = facts_hash(st, patterns), fact_view(st, patterns, T)
        assert (h1 != h0) == (v1["items"] != v0["items"]), (patterns, e["kind"], e["code"])
        h0, v0 = h1, v1


def test_service_uses_the_core_fact_view_and_hash(f):
    """Guard: the service's view / hash are the engine's own functions, not a copy."""
    import ctm.judge.facts as jf
    import ctm.match.facts as core
    for name in ("FactHasher", "facts_hash", "select_keys", "fact_view", "criterion_facts"):
        assert getattr(jf, name) is getattr(core, name), name
    st = _state(f)
    crit = SimpleNamespace(depends_on=("lab:*", "cond:SNOMED:44054006"))
    view, h = jf.criterion_facts(crit, st, T)
    assert h == core.FactHasher()(st, tuple(crit.depends_on)) == facts_hash(st, crit.depends_on)
    assert view == fact_view(st, crit.depends_on, T)


def test_select_keys_and_view_content(f):
    st = _state(f)
    assert select_keys(st, ("cond:*", "demo:age")) == ["cond:SNOMED:44054006"]
    assert select_keys(st, ("*",)) == sorted(["cond:SNOMED:44054006", "lab:LOINC:4548-4", "med:RXNORM:860975",
                                              "proc:SNOMED:265764009"])
    v = fact_view(st, ("lab:LOINC:4548-4", "cond:SNOMED:44054006"), T)
    assert v["n_facts"] == 3 and v["patient"]["age_years"] == 65 and v["patient"]["sex"] == "F"
    lab = next(i for i in v["items"] if i["kind"] == "observation")
    assert lab["results"][-1][1:] == [6.9, "%"]
    cond = next(i for i in v["items"] if i["kind"] == "condition")
    assert cond["periods"] == [["2020-01-01T00:00:00Z", None]]
    txt = render_view(v)
    assert "Today (simulated date): 2026-01-01" in txt and "2025-12-01 6.9 %" in txt and "ongoing" in txt
    empty = fact_view(st, ("demo:age",), T)
    assert empty["n_facts"] == 0 and "no recorded" in render_view(empty)


def test_facts_hash_of_empty_view_is_patient_independent(f):
    a = f.state(patient_id="p1")
    b = f.state(patient_id="p2")
    assert facts_hash(a, ("cond:*",)) == facts_hash(b, ("cond:*",))


def test_parse_answer_and_message():
    assert parse_answer('{"verdict":"met","confidence":0.8,"evidence":"x"}') == ("met", 0.8, "x")
    assert parse_answer('{"verdict":"not met","confidence":2}')[0:2] == ("not_met", 1.0)
    assert parse_answer("nonsense") is None
    assert parse_answer('{"verdict":"maybe"}') is None
    r = JudgeRequest("r1", "p", "NCT1", "NCT1:exc:1", "Pregnant women", "exclusion", 0, "h", {"note": "A man."})
    m = user_message(r)
    assert "Patient note:\nA man." in m and "Criterion (exclusion):\nPregnant women" in m


def test_verdict_prob_from_logprobs():
    def tok(t, lp, top=None):
        return {"token": t, "logprob": lp, "top_logprobs": top or [{"token": t, "logprob": lp}]}
    lps = [tok('{"', -0.1), tok("verdict", 0), tok('":', 0), tok(' "', 0),
           tok("not", -0.2, [{"token": "not", "logprob": -0.2}, {"token": "met", "logprob": -2.0},
                             {"token": "unknown", "logprob": -3.0}, {"token": "patient", "logprob": -1.0}])]
    p = verdict_prob_from_logprobs(lps)
    assert p is not None and p["not_met"] > 0.8 and abs(sum(p.values()) - 1) < 1e-9
    assert verdict_prob_from_logprobs(None) is None


class FakeLocal:
    def __init__(self, answers):
        self.answers = answers
        self.calls = []

    def ask_many(self, reqs, concurrency=4, **kw):
        self.calls += [r.request_id for r in reqs]
        return [self.answers[r.request_id] for r in reqs]


class FakeCloud:
    def __init__(self):
        self.calls = []

    def ask_many(self, reqs, concurrency=4):
        self.calls += [r.request_id for r in reqs]
        return [ModelReply("not_met", 0.9, "cloud says no", 900.0, cost_usd=0.001, model="claude-sonnet-5-5")
                for _ in reqs]

    def ask_batch(self, reqs, **kw):
        return self.ask_many(reqs)


def _req(i, text="Pregnant women", fh="h", facts=None):
    return JudgeRequest(f"r{i}", f"p{i}", "NCT00000001", "NCT00000001:exc:1", text, "exclusion", 100 + i, fh,
                        facts if facts is not None else {"n_facts": 1, "items": [], "patient": {}})


def test_tiering_cache_dedup_and_shortcut():
    local = FakeLocal({
        "r1": ModelReply("met", 0.95, "pregnant", 300.0, model="qwen", signal={"p_verdict": 0.99}),
        "r2": ModelReply("met", 0.95, "unsure", 300.0, model="qwen", signal={"p_verdict": 0.6}),
    })
    cloud = FakeCloud()
    svc = JudgeService(local, cloud, AnswerCache(None), EscalationPolicy("p_verdict", 0.9))
    reqs = [_req(1, fh="a"), _req(2, fh="b"), _req(3, fh="a"),
            _req(4, fh="z", facts={"n_facts": 0, "items": [], "patient": {}})]
    svc.shortcut_no_facts = True
    ans = svc.judge(reqs)
    assert [a.tier for a in ans] == ["local", "cloud", "cache", "rule"]
    assert ans[0].verdict == "met" and ans[1].verdict == "not_met" and ans[2].verdict == "met"
    assert ans[3].verdict == "not_met" and ans[3].cost_usd == 0.0  # exclusion with no relevant record
    assert local.calls == ["r1", "r2"] and cloud.calls == ["r2"]
    assert ans[1].extra["local_verdict"] == "met" and ans[1].latency_ms == 1200.0
    # second call: everything from the cache, no model calls
    again = svc.judge([_req(5, fh="a"), _req(6, fh="b")])
    assert [a.tier for a in again] == ["cache", "cache"] and local.calls == ["r1", "r2"]
    for a in ans:
        d = a.to_dict()
        assert set(d) >= {"request_id", "patient_id", "trial_id", "criterion_id", "facts_hash", "verdict",
                          "confidence", "tier", "model", "evidence", "prompt_version", "latency_ms", "cost_usd",
                          "answered_at"}


def test_policy_variants():
    rep = ModelReply("met", 0.7, "", 1.0, signal={"p_verdict": 0.95})
    r = _req(1)
    assert EscalationPolicy("p_verdict", 0.9).trust(r, rep)[0]
    assert not EscalationPolicy("confidence", 0.9).trust(r, rep)[0]
    assert not EscalationPolicy("p_verdict", 0.9, ("met",)).trust(r, rep)[0]
    assert not EscalationPolicy("never").trust(r, ModelReply(None, 0, "", 1))[0]


def test_latest_only_and_priority():
    a = [JudgeRequest("a1", "p1", "T1", "c1", "x", "inclusion", 10, "h1", {}),
         JudgeRequest("a2", "p1", "T1", "c1", "x", "inclusion", 20, "h2", {}),
         JudgeRequest("b1", "p2", "T2", "c2", "x", "inclusion", 15, "h3", {}),
         JudgeRequest("b2", "p2", "T2", "c3", "x", "inclusion", 16, "h4", {})]
    assert sorted(r.request_id for r in latest_only(a)) == ["a2", "b1", "b2"]
    order = [r.request_id for r in prioritise(latest_only(a))]
    assert order[0] == "a2"  # pair p1/T1 has one open item, p2/T2 has two
    order2 = [r.request_id for r in prioritise(latest_only(a), {("p2", "T2"): 1, ("p1", "T1"): 5})]
    assert order2[0] in ("b1", "b2")


def test_cloud_client_records_spend(tmp_path):
    msg = SimpleNamespace(content=[SimpleNamespace(type="text", text='{"verdict":"unknown","confidence":0.5,"evidence":"none"}')],
                          usage={"input_tokens": 100, "output_tokens": 20, "cache_read_input_tokens": 600,
                                 "cache_creation_input_tokens": 0})
    fake = SimpleNamespace(messages=SimpleNamespace(create=lambda **p: msg))
    guard = SpendGuard(tmp_path / "l.jsonl", 1.0)
    cl = CloudClient(guard, client_factory=lambda: fake)
    rep = cl.ask(_req(1))
    assert rep.verdict == "unknown" and rep.tokens_in == 700 and rep.cost_usd > 0
    led = [json.loads(x) for x in (tmp_path / "l.jsonl").read_text().splitlines()]
    assert len(led) == 1 and led[0]["purpose"] == "judge"
    p = cl.params(_req(1))
    assert p["thinking"] == {"type": "between_tools"} and p["system"][0]["cache_control"]["type"] == "ephemeral"


def test_rule_out_escalation_depends_on_kind():
    pol = EscalationPolicy("p_verdict", 0.0, ("rule_out",))
    hi = {"p_verdict": 1.0}
    exc = _req(1)  # exclusion
    inc = JudgeRequest("r9", "p9", "NCT00000001", "NCT00000001:inc:1", "Age >= 18", "inclusion", 1, "h", {})
    assert not pol.trust(exc, ModelReply("met", 1.0, "", 1, signal=hi))[0]      # would rule out
    assert pol.trust(exc, ModelReply("not_met", 1.0, "", 1, signal=hi))[0]
    assert not pol.trust(inc, ModelReply("not_met", 1.0, "", 1, signal=hi))[0]  # would rule out
    assert pol.trust(inc, ModelReply("met", 1.0, "", 1, signal=hi))[0]


def test_haiku_params_thinking_disabled_and_no_sampling(tmp_path):
    guard = SpendGuard(tmp_path / "l.jsonl", 1.0)
    p = CloudClient(guard, client_factory=lambda: None, model="claude-haiku-5-5").params(_req(1))
    assert p["model"] == "claude-haiku-5-5" and p["thinking"] == {"type": "disabled"}
    assert p["output_config"] == {"effort": "low"}
    assert not {"temperature", "top_p", "top_k"} & set(p)
    assert p["system"][0]["cache_control"] == {"type": "ephemeral"}
    s = CloudClient(guard, client_factory=lambda: None).params(_req(1))
    assert s["model"] == "claude-sonnet-5-5" and s["thinking"] == {"type": "between_tools"}
    with pytest.raises(ValueError):
        CloudClient(guard, client_factory=lambda: None, model="claude-haiku-5-5-20990101")


def test_cache_never_serves_another_models_answer(tmp_path):
    class Named(FakeCloud):
        def __init__(self, model, verdict):
            super().__init__()
            self.model, self.verdict = model, verdict

        def ask_many(self, reqs, concurrency=4):
            self.calls += [r.request_id for r in reqs]
            return [ModelReply(self.verdict, 0.9, self.model, 1.0, model=self.model) for _ in reqs]

    path = tmp_path / "cache.sqlite"
    haiku = Named("claude-haiku-5-5", "met")
    sonnet = Named("claude-sonnet-5-5", "not_met")
    a = JudgeService(None, haiku, AnswerCache(path), EscalationPolicy("always")).judge([_req(1, fh="x")])[0]
    assert a.model == "claude-haiku-5-5" and a.tier == "cloud"
    b = JudgeService(None, sonnet, AnswerCache(path), EscalationPolicy("always")).judge([_req(2, fh="x")])[0]
    assert b.model == "claude-sonnet-5-5" and b.tier == "cloud" and sonnet.calls == ["r2"]
    # the same configuration again: served from the cache, with the original model recorded
    c = JudgeService(None, haiku, AnswerCache(path), EscalationPolicy("always")).judge([_req(3, fh="x")])[0]
    assert c.tier == "cache" and c.model == "claude-haiku-5-5" and haiku.calls == ["r1"]


def test_haiku_thinking_option_and_service_key(tmp_path):
    guard = SpendGuard(tmp_path / "l.jsonl", 1.0)
    off = CloudClient(guard, client_factory=lambda: None, model="claude-haiku-5-5")
    on = CloudClient(guard, client_factory=lambda: None, model="claude-haiku-5-5", thinking="adaptive",
                     effort="medium", max_tokens=4000)
    p = on.params(_req(1))
    assert p["thinking"] == {"type": "adaptive"} and p["output_config"] == {"effort": "medium"}
    assert p["max_tokens"] == 4000 and not {"temperature", "top_p", "top_k"} & set(p)
    assert off.params(_req(1))["thinking"] == {"type": "disabled"}
    k_off = JudgeService(None, off, None, EscalationPolicy("always")).service_key()
    k_on = JudgeService(None, on, None, EscalationPolicy("always")).service_key()
    assert k_off != k_on and "thinking=adaptive" in k_on and "effort=medium" in k_on
    with pytest.raises(ValueError):
        CloudClient(guard, client_factory=lambda: None, model="claude-haiku-5-5", effort="max")   # thinking off
    with pytest.raises(ValueError):
        CloudClient(guard, client_factory=lambda: None, thinking="adaptive")                     # Sonnet
