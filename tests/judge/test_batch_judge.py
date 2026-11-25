"""Batch judge (ctm.judge.batch_judge / bridge_adapter.judge_batch) with a fake Batch API: no network."""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

import ctm.judge.bridge_adapter as ba
from ctm.judge.batch_judge import BatchJudge, BatchJudgeConfig, parse_answer_repaired, qkey, request_from_dict

FACTS = {"n_facts": 1, "items": [{"key": "cond:SNOMED:1", "kind": "condition", "display": "x",
                                  "periods": [["2020-01-01T00:00:00Z", None]]}], "patient": {"sex": "F", "age_years": 50}}


def req(i, kind="exclusion", verdict="met", facts=FACTS, fh=None):
    """Request whose criterion text tells the fake model what to answer (VERDICT=..., or BAD / GARBLED)."""
    return {"request_id": f"r{i}", "patient_id": f"p{i}", "trial_id": "NCT1", "criterion_id": f"NCT1:{kind[:3]}:{i}",
            "criterion_text": f"Criterion {i} VERDICT={verdict}", "criterion_kind": kind, "ts": 1_700_000_000,
            "facts_hash": fh or f"h{i}", "facts": facts, "pair_blocking": 0, "pair_to_confirm": 1}


class FakeAPI:
    """messages.batches.create / retrieve / results; answers from the VERDICT= marker in the prompt."""

    def __init__(self, ends_after=1, sonnet_verdict="unknown", fail_ids=()):
        self.created = []           # (id, n, model)
        self.store = {}
        self.retrieves = {}
        self.ends_after = ends_after
        self.sonnet_verdict = sonnet_verdict
        self.fail_ids = set(fail_ids)
        self.listed = 0
        self.list_fails = False
        self.messages = NS(batches=NS(create=self.create, retrieve=self.retrieve, results=self.results,
                                      list=self.list))

    def create(self, requests):
        bid = f"msgbatch_fake{len(self.created):03d}"
        self.created.append((bid, len(requests), requests[0]["params"]["model"]))
        self.store[bid] = requests
        self.retrieves[bid] = 0
        return NS(id=bid)

    def _status(self, bid):
        return "ended" if self.retrieves[bid] >= self.ends_after else "in_progress"

    def retrieve(self, bid):
        self.retrieves[bid] += 1
        return NS(processing_status=self._status(bid))

    def list(self, limit=20):
        """Newest first, like the API: id, processing_status, created_at, request_counts."""
        from datetime import datetime, timezone
        if self.list_fails:
            raise ConnectionError("listing unavailable")
        self.listed += 1
        out = []
        for bid, n, _ in reversed(self.created):
            st = self._status(bid)
            out.append(NS(id=bid, processing_status=st, created_at=datetime.now(timezone.utc),
                          request_counts=NS(processing=n if st != "ended" else 0, succeeded=n if st == "ended" else 0,
                                            errored=0, canceled=0, expired=0)))
        return iter(out)

    def results(self, bid):
        out = []
        for r in reversed(self.store[bid]):        # reversed: matching must use custom_id, not position
            p = r["params"]
            text = p["messages"][0]["content"]
            if any(f in text for f in self.fail_ids):
                out.append(NS(custom_id=r["custom_id"], result=NS(type="errored")))
                continue
            v = text.split("VERDICT=", 1)[1].split()[0]
            if p["model"] == "claude-sonnet-5-5":
                v = self.sonnet_verdict
            if v == "BAD":
                body = "I cannot answer"
            elif v == "GARBLED":
                body = '{"verdict": "not_met", "confidence": 0.85, "evidence": "no record", "}"}'
            else:
                body = json.dumps({"verdict": v, "confidence": 0.9, "evidence": "fake"})
            msg = NS(content=[NS(type="thinking", thinking=""), NS(type="text", text=body)],
                     usage={"input_tokens": 300, "output_tokens": 150, "cache_read_input_tokens": 766,
                            "cache_creation_input_tokens": 0}, stop_reason="end_turn")
            out.append(NS(custom_id=r["custom_id"], result=NS(type="succeeded", message=msg)))
        return iter(out)


def make(tmp_path, api, **kw):
    kw.setdefault("cache_path", tmp_path / "cache.sqlite")
    cfg = BatchJudgeConfig(max_usd=kw.pop("max_usd", 1.0), ledger=tmp_path / "ledger.jsonl",
                           batch_dir=tmp_path / "batches", poll_s=0.0, **kw)
    return BatchJudge(cfg, client_factory=lambda: api, log=lambda s: None, sleep=lambda s: None)


def ledger(tmp_path):
    p = tmp_path / "ledger.jsonl"
    return [json.loads(x) for x in p.read_text().splitlines()] if p.exists() else []


def test_parse_repair_is_strict():
    p, rep = parse_answer_repaired('{"verdict": "not_met", "confidence": 0.85, "evidence": "x", "}"}')
    assert p == ("not_met", 0.85, "x") and rep
    p, rep = parse_answer_repaired('{"verdict": "met", "confidence": 0.9, "evidence": "ok"}')
    assert p[0] == "met" and not rep
    for bad in ('{"verdict": "met", "confidence": 0.9, "evidence": "x", "}',     # other damage: not repaired
                '{"verdict": "maybe", "confidence": 0.9, "evidence": "x", "}"}',  # repaired but invalid verdict
                'the answer is met', ''):
        assert parse_answer_repaired(bad)[0] is None


def test_no_call_paths_and_second_call_costs_nothing(tmp_path):
    api = FakeAPI()
    j = make(tmp_path, api)
    reqs = [req(1, "exclusion", "met"), req(2, "inclusion", "not_met"),
            req(3, facts={"n_facts": 0, "items": [], "patient": {}}), req(4, facts=None),
            req(5, "inclusion", "met"), {**req(6), "criterion_text": ""}]
    ans = {a["criterion_id"]: a for a in j(reqs)}
    assert ans["NCT1:exc:3"]["tier"] == "rule" and ans["NCT1:exc:3"]["verdict"] == "not_met"
    assert "NCT1:exc:4" not in ans and j.stats["no_view"] == 1             # no fact view: stays pending
    assert "NCT1:exc:6" not in ans                                         # no text: stays pending
    assert {ans[k]["tier"] for k in ("NCT1:exc:1", "NCT1:inc:2", "NCT1:inc:5")} == {"cloud"}
    assert ans["NCT1:inc:2"]["verdict"] == "not_met" and ans["NCT1:inc:5"]["model"] == "claude-haiku-5-5"
    assert len(api.created) == 1 and api.created[0][1] == 3
    assert len(ledger(tmp_path)) == 3 and all(r["model"] == "claude-haiku-5-5" for r in ledger(tmp_path))
    again = j(reqs)
    assert {a["tier"] for a in again} <= {"cache", "rule"} and len(api.created) == 1 and len(ledger(tmp_path)) == 3
    # params: Haiku, adaptive thinking, effort low, max_tokens 2000
    p = api.store["msgbatch_fake000"][0]["params"]
    assert p["model"] == "claude-haiku-5-5" and p["thinking"] == {"type": "adaptive"}
    assert p["output_config"] == {"effort": "low"} and p["max_tokens"] == 2000


def test_duplicate_questions_asked_once(tmp_path):
    api = FakeAPI()
    j = make(tmp_path, api)
    a, b = req(1), {**req(1), "request_id": "r1b", "patient_id": "other"}   # same text, facts_hash, kind
    out = j([a, b])
    assert len(out) == 2 and api.created[0][1] == 1 and sorted(x["tier"] for x in out) == ["cache", "cloud"]


def test_guard_sends_only_what_fits(tmp_path):
    api = FakeAPI()
    # estimate = 0.00012 x 1.5 = 0.00018 per request; room 0.0005 -> 2 requests
    j = make(tmp_path, api, max_usd=0.0005)
    out = j([req(i) for i in range(5)])
    assert api.created[0][1] == 2 and len(out) == 2 and j.stats["not_sent_budget"] == 3
    # nothing fits: no batch at all
    (tmp_path / "ledger.jsonl").write_text(json.dumps({"purpose": "x", "usd": 0.0005}) + "\n", encoding="utf-8")
    j2 = make(tmp_path, api, max_usd=0.0005)
    assert j2([req(10), req(11)]) == [] and len(api.created) == 1


def test_errored_and_unparseable_are_not_returned_and_retried_at_most_twice(tmp_path):
    api = FakeAPI(fail_ids=("Criterion 2 ",))
    j = make(tmp_path, api)
    out = {a["criterion_id"]: a for a in j([req(1, verdict="GARBLED"), req(2), req(3, verdict="BAD")])}
    assert out["NCT1:exc:1"]["verdict"] == "not_met" and out["NCT1:exc:1"]["extra"]["repaired"] is True
    assert set(out) == {"NCT1:exc:1"} and j.stats["failed_results"] == 1 and j.stats["unparseable"] == 1
    st = json.loads(next((tmp_path / "batches").glob("*.json")).read_text())
    assert "I cannot answer" in json.dumps(st["raw"])
    j([req(2), req(3, verdict="BAD")])                                       # second attempt
    assert api.created[-1][1] == 2
    j([req(2), req(3, verdict="BAD")])                                       # gave up: no third send
    assert len(api.created) == 2 and j.stats["gave_up"] == 2


class Crash(Exception):
    pass


def test_resume_after_crash_after_submit(tmp_path):
    api = FakeAPI(ends_after=3)
    j = make(tmp_path, api)

    def boom(_):
        raise Crash()
    j.sleep = boom                                    # dies while polling, after the batch file was written
    with pytest.raises(Crash):
        j([req(1), req(2)])
    assert len(api.created) == 1 and list((tmp_path / "batches").glob("*.json"))
    j2 = make(tmp_path, api)                          # a new process
    out = j2([req(1), req(2)])
    assert len(api.created) == 1 and len(out) == 2 and j2.stats["batches_resumed"] == 1
    assert len(ledger(tmp_path)) == 2


def test_resume_after_crash_after_results(tmp_path):
    api = FakeAPI()
    j = make(tmp_path, api, cache_path=None)          # even without a file cache: answers are in the batch file

    def boom(_):
        raise Crash()
    j.after_collect = boom
    with pytest.raises(Crash):
        j([req(1), req(2)])
    n_led = len(ledger(tmp_path))
    j2 = make(tmp_path, api, cache_path=None)
    out = j2([req(1), req(2)])
    assert len(out) == 2 and len(api.created) == 1 and len(ledger(tmp_path)) == n_led == 2


def test_partial_ledger_booking_is_not_doubled(tmp_path):
    api = FakeAPI()
    j = make(tmp_path, api)
    j([req(1), req(2)])
    st_path = next((tmp_path / "batches").glob("*.json"))
    st = json.loads(st_path.read_text())
    st["status"] = "submitted"                        # pretend the collection never finished
    st_path.write_text(json.dumps(st))
    make(tmp_path, api, cache_path=None)([req(1), req(2)])
    assert len(ledger(tmp_path)) == 2


def test_sonnet_recheck_of_rule_outs_with_its_own_limit(tmp_path):
    api = FakeAPI(sonnet_verdict="unknown")
    j = make(tmp_path, api, escalate=True, escalate_max_usd=1.0)
    out = {a["criterion_id"]: a for a in j([req(1, "exclusion", "met"), req(2, "inclusion", "not_met"),
                                            req(3, "inclusion", "met")])}
    assert [c[2] for c in api.created] == ["claude-haiku-5-5", "claude-sonnet-5-5"] and api.created[1][1] == 2
    a = out["NCT1:exc:1"]
    assert a["verdict"] == "unknown" and a["model"] == "claude-sonnet-5-5"
    assert a["extra"]["first_verdict"] == "met" and a["extra"]["used"] == "claude-sonnet-5-5"
    assert out["NCT1:inc:3"]["model"] == "claude-haiku-5-5" and "first_verdict" not in out["NCT1:inc:3"]["extra"]
    assert sum(r["purpose"] == "judge:bridge:recheck" for r in ledger(tmp_path)) == 2
    # the re-check budget is exhausted -> Haiku's rule-out is returned, marked, and not cached
    j2 = make(tmp_path / "b", FakeAPI(), escalate=True, escalate_max_usd=0.0001)
    o2 = j2([req(7, "exclusion", "met")])
    assert o2[0]["verdict"] == "met" and "escalation_skipped" in o2[0]["extra"]
    assert len(j2([req(7, "exclusion", "met")])) == 1 and j2.stats["by_tier"].get("cache", 0) == 0


def test_cache_isolated_by_configuration(tmp_path):
    api = FakeAPI(sonnet_verdict="unknown")
    make(tmp_path, api)([req(1, "exclusion", "met")])
    out = make(tmp_path, api, escalate=True, escalate_max_usd=1.0)([req(1, "exclusion", "met")])
    assert out[0]["tier"] == "cloud" and out[0]["verdict"] == "unknown"       # not Haiku-only's cached "met"
    out = make(tmp_path, api, effort="medium")([req(1, "exclusion", "met")])
    assert out[0]["tier"] == "cloud"


def test_entry_point_switches(monkeypatch, tmp_path):
    for k in list(__import__("os").environ):
        if k.startswith("CTM_JUDGE_"):
            monkeypatch.delenv(k)
    with pytest.raises(ba.ConfigError):
        ba.batch_config(ba.AdapterConfig.from_env({}))                              # cloud off by default
    with pytest.raises(ba.ConfigError):
        ba.AdapterConfig.from_env({"CTM_JUDGE_CLOUD": "1"})                         # no limit
    with pytest.raises(ba.ConfigError):
        ba.AdapterConfig.from_env({"CTM_JUDGE_CLOUD": "1", "CTM_JUDGE_MAX_USD": "40"})   # above the project cap
    c = ba.AdapterConfig.from_env({"CTM_JUDGE_CLOUD": "1", "CTM_JUDGE_MAX_USD": "40", "CTM_JUDGE_ALLOW_OVER_CAP": "1"})
    assert c.max_usd == 40
    bc = ba.batch_config(ba.AdapterConfig.from_env({"CTM_JUDGE_CLOUD": "1", "CTM_JUDGE_MAX_USD": "30"}))
    assert (bc.model, bc.thinking, bc.effort, bc.max_tokens, bc.chunk) == ("claude-haiku-5-5", "adaptive", "low", 2000, 10000)
    assert not bc.escalate                                                           # default rule_out not explicit
    bc = ba.batch_config(ba.AdapterConfig.from_env({"CTM_JUDGE_CLOUD": "1", "CTM_JUDGE_MAX_USD": "30",
                                                    "CTM_JUDGE_ESCALATE": "rule_out"}))
    assert not bc.escalate                                                           # no re-check limit
    bc = ba.batch_config(ba.AdapterConfig.from_env({"CTM_JUDGE_CLOUD": "1", "CTM_JUDGE_MAX_USD": "30",
                                                    "CTM_JUDGE_ESCALATE": "rule_out", "CTM_JUDGE_ESCALATE_MAX_USD": "3"}))
    assert bc.escalate and bc.escalate_max_usd == 3.0
    assert request_from_dict(req(1)).criterion_kind == "exclusion" and len(qkey(request_from_dict(req(1)))) == 24


def test_audit_script_with_fake_api(tmp_path, monkeypatch):
    import importlib.util
    import sys

    spec = importlib.util.spec_from_file_location("judge_audit", Path(__file__).resolve().parents[2] / "scripts" / "judge_audit.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "J", tmp_path)
    api = FakeAPI(sonnet_verdict="met")
    import ctm.convert.llm as llm
    monkeypatch.setattr(llm, "make_client", lambda: api)
    rows = [{**req(i, "exclusion", "met"), "verdict": v, "model": "claude-haiku-5-5", "tier": "cloud"}
            for i, v in enumerate(["met", "met", "not_met", "unknown"])]
    rows.append({**req(9), "verdict": "not_met", "tier": "rule"})          # no-model answers are not audited
    inp = tmp_path / "answers.jsonl"
    inp.write_text("\n".join(json.dumps(r) for r in rows), encoding="utf-8")
    before = inp.read_text(encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["judge_audit.py", "--input", str(inp), "--n", "10", "--max-usd", "1", "--name", "t"])
    mod.main()
    rep = json.loads((tmp_path / "audit" / "t.json").read_text())
    assert rep["n_requested"] == 4 and rep["overall"]["agree"] == 2
    assert rep["by_delivered_verdict"]["met"]["agree_rate"] == 1.0 and rep["delivered_rule_outs_confirmed"]["confirmed"] == 2
    assert api.created[0][2] == "claude-sonnet-5-5" and inp.read_text(encoding="utf-8") == before
    monkeypatch.setattr(sys, "argv", ["judge_audit.py", "--input", str(inp), "--max-usd", "36"])
    with pytest.raises(SystemExit):
        mod.main()
