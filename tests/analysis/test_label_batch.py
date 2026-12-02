"""Classification prompt and batch labelling on the judge's batch machinery, with a fake Batch API (no network)."""
from __future__ import annotations

import hashlib
import json
import re
from types import SimpleNamespace as NS

import pytest

from ctm.analysis.label_batch import (ClassifyClient, LabelBatchRunner, decode_group, encode_group, group_id,
                                      group_request)
from ctm.analysis.label_prompt import (CODES, cited_ids, parse_answers_v2, parse_labels, parse_labels_v2,
                                       system_prompt, system_prompt_v2, trial_context, user_message,
                                       user_message_v2)
from ctm.judge.batch_judge import BatchJudgeConfig


def test_parse_labels():
    assert parse_labels("1 R\n2 U\n3. T\n4: P\n", 4) == {1: "rule_full", 2: "unobservable", 3: "text", 4: "rule_partial"}
    assert parse_labels("1 H\n1 N\n9 R", 2) == {1: "human"}
    assert parse_labels("no answer", 3) is None
    assert set(CODES.values()) == {"rule_full", "rule_partial", "text", "unobservable", "human", "not_patient"}


def test_prompt_parts():
    s = system_prompt("C1 Type 2 diabetes")
    assert "C1 Type 2 diabetes" in s and s.rstrip().endswith("No other text, no JSON, no explanations.")
    u = user_message([("exclusion", "Pregnant  women"), ("inclusion", "Age >= 18")])
    assert "1. [exclusion] Pregnant women" in u and "2. [inclusion] Age >= 18" in u


def test_group_roundtrip():
    items = [("inclusion", "Age >= 18\nyears"), ("exclusion", "HIV")]
    assert decode_group(encode_group(items)) == [("inclusion", "Age >= 18 years"), ("exclusion", "HIV")]
    assert group_id(items) == group_id(list(items)) and len(group_id(items)) == 16


class FakeAPI:
    """Answers each numbered item with the letter written after 'L=' in its text; 'FAIL' errors the request."""

    def __init__(self):
        self.created = []
        self.store = {}
        self.messages = NS(batches=NS(create=self.create, retrieve=self.retrieve, results=self.results,
                                      list=lambda limit=20: iter([])))

    def create(self, requests):
        bid = f"msgbatch_fake{len(self.created):03d}"
        self.created.append((bid, len(requests)))
        self.store[bid] = requests
        return NS(id=bid)

    def retrieve(self, bid):
        return NS(processing_status="ended")

    def results(self, bid):
        out = []
        for r in reversed(self.store[bid]):
            text = r["params"]["messages"][0]["content"]
            assert r["params"]["thinking"] == {"type": "disabled"}
            assert r["params"]["system"][0]["cache_control"] == {"type": "ephemeral"}
            if "FAIL" in text:
                out.append(NS(custom_id=r["custom_id"], result=NS(type="errored")))
                continue
            lines = [f"{m.group(1)} {m.group(2)}" for m in re.finditer(r"^(\d+)\. \[\w+\] .*L=(\w)", text, re.M)]
            msg = NS(content=[NS(type="text", text="\n".join(lines))], stop_reason="end_turn",
                     usage={"input_tokens": 100, "output_tokens": 10, "cache_read_input_tokens": 5000,
                            "cache_creation_input_tokens": 0})
            out.append(NS(custom_id=r["custom_id"], result=NS(type="succeeded", message=msg)))
        return out


def cfg(tmp_path, max_usd=1.0):
    return BatchJudgeConfig(max_usd=max_usd, ledger=tmp_path / "ledger.jsonl", batch_dir=tmp_path / "batches",
                            cache_path=None, model="claude-haiku-5-5", thinking="off", chunk=2, poll_s=0,
                            purpose="exp4:label:test", est_usd_per_request=0.001)


def groups():
    return [group_request(f"g{i}", [("inclusion", f"crit {i}a L=R"), ("exclusion", f"crit {i}b L=U")]) for i in range(3)]


def test_runner_labels_books_and_resumes(tmp_path):
    api = FakeAPI()
    r = LabelBatchRunner(cfg(tmp_path), "CATALOGUE", client_factory=lambda: api, log=lambda s: None)
    got = r.run(groups())
    assert len(got) == 3 and len(api.created) == 2                  # chunk = 2 requests per batch
    assert all(a["labels"] == {"1": "rule_full", "2": "unobservable"} for a in got.values())
    rows = [json.loads(x) for x in (tmp_path / "ledger.jsonl").read_text().splitlines()]
    assert len(rows) == 3 and {x["purpose"] for x in rows} == {"exp4:label:test"}
    # a second run pays nothing and submits nothing
    r2 = LabelBatchRunner(cfg(tmp_path), "CATALOGUE", client_factory=lambda: api, log=lambda s: None)
    assert r2.run(groups()).keys() == got.keys()
    assert len(api.created) == 2 and len((tmp_path / "ledger.jsonl").read_text().splitlines()) == 3


def test_runner_respects_limit_and_counts_failures(tmp_path):
    api = FakeAPI()
    (tmp_path / "ledger.jsonl").write_text(json.dumps({"usd": 0.999}) + "\n")
    r = LabelBatchRunner(cfg(tmp_path, max_usd=1.0), "CATALOGUE", client_factory=lambda: api, log=lambda s: None)
    assert r.run(groups()) == {} and api.created == [] and r.stats["not_sent_budget"] == 2
    api2 = FakeAPI()
    r = LabelBatchRunner(cfg(tmp_path / "b", max_usd=1.0), "CATALOGUE", client_factory=lambda: api2, log=lambda s: None)
    got = r.run([group_request("bad", [("inclusion", "x FAIL")])] + groups()[:1])
    assert len(got) == 1 and r.stats["failed_results"] == 1


def test_worst_case_and_config(tmp_path):
    r = LabelBatchRunner(cfg(tmp_path), "CATALOGUE", client_factory=lambda: FakeAPI(), log=lambda s: None)
    g = groups()[0]
    assert r.main._worst(g, True) > 0
    assert "exp4-label-v1" in r.main.config_id
    with pytest.raises(KeyError):
        CODES["X"]


# ------------------------------------------------------------------------------------------------ v1 unchanged
def test_v1_group_id_and_request_unchanged():
    """The v1 group id is still the hash of the encoded pairs alone, so the v1 batch files keep matching."""
    items = [("inclusion", "Age  >= 18"), ("exclusion", "HIV")]
    old = hashlib.sha1("inclusion\x1fAge >= 18\nexclusion\x1fHIV".encode("utf-8")).hexdigest()[:16]
    assert group_id(items) == old == group_id(items, "exp4-label-v1")
    c = ClassifyClient("CAT")
    assert c.max_tokens == 400 and c.config_id.endswith("max_tokens=400")
    assert c.params(group_request("g", items))["messages"][0]["content"] == user_message(items)


# ------------------------------------------------------------------------------------------------ v2
def test_parse_answers_v2():
    text = "1 | C24 | R\n2 | missing: ECOG | U\n3. | C5 M12; uncontrolled | T\n4 | consent | H\n5 | C24; opaque: x | P\n"
    labels, ev = parse_answers_v2(text, 5)
    assert labels == {1: "rule_full", 2: "unobservable", 3: "text", 4: "human", 5: "rule_partial"}
    assert ev[2] == "missing: ECOG" and ev[5] == "C24; opaque: x"
    assert parse_answers_v2("1 R\n2 U", 2) is None                     # v1 lines are not v2 answers
    assert parse_labels_v2("1 | a | N\n1 | b | R\n7 | c | R", 2) == {1: "not_patient"}
    assert cited_ids("C5 M12 L12 L11; opaque: x") == ["C5", "M12", "L12", "L11"]


def test_prompt_v2_parts():
    s = system_prompt_v2("C1 Type 2 diabetes")
    assert "C1 Type 2 diabetes" in s and "<id> | <evidence> | <letter>" in s
    assert s.rstrip().endswith("No other text, no JSON, no explanations.")
    assert "CONVERTER INSTRUCTIONS" in s and "# Statuses (decide in this order)" in s   # same converter text as v1
    u = user_message_v2([("exclusion", "Pregnant  women", "Trial A | conditions: Asthma"), ("inclusion", "Age", "")])
    assert "1. [exclusion] Pregnant women\n   trial: Trial A | conditions: Asthma" in u
    assert "2. [inclusion] Age" in u and u.count("trial:") == 1
    assert trial_context("T" * 200, ["a", "b"]) == "T" * 160 + " | conditions: a; b"
    assert trial_context(None, None) == " | conditions: "


def test_group_v2_roundtrip_and_id():
    items = [("inclusion", "Age >= 18\nyears", "Trial | conditions: X"), ("exclusion", "HIV", "")]
    assert decode_group(encode_group(items)) == [("inclusion", "Age >= 18 years", "Trial | conditions: X"),
                                                 ("exclusion", "HIV", "")]
    assert group_id(items, "exp4-label-v2") != group_id(items)          # versions never share a question key


def test_client_v2_config():
    c = ClassifyClient("CAT", prompt_version="exp4-label-v2")
    assert c.max_tokens == 1000 and c.config_id.startswith("exp4-label-v2/claude-haiku-5-5/thinking=off")
    p = c.params(group_request("g", [("inclusion", "Age >= 18", "T | conditions: C")]))
    assert p["thinking"] == {"type": "disabled"} and p["max_tokens"] == 1000
    assert "trial: T | conditions: C" in p["messages"][0]["content"]
    with pytest.raises(ValueError):
        ClassifyClient("CAT", prompt_version="exp4-label-v9")


class FakeAPIv2(FakeAPI):
    """Answers v2 lines: the letter after 'L=' in the item text, with a fake evidence string."""

    def results(self, bid):
        out = []
        for r in self.store[bid]:
            text = r["params"]["messages"][0]["content"]
            lines = [f"{m.group(1)} | C1 | {m.group(2)}" for m in re.finditer(r"^(\d+)\. \[\w+\] .*L=(\w)", text, re.M)]
            msg = NS(content=[NS(type="text", text="\n".join(lines))], stop_reason="end_turn",
                     usage={"input_tokens": 100, "output_tokens": 30, "cache_read_input_tokens": 5000,
                            "cache_creation_input_tokens": 0})
            out.append(NS(custom_id=r["custom_id"], result=NS(type="succeeded", message=msg)))
        return out


def test_runner_v2_labels_and_evidence(tmp_path):
    api = FakeAPIv2()
    reqs = [group_request(group_id([("inclusion", f"c{i} L=P", "T")], "exp4-label-v2"),
                          [("inclusion", f"c{i} L=P", "T"), ("exclusion", f"d{i} L=H", "T")]) for i in range(2)]
    r = LabelBatchRunner(cfg(tmp_path), "CATALOGUE", prompt_version="exp4-label-v2", client_factory=lambda: api,
                         log=lambda s: None)
    got = r.run(reqs)
    assert len(got) == 2
    for a in got.values():
        assert a["labels"] == {"1": "rule_partial", "2": "human"} and a["evidence"] == {"1": "C1", "2": "C1"}
    rows = [json.loads(x) for x in (tmp_path / "ledger.jsonl").read_text().splitlines()]
    assert len(rows) == 2 and all(x["config"].startswith("exp4-label-v2/") for x in rows)
    # a v1 answer format is unparseable for v2: the request counts as failed, nothing is labelled
    api1 = FakeAPI()
    r1 = LabelBatchRunner(cfg(tmp_path / "b"), "CATALOGUE", prompt_version="exp4-label-v2",
                          client_factory=lambda: api1, log=lambda s: None)
    assert r1.run(reqs[:1]) == {} and r1.stats["unparseable"] == 1
