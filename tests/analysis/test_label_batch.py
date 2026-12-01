"""Classification prompt and batch labelling on the judge's batch machinery, with a fake Batch API (no network)."""
from __future__ import annotations

import json
import re
from types import SimpleNamespace as NS

import pytest

from ctm.analysis.label_batch import LabelBatchRunner, decode_group, encode_group, group_id, group_request
from ctm.analysis.label_prompt import CODES, parse_labels, system_prompt, user_message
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
