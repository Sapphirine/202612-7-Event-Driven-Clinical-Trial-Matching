"""Batch labelling for the Experiment 4 validation sample, on the judge's batch machinery.

:class:`LabelBatchRunner` is a :class:`ctm.judge.batch_judge.BatchJudge` whose "questions" are groups of criteria
(one request = one group). Everything about money and resume is inherited unchanged: the spend guard on the judge
ledger (``max_usd`` is the limit on the ledger TOTAL, re-read before every submit), the admission estimate, the
intent file written before the create call, the batch file written before polling, collection by ``custom_id``,
one ledger row per paid result, and no second submit of a question that is in a batch already. Only the request
body (:class:`ClassifyClient`) and the reading of an answer (labels instead of a verdict) differ.

Two prompt versions exist. ``exp4-label-v1`` (40 items per request, one letter per item) is kept unchanged so its
check-set results stay reproducible from the batch files; ``exp4-label-v2`` adds the trial context to every item
and asks for evidence before the letter. A v1 group is (polarity, text) pairs; a v2 group is (polarity, text,
context) triples, and its group id carries the prompt version, so the two never share a question key.
"""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass

from ctm.convert.llm import cost_usd, message_text, request_params, usage_dict, worst_case_usd
from ctm.judge.batch_judge import BatchJudge
from ctm.judge.contract import JudgeRequest

from .label_prompt import (PROMPT_VERSION, PROMPT_VERSION_V2, parse_answers_v2, parse_labels, system_prompt,
                           system_prompt_v2, user_message, user_message_v2)

HAIKU = "claude-haiku-5-5"
SEP = "\x1f"     # joins the fields of one item inside one request's criterion_text
DEFAULT_MAX_TOKENS = {PROMPT_VERSION: 400, PROMPT_VERSION_V2: 1000}


def _clean(s) -> str:
    return " ".join(str(s if s is not None else "").split())


def encode_group(items: list[tuple]) -> str:
    """(polarity, text) pairs (v1) or (polarity, text, context) triples (v2), one item per line."""
    return "\n".join(SEP.join([str(it[0])] + [_clean(x) for x in it[1:]]) for it in items)


def decode_group(s: str) -> list[tuple]:
    out = []
    for line in s.split("\n"):
        out.append(tuple(line.split(SEP)))
    return out


def group_request(group_id: str, items: list[tuple]) -> JudgeRequest:
    """One request for a group of items. ``facts_hash`` carries the group id so that the same texts in a different
    group are a different question."""
    return JudgeRequest(request_id=group_id, patient_id="", trial_id="", criterion_id=group_id,
                        criterion_text=encode_group(items), criterion_kind="inclusion", ts=0,
                        facts_hash="exp4label:" + group_id, facts={})


def group_id(items: list[tuple], prompt_version: str = PROMPT_VERSION) -> str:
    """v1 ids are the hash of the encoded group alone (unchanged, so the v1 batch files still match); other
    versions hash the version too."""
    enc = encode_group(items)
    if prompt_version != PROMPT_VERSION:
        enc = prompt_version + "\n" + enc
    return hashlib.sha1(enc.encode("utf-8")).hexdigest()[:16]


@dataclass
class ClassifyClient:
    """Request body for the classification prompt (Haiku 5.5, thinking disabled, effort low, cached system)."""

    catalogue_text: str
    max_tokens: int | None = None
    model: str = HAIKU
    thinking: str = "off"
    effort: str = "low"
    prompt_version: str = PROMPT_VERSION

    def __post_init__(self):
        if self.prompt_version not in DEFAULT_MAX_TOKENS:
            raise ValueError(f"unknown prompt version {self.prompt_version!r}")
        if self.max_tokens is None:
            self.max_tokens = DEFAULT_MAX_TOKENS[self.prompt_version]
        v2 = self.prompt_version == PROMPT_VERSION_V2
        self.system = (system_prompt_v2 if v2 else system_prompt)(self.catalogue_text)

    @property
    def config_id(self) -> str:
        return f"{self.prompt_version}/{self.model}/thinking={self.thinking}/effort={self.effort}/max_tokens={self.max_tokens}"

    def user_text(self, req: JudgeRequest) -> str:
        items = decode_group(req.criterion_text)
        if self.prompt_version == PROMPT_VERSION_V2:
            return user_message_v2([(it[0], it[1] if len(it) > 1 else "", it[2] if len(it) > 2 else "")
                                    for it in items])
        return user_message([(it[0], it[1] if len(it) > 1 else "") for it in items])

    def parse(self, text: str) -> tuple[dict[int, str], dict[int, str]] | None:
        """(labels, evidence) by 1-based id, or ``None`` when nothing parses."""
        if self.prompt_version == PROMPT_VERSION_V2:
            return parse_answers_v2(text, 10_000)
        labels = parse_labels(text, 10_000)
        return (labels, {}) if labels else None

    def params(self, req: JudgeRequest) -> dict:
        p = request_params(self.model, self.system, self.user_text(req), self.max_tokens,
                           ttl="5m", thinking="off", effort=self.effort)
        p["thinking"] = {"type": "disabled"}
        return p

    def _worst(self, req: JudgeRequest, batch: bool) -> float:
        return worst_case_usd(self.model, len(self.system) // 3, len(req.criterion_text) // 3 + 60, self.max_tokens,
                              batch=batch)


class LabelBatchRunner(BatchJudge):
    """``run(groups)`` -> answers by question key; each answer holds ``labels`` (1-based id -> label) and, for v2,
    ``evidence`` (1-based id -> evidence string)."""

    def __init__(self, cfg, catalogue_text: str, max_tokens: int | None = None,
                 prompt_version: str = PROMPT_VERSION, **kw):
        super().__init__(cfg, **kw)
        self.main = ClassifyClient(catalogue_text, max_tokens=max_tokens, prompt_version=prompt_version)

    def run(self, reqs: list[JudgeRequest]) -> dict[str, dict]:
        from ctm.judge.batch_judge import qkey

        self._chunk = None
        self._resolve_intents()
        return self._run_stage("main", self.main, {qkey(r): r for r in reqs})

    def _collect(self, st: dict, cl) -> bool:
        """As the parent, but an answer is a label list; a result counts as failed when no label parses."""
        bid = st["batch_id"]
        t0 = time.time()
        while True:
            b = self.api.messages.batches.retrieve(bid)
            if b.processing_status == "ended":
                break
            if time.time() - t0 > self.cfg.max_wait_s:
                self.log(f"[label_batch] batch {bid} still {b.processing_status}; collected on a later call")
                return False
            self.sleep(self.cfg.poll_s)
        booked = self._ledger_ids(bid)
        for res in self.api.messages.batches.results(bid):
            cid = res.custom_id
            if cid not in st["requests"]:
                continue
            if res.result.type != "succeeded":
                st["failed"][cid] = res.result.type
                self.stats["failed_results"] += 1
                continue
            m = res.result.message
            u = usage_dict(m.usage)
            if cid not in booked:
                self.guard.record(self.cfg.purpose, cl.model, u, batch=True, batch_id=bid, custom_id=cid,
                                  stop_reason=getattr(m, "stop_reason", None), config=cl.config_id)
            text = message_text(m)
            st.setdefault("raw", {})[cid] = text[:8000]
            got = cl.parse(text)
            if got is None:
                st["failed"][cid] = "unparseable"
                self.stats["unparseable"] += 1
                continue
            labels, evidence = got
            ans = {"labels": {str(k): v for k, v in labels.items()}, "model": cl.model,
                   "usage": u, "cost_usd": cost_usd(cl.model, u, batch=True), "batch_id": bid,
                   "stop_reason": getattr(m, "stop_reason", None)}
            if evidence:
                ans["evidence"] = {str(k): v for k, v in evidence.items()}
            st["answers"][cid] = ans
        st["status"] = "collected"
        st["collected"] = time.strftime("%Y-%m-%dT%H:%M:%S")
        self._save(st)
        return True
