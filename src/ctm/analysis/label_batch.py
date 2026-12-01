"""Batch labelling for the Experiment 4 validation sample, on the judge's batch machinery.

:class:`LabelBatchRunner` is a :class:`ctm.judge.batch_judge.BatchJudge` whose "questions" are groups of criteria
(one request = one group). Everything about money and resume is inherited unchanged: the spend guard on the judge
ledger (``max_usd`` is the limit on the ledger TOTAL, re-read before every submit), the admission estimate, the
intent file written before the create call, the batch file written before polling, collection by ``custom_id``,
one ledger row per paid result, and no second submit of a question that is in a batch already. Only the request
body (:class:`ClassifyClient`) and the reading of an answer (labels instead of a verdict) differ.
"""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass

from ctm.convert.llm import cost_usd, message_text, request_params, usage_dict, worst_case_usd
from ctm.judge.batch_judge import BatchJudge
from ctm.judge.contract import JudgeRequest

from .label_prompt import PROMPT_VERSION, parse_labels, system_prompt, user_message

HAIKU = "claude-haiku-5-5"
SEP = "\x1f"     # joins (polarity, text) items inside one request's criterion_text


def encode_group(items: list[tuple[str, str]]) -> str:
    return "\n".join(f"{p}{SEP}{' '.join(str(t).split())}" for p, t in items)


def decode_group(s: str) -> list[tuple[str, str]]:
    out = []
    for line in s.split("\n"):
        p, _, t = line.partition(SEP)
        out.append((p, t))
    return out


def group_request(group_id: str, items: list[tuple[str, str]]) -> JudgeRequest:
    """One request for a group of (polarity, text) items. ``facts_hash`` carries the group id so that the same
    texts in a different group are a different question."""
    return JudgeRequest(request_id=group_id, patient_id="", trial_id="", criterion_id=group_id,
                        criterion_text=encode_group(items), criterion_kind="inclusion", ts=0,
                        facts_hash="exp4label:" + group_id, facts={})


def group_id(items: list[tuple[str, str]]) -> str:
    return hashlib.sha1(encode_group(items).encode("utf-8")).hexdigest()[:16]


@dataclass
class ClassifyClient:
    """Request body for the classification prompt (Haiku 5.5, thinking disabled, effort low, cached system)."""

    catalogue_text: str
    max_tokens: int = 400
    model: str = HAIKU
    thinking: str = "off"
    effort: str = "low"
    prompt_version: str = PROMPT_VERSION

    def __post_init__(self):
        self.system = system_prompt(self.catalogue_text)

    @property
    def config_id(self) -> str:
        return f"{self.prompt_version}/{self.model}/thinking={self.thinking}/effort={self.effort}/max_tokens={self.max_tokens}"

    def params(self, req: JudgeRequest) -> dict:
        p = request_params(self.model, self.system, user_message(decode_group(req.criterion_text)), self.max_tokens,
                           ttl="5m", thinking="off", effort=self.effort)
        p["thinking"] = {"type": "disabled"}
        return p

    def _worst(self, req: JudgeRequest, batch: bool) -> float:
        return worst_case_usd(self.model, len(self.system) // 3, len(req.criterion_text) // 3 + 60, self.max_tokens,
                              batch=batch)


class LabelBatchRunner(BatchJudge):
    """``run(groups)`` -> answers by question key; each answer holds ``labels`` (1-based id -> label)."""

    def __init__(self, cfg, catalogue_text: str, max_tokens: int = 400, **kw):
        super().__init__(cfg, **kw)
        self.main = ClassifyClient(catalogue_text, max_tokens=max_tokens)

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
            st.setdefault("raw", {})[cid] = text[:4000]
            labels = parse_labels(text, 10_000)
            if labels is None:
                st["failed"][cid] = "unparseable"
                self.stats["unparseable"] += 1
                continue
            st["answers"][cid] = {"labels": {str(k): v for k, v in labels.items()}, "model": cl.model,
                                  "usage": u, "cost_usd": cost_usd(cl.model, u, batch=True), "batch_id": bid,
                                  "stop_reason": getattr(m, "stop_reason", None)}
        st["status"] = "collected"
        st["collected"] = time.strftime("%Y-%m-%dT%H:%M:%S")
        self._save(st)
        return True
