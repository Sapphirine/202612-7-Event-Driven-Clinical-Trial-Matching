"""The judging service: cache -> (optional no-facts shortcut) -> local model -> escalate to cloud.

* No-facts shortcut (``shortcut_no_facts``): a request whose fact view has no recorded
  fact gets ``not_met`` (exclusion) / ``unknown`` (inclusion) without a model call.
* Answer cache: key = (criterion text hash, facts_hash, prompt version, service key =
  local model, cloud model, escalation policy, shortcut). The
  same criterion text with the same relevant facts gets the same answer, across
  patients and trials. (``facts_hash`` covers neither age/sex nor the request
  time; see :mod:`ctm.judge.facts`.)
* Escalation: the local answer is kept when the :class:`EscalationPolicy` trusts it,
  otherwise the request goes to the cloud tier (ordinary calls, or one Batch API
  batch when ``cloud_mode="batch"``). The policy was chosen on the TrialGPT dev
  split (docs/experiments/3_judge_accuracy.md).
* Ledgers: every answer gets latency and cost; cloud calls go through the
  :class:`~ctm.convert.llm.SpendGuard`.
* Cloud limits (used by :mod:`ctm.judge.bridge_adapter`): ``cloud_quota(n)``
  returns how many of ``n`` escalations may go to the cloud now (e.g. an hourly
  cap). An escalation that is not sent - over the quota, refused by the spend
  guard, or a failed cloud call - keeps the local answer when there is a usable
  one (``extra["cloud_skipped"]`` says why) and that answer is NOT cached, so the
  same question is re-checked later. ``on_cloud_skip="unknown"`` answers
  ``unknown`` instead of keeping the local answer.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, Iterable

from ctm.convert.llm import BudgetExceeded

from .clients import CloudClient, LocalClient, ModelReply
from .contract import JudgeAnswer, JudgeRequest
from .facts import is_uninformative
from .prompt import PROMPT_VERSION


class AnswerCache:
    """SQLite answer cache keyed by (criterion text hash, facts_hash, prompt version, service key).

    The service key names the tiers that can produce an answer (local model, cloud model, escalation
    policy, shortcut; :meth:`JudgeService.service_key`). Without it a cache shared by two configurations
    would serve, for example, a Haiku answer to a service that re-checks with Sonnet, or an unchecked
    local rule-out to a service that re-checks rule-outs. (Table ``answers_v2``; the old table
    ``answers`` without the service key is left alone and never read.)
    """

    def __init__(self, path: str | Path | None):
        self.path = str(path) if path else ":memory:"
        if path:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(self.path, check_same_thread=False)
        self._lock = threading.Lock()
        self._db.execute("CREATE TABLE IF NOT EXISTS answers_v2 (text_hash TEXT, facts_hash TEXT, prompt_version TEXT, "
                         "service TEXT, verdict TEXT, confidence REAL, tier TEXT, model TEXT, evidence TEXT, "
                         "created TEXT, PRIMARY KEY (text_hash, facts_hash, prompt_version, service))")
        self._db.commit()
        self.hits = 0
        self.misses = 0

    def get(self, req: JudgeRequest, prompt_version: str = PROMPT_VERSION, service: str = "") -> dict | None:
        with self._lock:
            row = self._db.execute("SELECT verdict, confidence, tier, model, evidence FROM answers_v2 WHERE "
                                   "text_hash=? AND facts_hash=? AND prompt_version=? AND service=?",
                                   (req.cache_key_text, req.facts_hash, prompt_version, service)).fetchone()
        if row is None:
            self.misses += 1
            return None
        self.hits += 1
        return {"verdict": row[0], "confidence": row[1], "tier": row[2], "model": row[3], "evidence": row[4]}

    def put(self, req: JudgeRequest, a: JudgeAnswer, service: str = "") -> None:
        if a.tier == "cache" or a.verdict is None:
            return
        with self._lock:
            self._db.execute("INSERT OR REPLACE INTO answers_v2 VALUES (?,?,?,?,?,?,?,?,?,?)",
                             (req.cache_key_text, req.facts_hash, a.prompt_version, service, a.verdict, a.confidence,
                              a.tier, a.model, a.evidence, a.answered_at))
            self._db.commit()

    def __len__(self) -> int:
        with self._lock:
            return self._db.execute("SELECT count(*) FROM answers_v2").fetchone()[0]


@dataclass
class EscalationPolicy:
    """When is a local answer trusted?

    ``signal``: ``"p_verdict"`` (token probability of the chosen verdict, from
    logprobs), ``"confidence"`` (the model's stated confidence), ``"never"``
    (always keep local), ``"always"`` (always escalate).
    ``threshold``: keep the local answer when signal >= threshold.
    ``escalate_verdicts``: verdicts that always escalate regardless of the signal;
    the special value ``"rule_out"`` escalates every answer that would rule the
    patient out (an exclusion ``met`` or an inclusion ``not_met``).
    """

    signal: str = "p_verdict"
    threshold: float = 0.9
    escalate_verdicts: tuple[str, ...] = ()

    def trust(self, req: JudgeRequest, rep: ModelReply) -> tuple[bool, str]:
        if rep.verdict is None:
            return False, "local answer unusable"
        if self.signal == "always":
            return False, "policy: always escalate"
        if self.signal == "never":
            return True, "policy: never escalate"
        if rep.verdict in self.escalate_verdicts:
            return False, f"verdict {rep.verdict} always escalates"
        if "rule_out" in self.escalate_verdicts and (
                (req.criterion_kind == "exclusion" and rep.verdict == "met")
                or (req.criterion_kind == "inclusion" and rep.verdict == "not_met")):
            return False, "answer would rule the patient out"
        v = rep.signal.get("p_verdict") if self.signal == "p_verdict" else rep.confidence
        if v is None:
            v = rep.confidence  # no logprobs returned: fall back to the stated confidence
        return (v >= self.threshold), f"{self.signal}={v:.3f} vs {self.threshold}"

    def to_dict(self) -> dict:
        return {"signal": self.signal, "threshold": self.threshold, "escalate_verdicts": list(self.escalate_verdicts)}


@dataclass
class JudgeService:
    local: LocalClient | None
    cloud: CloudClient | None
    cache: AnswerCache | None = None
    policy: EscalationPolicy = field(default_factory=EscalationPolicy)
    shortcut_no_facts: bool = False
    local_concurrency: int = 4
    cloud_concurrency: int = 4
    cloud_mode: str = "ordinary"        # or "batch"
    log: Callable[[str], None] = print
    prompt_version: str = PROMPT_VERSION   # must match the clients' prompt version (cache key)
    cloud_quota: Callable[[int], int] | None = None   # how many escalations may go to the cloud now
    on_cloud_skip: str = "local"           # "local": keep the local answer; "unknown": answer unknown

    def service_key(self) -> str:
        """What can answer in this configuration (part of the cache key)."""
        loc = getattr(self.local, "model", None) if self.local is not None else None
        cld = (getattr(self.cloud, "config_id", None) or getattr(self.cloud, "model", None)) if self.cloud is not None else None
        pol = self.policy.to_dict()
        return (f"local={loc or '-'};cloud={cld or '-'};policy={pol['signal']}:{pol['threshold']}:"
                f"{','.join(pol['escalate_verdicts'])};shortcut={int(self.shortcut_no_facts)}")

    def _ask_cloud(self, ereqs: list[JudgeRequest]) -> list[ModelReply]:
        """Cloud replies in order; a refused (spend guard) or failed call becomes an unusable reply."""
        if self.cloud_mode == "batch":
            try:
                return self.cloud.ask_batch(ereqs, log=self.log)
            except BudgetExceeded as e:
                return [ModelReply(None, 0.0, "", 0.0, error=f"spend guard: {e}"[:300]) for _ in ereqs]
        ask = getattr(self.cloud, "ask", None)
        if ask is None:
            return self.cloud.ask_many(ereqs, concurrency=self.cloud_concurrency)

        def one(r):
            try:
                return ask(r)
            except BudgetExceeded as e:
                return ModelReply(None, 0.0, "", 0.0, error=f"spend guard: {e}"[:300])
            except Exception as e:  # noqa: BLE001 - one failed call must not lose the others
                return ModelReply(None, 0.0, "", 0.0, error=f"{type(e).__name__}: {e}"[:300])
        if self.cloud_concurrency <= 1:
            return [one(r) for r in ereqs]
        with ThreadPoolExecutor(max_workers=self.cloud_concurrency) as ex:
            return list(ex.map(one, ereqs))

    def _skipped(self, req: JudgeRequest, rep: ModelReply | None, extra: dict, why: str) -> JudgeAnswer:
        """An escalation that got no cloud answer: keep the local answer (or unknown); never cached."""
        extra = {**extra, "cloud_skipped": why}
        if rep is not None and rep.verdict is not None and self.on_cloud_skip == "local":
            return self._answer(req, rep, "local", extra)
        return JudgeAnswer.for_request(req, verdict="unknown", confidence=0.0, tier="local" if rep else "rule",
                                       model=rep.model if rep else "none", evidence=f"not judged: {why}",
                                       prompt_version=self.prompt_version,
                                       latency_ms=round(rep.latency_ms, 1) if rep else 0.0, cost_usd=0.0,
                                       extra=extra)

    def _answer(self, req: JudgeRequest, rep: ModelReply, tier: str, extra: dict) -> JudgeAnswer:
        return JudgeAnswer.for_request(
            req, verdict=rep.verdict or "unknown", confidence=round(rep.confidence, 3) if rep.verdict else 0.0,
            tier=tier, model=rep.model, evidence=rep.evidence, prompt_version=self.prompt_version,
            latency_ms=round(rep.latency_ms, 1), cost_usd=round(rep.cost_usd, 7),
            extra={**extra, "tokens_in": rep.tokens_in, "tokens_out": rep.tokens_out,
                   **({"error": rep.error} if rep.error else {}),
                   **({"p_verdict": round(rep.signal["p_verdict"], 4)} if "p_verdict" in rep.signal else {})})

    def judge(self, reqs: Iterable[JudgeRequest]) -> list[JudgeAnswer]:
        reqs = list(reqs)
        skey = self.service_key()
        out: dict[int, JudgeAnswer] = {}
        todo: list[int] = []
        seen: dict[tuple[str, str], int] = {}
        dup: dict[int, int] = {}
        for i, r in enumerate(reqs):
            t0 = time.perf_counter()
            c = self.cache.get(r, self.prompt_version, skey) if self.cache is not None else None
            if c is not None:
                out[i] = JudgeAnswer.for_request(r, verdict=c["verdict"], confidence=c["confidence"], tier="cache",
                                                 model=c["model"], evidence=c["evidence"],
                                                 prompt_version=self.prompt_version,
                                                 latency_ms=round((time.perf_counter() - t0) * 1000, 3), cost_usd=0.0,
                                                 extra={"cached_from": c["tier"]})
                continue
            if self.shortcut_no_facts and "note" not in r.facts and is_uninformative(r.facts):
                # judge-v2 screening convention, measured: with no relevant record the cloud judge answered
                # not_met for all 137 exclusion and unknown for all 27 inclusion criteria tried
                v = "not_met" if r.criterion_kind == "exclusion" else "unknown"
                out[i] = JudgeAnswer.for_request(r, verdict=v, confidence=1.0, tier="rule", model="none",
                                                 evidence="no recorded facts behind the criterion's dependencies",
                                                 prompt_version=self.prompt_version, latency_ms=0.0, cost_usd=0.0)
                continue
            k = (r.cache_key_text, r.facts_hash)
            if k in seen:            # same question twice in this call: ask once
                dup[i] = seen[k]
                continue
            seen[k] = i
            todo.append(i)
        escalate: list[tuple[int, dict]] = []
        local_rep: dict[int, ModelReply] = {}
        if self.local is not None and self.policy.signal != "always":
            reps = self.local.ask_many([reqs[i] for i in todo], concurrency=self.local_concurrency)
            for i, rep in zip(todo, reps):
                ok, why = self.policy.trust(reqs[i], rep)
                if ok or self.cloud is None:
                    out[i] = self._answer(reqs[i], rep, "local", {"why": why})
                else:
                    local_rep[i] = rep
                    escalate.append((i, {"why": why, "local_verdict": rep.verdict,
                                         "local_latency_ms": round(rep.latency_ms, 1)}))
        else:
            escalate = [(i, {"why": "no local tier"}) for i in todo]
        if escalate and self.cloud is not None:
            n_ok = len(escalate) if self.cloud_quota is None else max(0, min(len(escalate),
                                                                            self.cloud_quota(len(escalate))))
            for i, extra in escalate[n_ok:]:
                out[i] = self._skipped(reqs[i], local_rep.get(i), extra, "cloud cap reached")
            escalate = escalate[:n_ok]
            reps = self._ask_cloud([reqs[i] for i, _ in escalate]) if escalate else []
            for (i, extra), rep in zip(escalate, reps):
                if rep.verdict is None and rep.error and (i in local_rep or rep.error.startswith("spend guard")):
                    out[i] = self._skipped(reqs[i], local_rep.get(i), extra, rep.error)
                    continue
                a = self._answer(reqs[i], rep, "cloud", extra)
                a.latency_ms = round(a.latency_ms + extra.get("local_latency_ms", 0.0), 1)
                out[i] = a
        for i in todo:
            if i in out and self.cache is not None and "cloud_skipped" not in out[i].extra:
                self.cache.put(reqs[i], out[i], skey)
        for i, j in dup.items():
            src = out[j]
            out[i] = JudgeAnswer.for_request(reqs[i], verdict=src.verdict, confidence=src.confidence, tier="cache",
                                             model=src.model, evidence=src.evidence, prompt_version=self.prompt_version,
                                             latency_ms=0.0, cost_usd=0.0, extra={"cached_from": src.tier})
        return [out[i] for i in range(len(reqs))]


def write_answers(path: str | Path, answers: Iterable[JudgeAnswer], append: bool = True) -> int:
    n = 0
    with open(path, "a" if append else "w", encoding="utf-8") as f:
        for a in answers:
            f.write(json.dumps(a.to_dict(), ensure_ascii=False) + "\n")
            n += 1
    return n


def read_requests(path: str | Path) -> list[JudgeRequest]:
    p = Path(path)
    if p.suffix == ".parquet":
        import pandas as pd

        rows = pd.read_parquet(p).to_dict(orient="records")
        for r in rows:
            if isinstance(r.get("facts"), str):
                r["facts"] = json.loads(r["facts"])
    else:
        rows = [json.loads(x) for x in p.read_text(encoding="utf-8").splitlines() if x.strip()]
    return [JudgeRequest.from_dict(r) for r in rows]

