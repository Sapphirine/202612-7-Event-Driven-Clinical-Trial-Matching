"""Model clients for judging: local Ollama (qwen3) and cloud Claude (Sonnet 5.5 by default; Haiku 5.5 selectable).

Local: Ollama's native ``/api/chat`` on localhost with a JSON-schema ``format``
(constrained output), thinking off (``think: false``), optional token logprobs
(used for the escalation signal) and optional repeated sampling.

Cloud: the Anthropic SDK client of :mod:`ctm.convert.llm` (key from ``.env``,
``https://api.anthropic.com`` explicitly, ``ANTHROPIC_BASE_URL`` ignored),
thinking off (Sonnet 5.5: ``between_tools``; Haiku 5.5: ``disabled``), effort low, no sampling
parameters, system prompt cached (5 minutes); ordinary calls or the
Batch API. Every cloud call is priced into a ledger and checked by a
:class:`ctm.convert.llm.SpendGuard` first.
"""
from __future__ import annotations

import math
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable

from ctm.convert.llm import (DEFAULT_MODEL, SpendGuard, cost_usd, message_text, request_params, usage_dict,
                             worst_case_usd)

from .contract import JudgeRequest
from .prompt import JSON_SCHEMA, PROMPT_VERSION, SYSTEMS, parse_answer, user_message

OLLAMA_URL = "http://localhost:11434"
LOCAL_MODEL = "qwen3-8b-ctm"


@dataclass
class ModelReply:
    verdict: str | None
    confidence: float
    evidence: str
    latency_ms: float
    tokens_in: int = 0
    tokens_out: int = 0
    cost_usd: float = 0.0
    model: str = ""
    signal: dict[str, Any] = field(default_factory=dict)  # verdict_prob, sample agreement, ...
    raw: str = ""
    error: str | None = None


# ------------------------------------------------------------------------------------------- local

_VERDICT_STRINGS = ("met", "not_met", "unknown")


def verdict_prob_from_logprobs(logprobs: list[dict] | None) -> dict[str, float] | None:
    """Probability of each verdict at the token where the verdict value starts.

    Ollama reports the model's raw distribution (before the JSON-schema grammar),
    so the top tokens can include tokens the grammar would forbid; the candidates
    that can start one of the three verdict strings are kept and renormalised.
    """
    if not logprobs:
        return None
    text = ""
    for i, tok in enumerate(logprobs):
        if text.rstrip().endswith('"verdict":') or text.rstrip().endswith('"verdict": "') or text.endswith('"verdict":"'):
            # the value token(s): skip a lone quote / space token
            j = i
            while j < len(logprobs) and logprobs[j]["token"].strip() in ('"', ' "', ""):
                j += 1
            if j >= len(logprobs):
                return None
            cands = logprobs[j].get("top_logprobs") or [logprobs[j]]
            mass: dict[str, float] = {}
            for c in cands:
                t = c["token"].strip().lstrip('"')
                if not t:
                    continue
                for v in _VERDICT_STRINGS:
                    if v.startswith(t) or t.startswith(v):
                        mass[v] = mass.get(v, 0.0) + math.exp(c["logprob"])
                        break
            tot = sum(mass.values())
            if tot <= 0:
                return None
            return {v: mass.get(v, 0.0) / tot for v in _VERDICT_STRINGS}
        text += tok["token"]
    return None


class LocalClient:
    """Ollama ``/api/chat`` with constrained JSON output; thread-safe (one httpx client)."""

    def __init__(self, model: str = LOCAL_MODEL, url: str = OLLAMA_URL, timeout: float = 300.0,
                 logprobs: bool = True, num_predict: int = 160, http=None, prompt_version: str = PROMPT_VERSION,
                 num_ctx: int | None = None):
        import httpx

        self.prompt_version = prompt_version
        self.num_ctx = num_ctx
        self.model = model
        self.url = url.rstrip("/")
        self.logprobs = logprobs
        self.num_predict = num_predict
        self._http = http or httpx.Client(timeout=timeout)

    def body(self, req: JudgeRequest, temperature: float = 0.0, seed: int | None = None) -> dict:
        opts: dict[str, Any] = {"temperature": temperature, "num_predict": self.num_predict}
        if seed is not None:
            opts["seed"] = seed
        if self.num_ctx:
            opts["num_ctx"] = self.num_ctx
        b: dict[str, Any] = {
            "model": self.model, "stream": False, "think": False, "format": JSON_SCHEMA, "options": opts,
            "messages": [{"role": "system", "content": SYSTEMS[self.prompt_version]},
                         {"role": "user", "content": user_message(req)}],
        }
        if self.logprobs:
            b["logprobs"] = True
            b["top_logprobs"] = 10
        return b

    def ask(self, req: JudgeRequest, temperature: float = 0.0, seed: int | None = None) -> ModelReply:
        t0 = time.perf_counter()
        try:
            r = self._http.post(f"{self.url}/api/chat", json=self.body(req, temperature, seed))
            r.raise_for_status()
            d = r.json()
        except Exception as e:  # noqa: BLE001 - reported per request
            return ModelReply(None, 0.0, "", (time.perf_counter() - t0) * 1000, model=self.model,
                              error=f"{type(e).__name__}: {e}"[:300])
        dt = (time.perf_counter() - t0) * 1000
        text = (d.get("message") or {}).get("content", "")
        p = parse_answer(text)
        sig: dict[str, Any] = {}
        vp = verdict_prob_from_logprobs(d.get("logprobs"))
        if vp is not None:
            sig["verdict_prob"] = vp
        rep = ModelReply(p[0] if p else None, p[1] if p else 0.0, p[2] if p else "", dt,
                         tokens_in=int(d.get("prompt_eval_count") or 0), tokens_out=int(d.get("eval_count") or 0),
                         model=self.model, signal=sig, raw=text[:500], error=None if p else "unparseable")
        if p and vp is not None:
            sig["p_verdict"] = vp.get(p[0], 0.0)
        return rep

    def ask_samples(self, req: JudgeRequest, k: int, temperature: float = 0.7) -> list[ModelReply]:
        return [self.ask(req, temperature=temperature, seed=1000 + i) for i in range(k)]

    def ask_many(self, reqs: list[JudgeRequest], concurrency: int = 4, **kw) -> list[ModelReply]:
        if concurrency <= 1:
            return [self.ask(r, **kw) for r in reqs]
        with ThreadPoolExecutor(max_workers=concurrency) as ex:
            return list(ex.map(lambda r: self.ask(r, **kw), reqs))


# ------------------------------------------------------------------------------------------- cloud


CLOUD_MODELS = ("claude-sonnet-5-5", "claude-haiku-5-5")


class CloudClient:
    """Claude judge (``model`` in :data:`CLOUD_MODELS`): ordinary calls (cached system prompt) or the Batch API."""

    def __init__(self, guard: SpendGuard, client_factory: Callable[[], Any] | None = None,
                 model: str = DEFAULT_MODEL, max_tokens: int = 300, purpose: str = "judge",
                 prompt_version: str = PROMPT_VERSION, thinking: str = "off", effort: str = "low"):
        """``thinking``: ``"off"`` (default: Sonnet ``between_tools``, Haiku ``disabled``) or ``"adaptive"``
        (Haiku 5.5 only here; thinking tokens are billed as output and count toward ``max_tokens``).
        ``effort``: ``low`` (default) / ``medium`` / ``high``; Haiku 5.5 also accepts ``xhigh`` / ``max`` with
        adaptive thinking only."""
        from ctm.convert.llm import make_client

        if model not in CLOUD_MODELS:
            raise ValueError(f"unknown cloud judge model {model!r}; one of {CLOUD_MODELS}")
        if thinking not in ("off", "adaptive"):
            raise ValueError("thinking must be 'off' or 'adaptive'")
        if thinking == "adaptive" and not model.startswith("claude-haiku"):
            raise ValueError("adaptive thinking is only wired for the Haiku judge")
        if effort not in ("low", "medium", "high", "xhigh", "max") or (thinking == "off" and effort in ("xhigh", "max")):
            raise ValueError(f"effort {effort!r} not allowed with thinking {thinking!r}")
        self.thinking = thinking
        self.effort = effort
        self.prompt_version = prompt_version
        self.guard = guard
        self._factory = client_factory or make_client
        self._client = None
        self.model = model
        self.max_tokens = max_tokens
        self.purpose = purpose

    @property
    def client(self):
        if self._client is None:
            self._client = self._factory()
        return self._client

    def params(self, req: JudgeRequest) -> dict:
        p = request_params(self.model, SYSTEMS[self.prompt_version], user_message(req), self.max_tokens, ttl="5m",
                           thinking="off", effort=self.effort)
        if self.model.startswith("claude-haiku"):
            # Haiku 5.5: "between_tools" returns a 400; thinking off is {"type": "disabled"} (accepted at
            # effort low / medium / high); on is {"type": "adaptive"}. No temperature / top_p / top_k.
            p["thinking"] = {"type": "disabled"} if self.thinking == "off" else {"type": "adaptive"}
        return p

    @property
    def config_id(self) -> str:
        """Model + thinking + effort (+ max_tokens): part of the service key in the answer cache."""
        return f"{self.model}/thinking={self.thinking}/effort={self.effort}/max_tokens={self.max_tokens}"

    def _worst(self, req: JudgeRequest, batch: bool) -> float:
        return worst_case_usd(self.model, len(SYSTEMS[self.prompt_version]) // 3, len(user_message(req)) // 3 + 20, self.max_tokens,
                              batch=batch)

    def _reply(self, msg, dt_ms: float, batch: bool) -> ModelReply:
        u = usage_dict(msg.usage)
        text = message_text(msg)
        p = parse_answer(text)
        return ModelReply(p[0] if p else None, p[1] if p else 0.0, p[2] if p else "", dt_ms,
                          tokens_in=u.get("input_tokens", 0) + u.get("cache_read_input_tokens", 0)
                          + u.get("cache_creation_input_tokens", 0),
                          tokens_out=u.get("output_tokens", 0), cost_usd=cost_usd(self.model, u, batch=batch),
                          model=self.model, raw=text[:500], error=None if p else "unparseable",
                          signal={"usage": u, "stop_reason": getattr(msg, "stop_reason", None)})

    def ask(self, req: JudgeRequest) -> ModelReply:
        worst = self._worst(req, False)
        self.guard.reserve(worst)
        t0 = time.perf_counter()
        try:
            msg = self.client.messages.create(**self.params(req))
        finally:
            self.guard.release(worst)
        dt = (time.perf_counter() - t0) * 1000
        self.guard.record(self.purpose, self.model, usage_dict(msg.usage), batch=False,
                          request_id=req.request_id, prompt_version=self.prompt_version)
        return self._reply(msg, dt, batch=False)

    def ask_many(self, reqs: list[JudgeRequest], concurrency: int = 4) -> list[ModelReply]:
        if concurrency <= 1:
            return [self.ask(r) for r in reqs]
        with ThreadPoolExecutor(max_workers=concurrency) as ex:
            return list(ex.map(self.ask, reqs))

    def ask_batch(self, reqs: list[JudgeRequest], poll_s: float = 20.0, max_wait_s: float = 4 * 3600,
                  log: Callable[[str], None] = print) -> list[ModelReply]:
        """All requests as one Message Batch (50% price); waits for the end; replies in input order."""
        if not reqs:
            return []
        worst = sum(self._worst(r, True) for r in reqs)
        self.guard.reserve(worst)
        try:
            items = [{"custom_id": f"j{i:06d}", "params": self.params(r)} for i, r in enumerate(reqs)]
            t0 = time.perf_counter()
            b = self.client.messages.batches.create(requests=items)
            log(f"judge batch {b.id}: {len(items)} requests, worst case ${worst:.3f}")
            while True:
                b = self.client.messages.batches.retrieve(b.id)
                if b.processing_status == "ended":
                    break
                if time.perf_counter() - t0 > max_wait_s:
                    raise TimeoutError(f"batch {b.id} not finished")
                time.sleep(poll_s)
            wall = (time.perf_counter() - t0) * 1000
            out: dict[int, ModelReply] = {}
            for res in self.client.messages.batches.results(b.id):
                i = int(res.custom_id[1:])
                if res.result.type != "succeeded":
                    out[i] = ModelReply(None, 0.0, "", wall, model=self.model, error=res.result.type)
                    continue
                m = res.result.message
                self.guard.record(self.purpose + ":batch", self.model, usage_dict(m.usage), batch=True,
                                  batch_id=b.id, request_id=reqs[i].request_id, prompt_version=self.prompt_version)
                out[i] = self._reply(m, wall, batch=True)
        finally:
            self.guard.release(worst)
        return [out.get(i, ModelReply(None, 0.0, "", 0.0, model=self.model, error="missing")) for i in range(len(reqs))]
