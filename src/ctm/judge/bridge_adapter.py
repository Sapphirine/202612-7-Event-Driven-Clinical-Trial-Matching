"""The judging service behind the stream's judge bridge (``jobs/11_judge_bridge.py --judge ...``).

Use::

    python jobs/11_judge_bridge.py --schema stream --judge ctm.judge.bridge_adapter:judge

Contract (``ctm.stream.bridge``): ``judge(requests) -> answers``. Each request is a dict with
``request_id, patient_id, trial_id, criterion_id, criterion_text, criterion_kind, ts, facts_hash, facts``
(the fact view stored with the task; any of the ids, ``ts`` or ``facts`` may be ``None``) plus the
bridge's hints ``pair_blocking`` / ``pair_to_confirm``. Each answer is a dict carrying
``criterion_id, facts_hash, verdict, confidence, tier, model, evidence, prompt_version, latency_ms,
cost_usd, answered_at``. A request the adapter cannot answer is simply left out (the bridge keeps its
task open).

What happens to a request (the service, :class:`ctm.judge.service.JudgeService`):

1. answer cache (criterion text hash, facts_hash, prompt version);
2. no-facts shortcut: no recorded fact behind the criterion -> ``not_met`` (exclusion) / ``unknown``
   (inclusion), no model call; a task without a stored fact view -> ``unknown``, no model call;
3. local model (Ollama on localhost);
4. **cloud re-check only of local answers that would rule the patient out** (exclusion ``met`` /
   inclusion ``not_met``) and of unusable local answers - only when the cloud is switched on. Within
   one call, escalations of the pairs closest to a decision (smallest ``pair_to_confirm``) go first;
   a rolling hourly cap and the spend guard bound the cloud calls. An escalation that is not sent keeps
   the local answer, marked ``cloud_skipped`` and not cached (so it is checked again when asked again).

Configuration: environment variables, optionally overridden by a JSON file named in ``CTM_JUDGE_CONFIG``
(keys = the variable names without the ``CTM_JUDGE_`` prefix, lower case). **Default: local only, cloud
off** - nothing costs money unless ``CTM_JUDGE_CLOUD=1`` AND a spend limit are set.

=============================  ==============================================  ==========================
variable                       meaning                                         default
=============================  ==============================================  ==========================
``CTM_JUDGE_LOCAL``            use the local model                             ``1``
``CTM_JUDGE_LOCAL_MODEL``      Ollama model                                    ``qwen3-8b-ctm``
``CTM_JUDGE_LOCAL_URL``        Ollama URL (must be localhost)                  ``http://localhost:11434``
``CTM_JUDGE_LOCAL_CONCURRENCY`` parallel local requests                        ``4``
``CTM_JUDGE_CLOUD``            cloud re-check on                               ``0``
``CTM_JUDGE_MAX_USD``          spend-guard limit on the ledger TOTAL (US$);    none (required with cloud)
                               required when the cloud is on
``CTM_JUDGE_LEDGER``           spend ledger                                    ``data/processed/judge/spend_ledger.jsonl``
``CTM_JUDGE_CLOUD_PER_HOUR``   cloud calls per rolling hour                    ``200``
``CTM_JUDGE_CLOUD_CONCURRENCY`` parallel cloud calls                           ``4``
``CTM_JUDGE_ESCALATE``         ``rule_out`` (re-check rule-outs) or ``none``   ``rule_out``
``CTM_JUDGE_ON_CLOUD_SKIP``    ``local`` or ``unknown`` for unsent escalations ``local``
``CTM_JUDGE_SHORTCUT``         no-facts shortcut                               ``1``
``CTM_JUDGE_CACHE``            SQLite answer cache (``none`` = in memory)      ``data/processed/judge/cache.sqlite``
=============================  ==============================================  ==========================
"""
from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from .contract import JudgeAnswer, JudgeRequest
from .prompt import PROMPT_VERSION
from .service import AnswerCache, EscalationPolicy, JudgeService

ROOT = Path(__file__).resolve().parents[3]
PROJECT_JUDGE_CAP_USD = 35.0   # total project cloud cap $60 minus the closed rules ledger ($24.28), rounded down
PREFIX = "CTM_JUDGE_"


class ConfigError(ValueError):
    pass


def _bool(v: Any) -> bool:
    return str(v).strip().lower() in ("1", "true", "yes", "on")


@dataclass
class AdapterConfig:
    local: bool = True
    local_model: str = "qwen3-8b-ctm"
    local_url: str = "http://localhost:11434"
    local_concurrency: int = 4
    cloud: bool = False
    max_usd: float | None = None
    ledger: str = str(ROOT / "data" / "processed" / "judge" / "spend_ledger.jsonl")
    cloud_per_hour: int = 200
    cloud_concurrency: int = 4
    escalate: str = "rule_out"
    on_cloud_skip: str = "local"
    shortcut: bool = True
    cache: str = str(ROOT / "data" / "processed" / "judge" / "cache.sqlite")
    # batch path (judge_batch)
    allow_over_cap: bool = False
    batch_model: str = "claude-haiku-5-5"
    batch_thinking: str = "adaptive"
    batch_effort: str = "low"
    batch_max_tokens: int = 2000
    batch_chunk: int = 10_000
    batch_poll_s: float = 30.0
    batch_max_wait_s: float = 3600.0
    batch_dir: str = str(ROOT / "data" / "processed" / "judge" / "batches")
    escalate_max_usd: float | None = None
    run: str = ""                 # namespace for drain chunk ids (CTM_JUDGE_RUN); required with chunk_id
    explicit: tuple = ()          # option names set explicitly (env / file)

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "AdapterConfig":
        env = dict(os.environ if env is None else env)
        vals: dict[str, Any] = {k[len(PREFIX):].lower(): v for k, v in env.items() if k.startswith(PREFIX)}
        path = vals.pop("config", None)
        if path:
            vals.update({str(k).lower(): v for k, v in json.loads(Path(path).read_text(encoding="utf-8")).items()})
        cfg = cls()
        for name, f in cls.__dataclass_fields__.items():
            if name not in vals or vals[name] in (None, ""):
                continue
            v = vals[name]
            if f.type in ("bool", bool):
                v = _bool(v)
            elif f.type in ("int", int):
                v = int(v)
            elif "float" in str(f.type):
                v = float(v)
            else:
                v = str(v)
            setattr(cfg, name, v)
        cfg.explicit = tuple(sorted(k for k in vals if vals[k] not in (None, "")))
        cfg.check()
        return cfg

    def check(self) -> None:
        if not self.local and not self.cloud:
            raise ConfigError("CTM_JUDGE_LOCAL=0 and CTM_JUDGE_CLOUD=0: no tier left to answer")
        if self.cloud and (self.max_usd is None or self.max_usd <= 0):
            raise ConfigError("CTM_JUDGE_CLOUD=1 needs CTM_JUDGE_MAX_USD (limit on the spend ledger total)")
        if self.max_usd is not None and self.max_usd > PROJECT_JUDGE_CAP_USD and not self.allow_over_cap:
            raise ConfigError(f"CTM_JUDGE_MAX_USD={self.max_usd} is above the project cap for the judge ledger "
                              f"(${PROJECT_JUDGE_CAP_USD:.2f}); set CTM_JUDGE_ALLOW_OVER_CAP=1 only if that is intended")
        if self.escalate_max_usd is not None and self.max_usd is not None and self.escalate_max_usd > self.max_usd:
            raise ConfigError("CTM_JUDGE_ESCALATE_MAX_USD cannot be above CTM_JUDGE_MAX_USD")
        if self.escalate not in ("rule_out", "none"):
            raise ConfigError("CTM_JUDGE_ESCALATE must be rule_out or none")
        if self.on_cloud_skip not in ("local", "unknown"):
            raise ConfigError("CTM_JUDGE_ON_CLOUD_SKIP must be local or unknown")
        host = self.local_url.split("//", 1)[-1].split("/", 1)[0].split(":", 1)[0]
        if self.local and host not in ("localhost", "127.0.0.1", "[::1]"):
            raise ConfigError("CTM_JUDGE_LOCAL_URL must point at localhost")

    def public(self) -> dict:
        return {k: getattr(self, k) for k in self.__dataclass_fields__}


class HourlyCap:
    """Rolling one-hour cap: ``take(n)`` grants up to ``n`` and records what it granted."""

    def __init__(self, per_hour: int, clock: Callable[[], float] = time.time):
        self.per_hour = per_hour
        self.clock = clock
        self._t: list[float] = []
        self._lock = threading.Lock()

    def take(self, n: int) -> int:
        with self._lock:
            now = self.clock()
            self._t = [x for x in self._t if now - x < 3600]
            k = max(0, min(n, self.per_hour - len(self._t)))
            self._t += [now] * k
            return k


def _to_request(d: dict) -> JudgeRequest:
    kind = d.get("criterion_kind") or "inclusion"
    if kind not in ("inclusion", "exclusion"):
        kind = "inclusion" if str(kind).startswith("inc") else "exclusion"
    return JudgeRequest(str(d.get("request_id") or ""), str(d.get("patient_id") or ""), str(d.get("trial_id") or ""),
                        str(d["criterion_id"]), d.get("criterion_text") or "", kind,
                        int(d["ts"]) if d.get("ts") is not None else 0, str(d["facts_hash"]), d.get("facts") or {})


@dataclass
class BridgeJudge:
    """``judge(requests) -> answers`` around one :class:`JudgeService`."""

    service: JudgeService
    stats: dict = field(default_factory=lambda: {"calls": 0, "requests": 0, "answers": 0, "no_view": 0,
                                                 "no_text": 0, "by_tier": {}, "cloud_skipped": 0, "cost_usd": 0.0})

    def __call__(self, requests: list[dict]) -> list[dict]:
        self.stats["calls"] += 1
        self.stats["requests"] += len(requests)
        out: list[dict] = []
        todo: list[tuple[float, int, JudgeRequest]] = []
        for k, d in enumerate(requests):
            req = _to_request(d)
            if not req.criterion_text.strip():
                self.stats["no_text"] += 1        # criterion text missing: leave the task open
                continue
            if d.get("facts") is None:
                self.stats["no_view"] += 1
                out.append(JudgeAnswer.for_request(
                    req, verdict="unknown", confidence=0.0, tier="rule", model="none",
                    evidence="no fact view stored with the task", prompt_version=self.service.prompt_version,
                    latency_ms=0.0, cost_usd=0.0).to_dict())
                continue
            tc = d.get("pair_to_confirm")
            todo.append((float(tc) if tc is not None else float("inf"), k, req))
        todo.sort(key=lambda t: (t[0], t[1]))   # cloud quota goes to the pairs closest to a decision
        if todo:
            for a in self.service.judge([r for _, _, r in todo]):
                d = a.to_dict()
                out.append(d)
                t = self.stats["by_tier"]
                t[a.tier] = t.get(a.tier, 0) + 1
                self.stats["cost_usd"] += a.cost_usd or 0.0
                if "cloud_skipped" in a.extra:
                    self.stats["cloud_skipped"] += 1
        self.stats["answers"] += len(out)
        return out


def build(cfg: AdapterConfig, *, local=None, cloud=None, clock: Callable[[], float] = time.time,
          log: Callable[[str], None] = print) -> BridgeJudge:
    """The adapter for a configuration. ``local`` / ``cloud`` replace the real clients (tests)."""
    cfg.check()
    if cfg.local and local is None:
        from .clients import LocalClient

        local = LocalClient(model=cfg.local_model, url=cfg.local_url)
    if not cfg.local:
        local = None
    if cfg.cloud and cloud is None:
        from ctm.convert.llm import SpendGuard

        from .clients import CloudClient

        cloud = CloudClient(SpendGuard(Path(cfg.ledger), float(cfg.max_usd)), purpose="judge:bridge")
    if not cfg.cloud:
        cloud = None
    # keep every local answer except rule-outs (and unusable answers, which never pass trust())
    policy = EscalationPolicy("p_verdict", 0.0, ("rule_out",) if cfg.escalate == "rule_out" else ())
    if cloud is None:
        policy = EscalationPolicy("never")
    if local is None:
        policy = EscalationPolicy("always")
    cache = AnswerCache(None if cfg.cache.lower() in ("none", ":memory:") else cfg.cache)
    svc = JudgeService(local, cloud, cache, policy, shortcut_no_facts=cfg.shortcut,
                       local_concurrency=cfg.local_concurrency, cloud_concurrency=cfg.cloud_concurrency,
                       log=log, prompt_version=PROMPT_VERSION,
                       cloud_quota=HourlyCap(cfg.cloud_per_hour, clock).take if cloud is not None else None,
                       on_cloud_skip=cfg.on_cloud_skip)
    bj = BridgeJudge(svc)
    log(f"[judge adapter] local={'on' if local else 'off'} cloud={'on' if cloud else 'off'} "
        f"(per hour {cfg.cloud_per_hour}, limit ${cfg.max_usd}) escalate={cfg.escalate} shortcut={cfg.shortcut}")
    return bj


def batch_config(cfg: AdapterConfig) -> "BatchJudgeConfig":
    """The batch path's configuration. Sonnet re-check only when CTM_JUDGE_ESCALATE=rule_out is set
    explicitly AND CTM_JUDGE_ESCALATE_MAX_USD > 0 (the per-request default ``rule_out`` does not count)."""
    from .batch_judge import BatchJudgeConfig

    if not cfg.cloud:
        raise ConfigError("judge_batch needs CTM_JUDGE_CLOUD=1 and CTM_JUDGE_MAX_USD (it only uses the cloud)")
    esc = ("escalate" in cfg.explicit and cfg.escalate == "rule_out"
           and cfg.escalate_max_usd is not None and cfg.escalate_max_usd > 0)
    return BatchJudgeConfig(max_usd=float(cfg.max_usd), ledger=Path(cfg.ledger), batch_dir=Path(cfg.batch_dir),
                            cache_path=None if cfg.cache.lower() in ("none", ":memory:") else Path(cfg.cache),
                            model=cfg.batch_model, thinking=cfg.batch_thinking, effort=cfg.batch_effort,
                            max_tokens=cfg.batch_max_tokens, chunk=cfg.batch_chunk, escalate=esc,
                            escalate_max_usd=float(cfg.escalate_max_usd or 0.0), shortcut=cfg.shortcut,
                            poll_s=cfg.batch_poll_s, max_wait_s=cfg.batch_max_wait_s)


_BATCH = None
_BATCH_RUN = ""


def judge_batch(requests: list[dict], chunk_id: int | None = None) -> list[dict]:
    """The bridge / drain batch entry point (``--judge-batch ctm.judge.bridge_adapter:judge_batch``).

    Off unless CTM_JUDGE_CLOUD=1 and CTM_JUDGE_MAX_USD are set; see :mod:`ctm.judge.batch_judge`.
    ``chunk_id`` (the drain's chunk, an integer unique within one drain schema) is recorded with the batches
    under the namespace CTM_JUDGE_RUN, which is then required (e.g. the drain schema name), so chunks of two
    runs never share a key. A repeat call for a chunk picks up the batch it already started; nothing is paid
    twice (resume works by question identity, with or without a chunk id)."""
    global _BATCH, _BATCH_RUN
    from .batch_judge import BatchJudge

    with _LOCK:
        if _BATCH is None:
            cfg = AdapterConfig.from_env()
            _BATCH = BatchJudge(batch_config(cfg))
            _BATCH_RUN = cfg.run
    if chunk_id is not None and not _BATCH_RUN:
        raise ConfigError("judge_batch was called with chunk_id but CTM_JUDGE_RUN is not set; set it to a name "
                          "unique to this drain (e.g. the drain schema) so chunk ids of different runs never collide")
    return _BATCH(requests, chunk_id=chunk_id, run=_BATCH_RUN or None)


_DEFAULT: BridgeJudge | None = None
_LOCK = threading.Lock()


def judge(requests: list[dict]) -> list[dict]:
    """The bridge entry point (``--judge ctm.judge.bridge_adapter:judge``); configured from the environment."""
    global _DEFAULT
    with _LOCK:
        if _DEFAULT is None:
            _DEFAULT = build(AdapterConfig.from_env())
    return _DEFAULT(requests)


__all__ = ["AdapterConfig", "BridgeJudge", "ConfigError", "HourlyCap", "batch_config", "build", "judge", "judge_batch"]
