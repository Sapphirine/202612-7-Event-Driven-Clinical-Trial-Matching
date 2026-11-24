"""Anthropic client, prices, spend ledger and hard spend guard.

* The key is read from the repo-root ``.env`` (``ANTHROPIC_API_KEY``) at run time
  and handed straight to the SDK client; it is never printed, logged or written.
* The client always talks to ``https://api.anthropic.com``: ``base_url`` is set
  explicitly and the shell's ``ANTHROPIC_BASE_URL`` / ``ANTHROPIC_AUTH_TOKEN``
  are removed from this process's environment before the client is built.
* Every API response's ``usage`` is priced and appended to a JSON-lines ledger.
  :class:`SpendGuard` refuses a call when ledger total + the call's worst-case
  cost would pass the limit given on the command line.
"""
from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
ANTHROPIC_URL = "https://api.anthropic.com"
DEFAULT_MODEL = "claude-sonnet-5-5"

# USD per million tokens, standard (non-batch) rates; Batch API = 50% of all of them.
PRICES: dict[str, dict[str, float]] = {
    "claude-sonnet-5-5": {"in": 2.00, "out": 10.00, "cw5m": 2.50, "cw1h": 4.00, "cr": 0.10},
    "claude-haiku-5-5": {"in": 0.10, "out": 0.50, "cw5m": 0.125, "cw1h": 0.20, "cr": 0.01},
}
BATCH_FACTOR = 0.5


def load_env_file(path: Path | None = None) -> dict[str, str]:
    """KEY=VALUE lines of the repo-root .env (no shell expansion; values are never printed)."""
    path = path or (ROOT / ".env")
    env: dict[str, str] = {}
    if not path.exists():
        raise SystemExit(".env not found at repo root")
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def make_client(timeout: float = 300.0, max_retries: int = 4):
    """Anthropic SDK client bound to https://api.anthropic.com with the .env key."""
    import anthropic

    for var in ("ANTHROPIC_BASE_URL", "ANTHROPIC_AUTH_TOKEN"):
        os.environ.pop(var, None)
    key = load_env_file().get("ANTHROPIC_API_KEY", "")
    if not key:
        raise SystemExit("ANTHROPIC_API_KEY missing in .env")
    return anthropic.Anthropic(api_key=key, base_url=ANTHROPIC_URL, timeout=timeout, max_retries=max_retries)


def usage_dict(u: Any) -> dict[str, int]:
    """Normalise an SDK usage object (or dict) into plain token counts."""
    if u is None:
        return {}
    d = u if isinstance(u, dict) else (u.model_dump() if hasattr(u, "model_dump") else dict(u))
    out = {
        "input_tokens": int(d.get("input_tokens") or 0),
        "output_tokens": int(d.get("output_tokens") or 0),
        "cache_read_input_tokens": int(d.get("cache_read_input_tokens") or 0),
        "cache_creation_input_tokens": int(d.get("cache_creation_input_tokens") or 0),
    }
    cc = d.get("cache_creation") or {}
    if isinstance(cc, dict) and (cc.get("ephemeral_1h_input_tokens") or cc.get("ephemeral_5m_input_tokens")):
        out["cache_write_1h"] = int(cc.get("ephemeral_1h_input_tokens") or 0)
        out["cache_write_5m"] = int(cc.get("ephemeral_5m_input_tokens") or 0)
    return out


def cost_usd(model: str, u: dict[str, int], batch: bool = False) -> float:
    pr = PRICES[model]
    w1h = u.get("cache_write_1h")
    w5m = u.get("cache_write_5m")
    if w1h is None and w5m is None:
        w5m, w1h = u.get("cache_creation_input_tokens", 0), 0
    c = (u.get("input_tokens", 0) * pr["in"] + u.get("output_tokens", 0) * pr["out"]
         + (w5m or 0) * pr["cw5m"] + (w1h or 0) * pr["cw1h"]
         + u.get("cache_read_input_tokens", 0) * pr["cr"]) / 1e6
    return c * (BATCH_FACTOR if batch else 1.0)


def worst_case_usd(model: str, prefix_tokens: int, fresh_tokens: int, max_tokens: int, batch: bool = False,
                   ttl: str = "5m") -> float:
    """Upper bound of one request: prefix written to cache, fresh input, every output token used."""
    pr = PRICES[model]
    c = (prefix_tokens * pr["cw1h" if ttl == "1h" else "cw5m"] + fresh_tokens * pr["in"]
         + max_tokens * pr["out"]) / 1e6
    return c * (BATCH_FACTOR if batch else 1.0)


class BudgetExceeded(RuntimeError):
    pass


@dataclass
class SpendGuard:
    """Append-only ledger of priced API usage + a hard limit on its total."""

    ledger: Path
    limit_usd: float

    def __post_init__(self) -> None:
        self.ledger = Path(self.ledger)
        self.ledger.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._reserved = 0.0

    def total(self) -> float:
        if not self.ledger.exists():
            return 0.0
        t = 0.0
        for line in self.ledger.read_text(encoding="utf-8").splitlines():
            if line.strip():
                t += json.loads(line).get("usd", 0.0)
        return t

    def reserve(self, worst_usd: float) -> None:
        """Raise BudgetExceeded unless total + reserved + worst <= limit; else hold the reservation."""
        with self._lock:
            tot = self.total() + self._reserved
            if tot + worst_usd > self.limit_usd:
                raise BudgetExceeded(f"spend guard: ledger ${tot:.4f} + next call worst case ${worst_usd:.4f} "
                                     f"> limit ${self.limit_usd:.2f}")
            self._reserved += worst_usd

    def release(self, worst_usd: float) -> None:
        with self._lock:
            self._reserved = max(0.0, self._reserved - worst_usd)

    def record(self, purpose: str, model: str, usage: dict[str, int], batch: bool, **extra) -> float:
        usd = cost_usd(model, usage, batch=batch)
        row = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "purpose": purpose, "model": model,
               "mode": "batch" if batch else "ordinary", "usage": usage, "usd": round(usd, 8), **extra}
        with self._lock:
            with self.ledger.open("a", encoding="utf-8") as f:
                f.write(json.dumps(row) + "\n")
        return usd


def message_text(msg: Any) -> str:
    content = msg.content if hasattr(msg, "content") else msg.get("content", [])
    out = []
    for b in content:
        t = b.type if hasattr(b, "type") else b.get("type")
        if t == "text":
            out.append(b.text if hasattr(b, "text") else b.get("text", ""))
    return "".join(out)


def parse_json_object(text: str) -> dict | None:
    """Parse the model's JSON answer.

    Tolerates code fences and prose around the object. If the answer contains several JSON
    objects (the model sometimes writes an answer, then "Correction - here is the complete
    output:" and a second one), the LAST complete object with a "results" list wins.
    """
    t = text.strip()
    if t.startswith("```"):
        t = t.split("\n", 1)[1] if "\n" in t else t
        if t.rstrip().endswith("```"):
            t = t.rstrip()[:-3]
    try:
        obj = json.loads(t)
        return obj if isinstance(obj, dict) else None
    except json.JSONDecodeError:
        pass
    dec = json.JSONDecoder()
    found: list[dict] = []
    i = t.find("{")
    while i >= 0:
        try:
            obj, end = dec.raw_decode(t, i)
        except json.JSONDecodeError:
            i = t.find("{", i + 1)
            continue
        if isinstance(obj, dict):
            found.append(obj)
        i = t.find("{", end)
    with_results = [o for o in found if isinstance(o.get("results"), list)]
    if with_results:
        return with_results[-1]
    return found[-1] if found else None


def request_params(model: str, system_text: str, user_text: str, max_tokens: int, *, ttl: str = "5m",
                   thinking: str = "off", effort: str = "low") -> dict:
    """Messages API parameters (shared by ordinary calls and Batch API requests).

    Thinking off on Sonnet 5.5 is ``{"type": "between_tools"}`` (``disabled`` is rejected),
    valid at effort high or below.
    """
    cache = {"type": "ephemeral"} if ttl == "5m" else {"type": "ephemeral", "ttl": ttl}
    p: dict = {
        "model": model,
        "max_tokens": max_tokens,
        "system": [{"type": "text", "text": system_text, "cache_control": cache}],
        "messages": [{"role": "user", "content": user_text}],
        "output_config": {"effort": effort},
    }
    p["thinking"] = {"type": "between_tools"} if thinking == "off" else {"type": "adaptive"}
    return p
