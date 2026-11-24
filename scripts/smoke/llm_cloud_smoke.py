"""Smoke test for the cloud tier: Anthropic Messages API, called directly with httpx.

1. One tiny request to check the key works (and print the rate-limit headers).
2. The same 5 (patient summary, criterion) pairs as the local test, with structured
   output (JSON schema) and prompt caching on the fixed system prompt.

The key is read from the repo-root .env at run time and is never printed.
The request always goes to https://api.anthropic.com (ANTHROPIC_BASE_URL is ignored).

Run:  python scripts/smoke/llm_cloud_smoke.py [--thinking off|low] [--model ID]
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from llm_common import (  # noqa: E402
    ANTHROPIC_URL, JUDGE_SCHEMA, PAIRS, SYSTEM_PROMPT, anthropic_headers, load_env,
    ratelimit_headers, user_message, validate,
)

# Standard (non-batch) USD per million tokens, from the official pricing page (2026-11-24).
PRICES = {
    "claude-sonnet-5-5": {"in": 2.00, "out": 10.00, "cw5m": 2.50, "cr": 0.10},
    "claude-haiku-5-5": {"in": 0.10, "out": 0.50, "cw5m": 0.125, "cr": 0.01},
}


def thinking_params(mode: str) -> dict:
    # Sonnet 5.5 rejects {"type": "disabled"}; "between_tools" is the thinking-off switch
    # (only valid at effort high or below). "low" = adaptive thinking at low effort.
    if mode == "off":
        return {"thinking": {"type": "between_tools"}, "output_config": {"effort": "low"}}
    return {"thinking": {"type": "adaptive"}, "output_config": {"effort": "low"}}


def build_request(model: str, summary: str, criterion: str, mode: str) -> dict:
    p = thinking_params(mode)
    p["output_config"]["format"] = {"type": "json_schema", "schema": JUDGE_SCHEMA}
    return {
        "model": model,
        "max_tokens": 1024,
        "system": [{"type": "text", "text": SYSTEM_PROMPT, "cache_control": {"type": "ephemeral"}}],
        "messages": [{"role": "user", "content": user_message(summary, criterion)}],
        **p,
    }


def text_of(msg: dict) -> str:
    return "".join(b.get("text", "") for b in msg.get("content", []) if b.get("type") == "text")


def cost(model: str, u: dict, batch: bool = False) -> float:
    pr = PRICES.get(model)
    if not pr:
        return float("nan")
    c = (u.get("input_tokens", 0) * pr["in"] + u.get("output_tokens", 0) * pr["out"]
         + u.get("cache_creation_input_tokens", 0) * pr["cw5m"]
         + u.get("cache_read_input_tokens", 0) * pr["cr"]) / 1e6
    return c * (0.5 if batch else 1.0)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--thinking", choices=["off", "low"], default="off")
    ap.add_argument("--model", default=None)
    ap.add_argument("--skip-ping", action="store_true")
    args = ap.parse_args()

    env = load_env()
    model = args.model or env.get("ANTHROPIC_MODEL") or "claude-sonnet-5-5"
    headers = anthropic_headers(env)
    url = f"{ANTHROPIC_URL}/v1/messages"
    print(f"endpoint={url} model={model} thinking={args.thinking}")

    total_cost = 0.0
    with httpx.Client(timeout=120) as client:
        if not args.skip_ping:
            body = {"model": model, "max_tokens": 16, "thinking": {"type": "between_tools"},
                    "messages": [{"role": "user", "content": "Reply with the single word OK."}]}
            t0 = time.perf_counter()
            r = client.post(url, headers=headers, json=body)
            dt = time.perf_counter() - t0
            if r.status_code != 200:
                print(f"ping failed: HTTP {r.status_code} {r.text[:300]}")
                raise SystemExit(1)
            m = r.json()
            total_cost += cost(model, m["usage"])
            print(f"ping: HTTP 200 in {dt:.2f}s, model={m.get('model')}, reply={text_of(m)!r}, "
                  f"usage={m['usage'].get('input_tokens')}in/{m['usage'].get('output_tokens')}out")
            print("rate-limit headers:")
            for k, v in sorted(ratelimit_headers(r.headers).items()):
                print(f"  {k}: {v}")

        ok_n = 0
        lat = []
        for i, (summary, criterion, expected) in enumerate(PAIRS, 1):
            body = build_request(model, summary, criterion, args.thinking)
            t0 = time.perf_counter()
            r = client.post(url, headers=headers, json=body)
            dt = time.perf_counter() - t0
            if r.status_code != 200:
                print(f"[{i}] HTTP {r.status_code}: {r.text[:400]}")
                continue
            m = r.json()
            u = m["usage"]
            c = cost(model, u)
            total_cost += c
            lat.append(dt)
            txt = text_of(m)
            ok, obj, why = validate(txt)
            ok_n += ok
            print(f"[{i}] valid={ok}{'' if ok else ' (' + why + ')'} label={obj.get('label') if obj else None} "
                  f"expected={expected} conf={obj.get('confidence') if obj else None} "
                  f"latency={dt:.2f}s stop={m.get('stop_reason')} "
                  f"in={u.get('input_tokens')} cache_write={u.get('cache_creation_input_tokens')} "
                  f"cache_read={u.get('cache_read_input_tokens')} out={u.get('output_tokens')} "
                  f"cost=${c:.5f}")
            print(f"    -> {txt[:200]}")

    print(f"\nvalid JSON: {ok_n}/{len(PAIRS)}   mean latency: {sum(lat)/max(len(lat),1):.2f}s   "
          f"total spend this run: ${total_cost:.4f}")


if __name__ == "__main__":
    main()
