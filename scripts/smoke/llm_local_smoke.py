"""Smoke test for the local tier: Ollama through its OpenAI-compatible endpoint.

Sends the 5 (patient summary, criterion) pairs, asks for the JSON verdict, and reports
JSON validity, time to first token, tokens/second and GPU memory.

Run:  python scripts/smoke/llm_local_smoke.py
"""
from __future__ import annotations

import json
import subprocess
import sys
import time

import httpx

sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parent))
from llm_common import JUDGE_SCHEMA, PAIRS, SYSTEM_PROMPT, env_or, load_env, user_message, validate  # noqa: E402


def gpu_mem() -> str:
    try:
        out = subprocess.run(
            ["nvidia-smi", "--query-gpu=memory.used,memory.total", "--format=csv,noheader"],
            capture_output=True, text=True, timeout=10,
        ).stdout.strip()
        return out
    except Exception as e:  # noqa: BLE001
        return f"n/a ({e})"


def ollama_ps(base: str) -> list[dict]:
    root = base.rsplit("/v1", 1)[0]
    try:
        return httpx.get(f"{root}/api/ps", timeout=10).json().get("models", [])
    except Exception:  # noqa: BLE001
        return []


def one_call(client: httpx.Client, base: str, model: str, summary: str, criterion: str) -> dict:
    body = {
        "model": model,
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": user_message(summary, criterion)},
        ],
        "stream": True,
        "stream_options": {"include_usage": True},
        "temperature": 0,
        "max_tokens": 400,
        # Qwen3 is a hybrid thinking model; turn thinking off for this short task.
        "reasoning_effort": "none",
        "response_format": {
            "type": "json_schema",
            "json_schema": {"name": "verdict", "schema": JUDGE_SCHEMA, "strict": True},
        },
    }
    t0 = time.perf_counter()
    ttft = None
    text = []
    usage = {}
    with client.stream("POST", f"{base}/chat/completions", json=body) as r:
        r.raise_for_status()
        for line in r.iter_lines():
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                break
            ev = json.loads(data)
            if ev.get("usage"):
                usage = ev["usage"]
            for ch in ev.get("choices", []):
                piece = (ch.get("delta") or {}).get("content") or ""
                if piece:
                    if ttft is None:
                        ttft = time.perf_counter() - t0
                    text.append(piece)
    total = time.perf_counter() - t0
    out_tok = usage.get("completion_tokens", 0)
    gen_time = total - (ttft or 0)
    return {
        "text": "".join(text),
        "ttft_s": ttft,
        "total_s": total,
        "prompt_tokens": usage.get("prompt_tokens"),
        "completion_tokens": out_tok,
        "tok_per_s": (out_tok / gen_time) if gen_time > 0 and out_tok else None,
    }


def main() -> None:
    env = load_env()
    base = env_or(env, "OLLAMA_BASE_URL", "http://localhost:11434/v1").rstrip("/")
    model = env_or(env, "OLLAMA_MODEL", "qwen3:8b-q4_K_M")
    print(f"endpoint={base} model={model}")
    print(f"GPU before load: {gpu_mem()}")

    with httpx.Client(timeout=300) as client:
        # Warm-up (loads weights into VRAM); not counted.
        t0 = time.perf_counter()
        one_call(client, base, model, PAIRS[0][0], PAIRS[0][1])
        print(f"warm-up (model load + first answer): {time.perf_counter() - t0:.1f}s")
        print(f"GPU after load:  {gpu_mem()}")
        for m in ollama_ps(base):
            print(f"ollama ps: {m.get('name')} size={m.get('size', 0)/1e9:.2f}GB "
                  f"in_vram={m.get('size_vram', 0)/1e9:.2f}GB ctx={m.get('context_length')}")

        ok_n = 0
        rows = []
        for i, (summary, criterion, expected) in enumerate(PAIRS, 1):
            r = one_call(client, base, model, summary, criterion)
            ok, obj, why = validate(r["text"])
            ok_n += ok
            rows.append(r)
            label = obj.get("label") if obj else None
            print(f"[{i}] valid={ok}{'' if ok else ' (' + why + ')'} label={label} expected={expected} "
                  f"conf={obj.get('confidence') if obj else None} "
                  f"ttft={r['ttft_s']:.2f}s total={r['total_s']:.2f}s "
                  f"in={r['prompt_tokens']} out={r['completion_tokens']} "
                  f"tok/s={r['tok_per_s'] or 0:.1f}")
            print(f"    -> {r['text'][:200]}")

    tps = [r["tok_per_s"] for r in rows if r["tok_per_s"]]
    ttfts = [r["ttft_s"] for r in rows if r["ttft_s"] is not None]
    print(f"\nvalid JSON: {ok_n}/{len(PAIRS)}")
    print(f"mean tok/s: {sum(tps)/len(tps):.1f}   mean TTFT: {sum(ttfts)/len(ttfts):.2f}s   "
          f"mean total: {sum(r['total_s'] for r in rows)/len(rows):.2f}s")
    print(f"GPU at end: {gpu_mem()}")


if __name__ == "__main__":
    main()
