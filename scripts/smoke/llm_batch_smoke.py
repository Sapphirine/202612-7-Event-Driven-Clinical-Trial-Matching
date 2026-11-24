"""Smoke test for the Anthropic Message Batches API (50% price, asynchronous).

Submits the same 5 criterion-judgment requests as llm_cloud_smoke.py as ONE batch,
polls until it ends, downloads the results, and reports validity, token usage
(including prompt-cache hits inside the batch) and end-to-end time.

The key is read from the repo-root .env at run time and is never printed.
All calls go to https://api.anthropic.com (ANTHROPIC_BASE_URL is ignored).

Run:  python scripts/smoke/llm_batch_smoke.py [--thinking off|low] [--poll 10] [--max-wait 3600]
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from llm_common import ANTHROPIC_URL, PAIRS, anthropic_headers, load_env, validate  # noqa: E402
from llm_cloud_smoke import build_request, cost, text_of  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--thinking", choices=["off", "low"], default="off")
    ap.add_argument("--model", default=None)
    ap.add_argument("--poll", type=float, default=10.0, help="seconds between status checks")
    ap.add_argument("--max-wait", type=float, default=3600.0)
    args = ap.parse_args()

    env = load_env()
    model = args.model or env.get("ANTHROPIC_MODEL") or "claude-sonnet-5-5"
    headers = anthropic_headers(env)
    base = f"{ANTHROPIC_URL}/v1/messages/batches"

    requests = []
    for i, (summary, criterion, _exp) in enumerate(PAIRS, 1):
        requests.append({"custom_id": f"pair-{i}",
                         "params": build_request(model, summary, criterion, args.thinking)})

    with httpx.Client(timeout=120) as client:
        t0 = time.perf_counter()
        r = client.post(base, headers=headers, json={"requests": requests})
        if r.status_code != 200:
            print(f"batch create failed: HTTP {r.status_code} {r.text[:500]}")
            raise SystemExit(1)
        b = r.json()
        bid = b["id"]
        print(f"batch accepted: id={bid} status={b['processing_status']} model={model} "
              f"requests={len(requests)} expires_at={b.get('expires_at')}")

        while True:
            time.sleep(args.poll)
            r = client.get(f"{base}/{bid}", headers=headers)
            r.raise_for_status()
            b = r.json()
            el = time.perf_counter() - t0
            print(f"  t={el:6.1f}s status={b['processing_status']} counts={b['request_counts']}")
            if b["processing_status"] == "ended":
                break
            if el > args.max_wait:
                print("max wait reached; batch still running (it is not cancelled). "
                      f"Check later with GET {base}/{bid}")
                raise SystemExit(2)
        t_end = time.perf_counter() - t0

        r = client.get(b["results_url"], headers=headers)
        r.raise_for_status()
        t_res = time.perf_counter() - t0

    expected = {f"pair-{i}": e for i, (_s, _c, e) in enumerate(PAIRS, 1)}
    ok_n = 0
    total_cost = 0.0
    tot = {"input_tokens": 0, "output_tokens": 0, "cache_creation_input_tokens": 0,
           "cache_read_input_tokens": 0}
    rows = [json.loads(line) for line in r.text.splitlines() if line.strip()]
    for row in sorted(rows, key=lambda x: x["custom_id"]):   # results come back in any order
        cid = row["custom_id"]
        res = row["result"]
        if res["type"] != "succeeded":
            print(f"[{cid}] {res['type']}: {json.dumps(res)[:300]}")
            continue
        m = res["message"]
        u = m["usage"]
        for k in tot:
            tot[k] += u.get(k) or 0
        c = cost(model, u, batch=True)
        total_cost += c
        txt = text_of(m)
        ok, obj, why = validate(txt)
        ok_n += ok
        print(f"[{cid}] valid={ok}{'' if ok else ' (' + why + ')'} label={obj.get('label') if obj else None} "
              f"expected={expected[cid]} in={u.get('input_tokens')} "
              f"cache_write={u.get('cache_creation_input_tokens')} cache_read={u.get('cache_read_input_tokens')} "
              f"out={u.get('output_tokens')} batch_cost=${c:.5f}")

    print(f"\nvalid JSON: {ok_n}/{len(PAIRS)}")
    print(f"end-to-end: submit->ended {t_end:.1f}s, results downloaded at {t_res:.1f}s")
    print(f"tokens: {tot}")
    print(f"spend (batch price = 50% of standard): ${total_cost:.4f}")


if __name__ == "__main__":
    main()
