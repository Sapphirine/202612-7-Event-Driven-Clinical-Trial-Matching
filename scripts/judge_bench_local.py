"""Local judging throughput on the GPU: judgements/s at several client concurrencies.

    python scripts/judge_bench_local.py --requests data/processed/judge/r4/sample_requests.jsonl \
        --n 64 --concurrency 1,4,8 [--url http://localhost:11434] [--label default]

Uses real R4 requests (structured fact views). Logprobs on, as in the service.
Appends one JSON line per setting to data/processed/judge/bench/local_throughput.jsonl.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ctm.judge.clients import LocalClient  # noqa: E402
from ctm.judge.service import read_requests  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--requests", default=str(ROOT / "data/processed/judge/r4/sample_requests.jsonl"))
    ap.add_argument("--n", type=int, default=64)
    ap.add_argument("--concurrency", default="1,4,8")
    ap.add_argument("--url", default="http://localhost:11434")
    ap.add_argument("--label", default="default")
    ap.add_argument("--no-logprobs", action="store_true")
    ap.add_argument("--num-ctx", type=int, default=None)
    args = ap.parse_args()
    reqs = read_requests(args.requests)[: args.n]
    cl = LocalClient(url=args.url, logprobs=not args.no_logprobs, num_ctx=args.num_ctx)
    cl.ask(reqs[0])  # warm-up (model load)
    out = ROOT / "data/processed/judge/bench/local_throughput.jsonl"
    out.parent.mkdir(parents=True, exist_ok=True)
    for c in (int(x) for x in args.concurrency.split(",")):
        t0 = time.perf_counter()
        reps = cl.ask_many(reqs, concurrency=c)
        wall = time.perf_counter() - t0
        ok = [r for r in reps if r.verdict is not None]
        tin = sum(r.tokens_in for r in reps)
        tout = sum(r.tokens_out for r in reps)
        lat = sorted(r.latency_ms for r in reps)
        row = {"label": args.label, "concurrency": c, "n": len(reqs), "ok": len(ok), "wall_s": round(wall, 2),
               "judgements_per_s": round(len(reqs) / wall, 3), "tokens_in_mean": round(tin / len(reqs), 1),
               "tokens_out_mean": round(tout / len(reqs), 1), "out_tokens_per_s": round(tout / wall, 1),
               "latency_ms_p50": round(lat[len(lat) // 2]), "latency_ms_p95": round(lat[int(0.95 * len(lat))]),
               "logprobs": not args.no_logprobs, "num_ctx": args.num_ctx}
        print(json.dumps(row), flush=True)
        with out.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row) + "\n")


if __name__ == "__main__":
    main()
