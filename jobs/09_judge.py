"""Job 09: answer judge requests from a file (no Kafka / PostgreSQL wiring).

    python jobs/09_judge.py --requests REQ.jsonl|.parquet --out ANSWERS.jsonl
        [--tiers local,cloud | local | cloud] [--cloud-mode ordinary|batch]
        [--signal p_verdict --threshold 0.9] [--escalate-verdicts met,not_met]
        [--latest-only] [--priority] [--limit N] [--shortcut-no-facts]
        [--cache data/processed/judge/cache.sqlite] [--max-usd 8] [--chunk 64]

Requests: the contract of :mod:`ctm.judge.contract` (``facts`` = fact view, or
``{"note": ...}``). Answers are appended to ``--out``; requests already answered there
are skipped (resumable). Cloud calls go through the spend guard
(``data/processed/judge/spend_ledger.jsonl``, ``--max-usd`` = limit on its total).
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ctm.judge.service import (AnswerCache, EscalationPolicy, JudgeService, read_requests,  # noqa: E402
                               write_answers)

LEDGER = ROOT / "data" / "processed" / "judge" / "spend_ledger.jsonl"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--requests", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--tiers", default="local,cloud")
    ap.add_argument("--cloud-mode", choices=("ordinary", "batch"), default="ordinary")
    ap.add_argument("--signal", default="p_verdict", choices=("p_verdict", "confidence", "never", "always"))
    ap.add_argument("--threshold", type=float, default=0.9)
    ap.add_argument("--escalate-verdicts", default="")
    ap.add_argument("--latest-only", action="store_true")
    ap.add_argument("--priority", action="store_true")
    ap.add_argument("--pair-status", default=None, help="JSON {patient|trial: blocking} for --priority")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--shortcut-no-facts", action="store_true")
    ap.add_argument("--cache", default=str(ROOT / "data" / "processed" / "judge" / "cache.sqlite"))
    ap.add_argument("--max-usd", type=float, default=8.0)
    ap.add_argument("--chunk", type=int, default=64)
    ap.add_argument("--local-concurrency", type=int, default=4)
    args = ap.parse_args(argv)

    from ctm.judge.policy import latest_only, prioritise

    reqs = read_requests(args.requests)
    done = set()
    out = Path(args.out)
    if out.exists():
        done = {json.loads(x)["request_id"] for x in out.read_text(encoding="utf-8").splitlines() if x.strip()}
    reqs = [r for r in reqs if r.request_id not in done]
    if args.latest_only:
        reqs = latest_only(reqs)
    if args.priority:
        pb = None
        if args.pair_status:
            raw = json.loads(Path(args.pair_status).read_text(encoding="utf-8"))
            pb = {tuple(k.split("|", 1)): v for k, v in raw.items()}
        reqs = prioritise(reqs, pb)
    if args.limit:
        reqs = reqs[: args.limit]
    tiers = set(args.tiers.split(","))
    local = cloud = None
    if "local" in tiers:
        from ctm.judge.clients import LocalClient
        local = LocalClient()
    if "cloud" in tiers:
        from ctm.convert.llm import SpendGuard
        from ctm.judge.clients import CloudClient
        cloud = CloudClient(SpendGuard(LEDGER, args.max_usd), purpose="judge:runner")
    signal = args.signal if local is not None else "always"
    pol = EscalationPolicy(signal, args.threshold, tuple(v for v in args.escalate_verdicts.split(",") if v))
    svc = JudgeService(local, cloud, AnswerCache(args.cache), pol, shortcut_no_facts=args.shortcut_no_facts,
                       local_concurrency=args.local_concurrency, cloud_mode=args.cloud_mode)
    out.parent.mkdir(parents=True, exist_ok=True)
    t0 = time.perf_counter()
    n = 0
    tiers_c: dict[str, int] = {}
    for i in range(0, len(reqs), args.chunk):
        ans = svc.judge(reqs[i:i + args.chunk])
        write_answers(out, ans)
        n += len(ans)
        for a in ans:
            tiers_c[a.tier] = tiers_c.get(a.tier, 0) + 1
        el = time.perf_counter() - t0
        print(f"{n}/{len(reqs)} answered, {n / el:.2f}/s, tiers {tiers_c}", flush=True)
    print(json.dumps({"answered": n, "tiers": tiers_c, "seconds": round(time.perf_counter() - t0, 1),
                      "cache_entries": len(svc.cache) if svc.cache is not None else 0}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
