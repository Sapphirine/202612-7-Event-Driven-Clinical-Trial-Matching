"""Live demo judge: answer pending text-criterion questions one at a time while the live stream runs.

    .venv\\Scripts\\python.exe scripts\\demo_live_judge.py                      # stub: no model call, no cost
    .venv\\Scripts\\python.exe scripts\\demo_live_judge.py --mode live --max-usd 0.50 --max-requests 300

The questions, their order and the caps are described in ``ctm.judge.live``. The worker reads and writes the
live schema only (``stream_live``: judge_tasks, judge_chunks, judge_deliveries) and sends the answers on the
live topic, where the stream applies them. It stops at the first cap reached, on ``--max-minutes``, or when the
stop file ``data/processed/demo_live/judge.stop`` exists; its status (mode, model, spent, phase, errors, stop
reason) is in ``data/processed/demo_live/judge_status.json`` and in ``GET /api/pipeline``.

Live mode keeps ``--demo-reserve`` calls (default 40) and ``--demo-reserve-usd`` (default 0.05) for sent records:
background questions stop before that reserve (the worker keeps running and answers sent records until the full
caps) and are paced at ``--background-per-min`` (default 6), so with the 240 calls ``demo_live.py`` passes the
background allowance (200 calls) lasts about 33 minutes.

Live mode calls Claude Haiku 5.5 through the spend ledger (``data/processed/judge/spend_ledger.jsonl``) with an
API key from ``.env``; ``--max-usd`` above 1.00 is refused.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

SCHEMA = "stream_live"
TOPIC = "patient-events-live"
DEMO_DIR = REPO / "data" / "processed" / "demo_live"


def parse(argv=None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=("stub", "live"), default="stub")
    ap.add_argument("--max-usd", type=float, default=0.50, help="spend cap of this run, US$ (at most 1.00)")
    ap.add_argument("--max-requests", type=int, default=300, help="model calls in this run")
    ap.add_argument("--rate", type=float, default=1.0, help="model calls per second")
    ap.add_argument("--max-minutes", type=float, default=None,
                    help="stop after this many minutes (sent records are then not answered either)")
    ap.add_argument("--select-limit", type=int, default=20, help="questions taken per look-up")
    ap.add_argument("--demo-reserve", type=int, default=None,
                    help="calls kept for sent records (live default 40, stub 0)")
    ap.add_argument("--demo-reserve-usd", type=float, default=None,
                    help="US$ of --max-usd kept for sent records (live default 0.05, stub 0)")
    ap.add_argument("--background-per-min", type=float, default=None,
                    help="background model calls per minute (live default 6; stub: not paced)")
    a = ap.parse_args(argv)
    resolve_defaults(a)
    return a


def resolve_defaults(a: argparse.Namespace) -> None:
    """Live: a reserve for sent records and a background pace; stub calls cost nothing and are not held back."""
    from ctm.judge.live import LIVE_BACKGROUND_PER_MIN, LIVE_DEMO_RESERVE_REQUESTS, LIVE_DEMO_RESERVE_USD

    live = a.mode == "live"
    if a.demo_reserve is None:
        a.demo_reserve = min(LIVE_DEMO_RESERVE_REQUESTS, a.max_requests) if live and a.max_requests >= 0 else 0
    if a.demo_reserve_usd is None:
        a.demo_reserve_usd = min(LIVE_DEMO_RESERVE_USD, a.max_usd) if live and a.max_usd >= 0 else 0.0
    if a.background_per_min is None and live:
        a.background_per_min = LIVE_BACKGROUND_PER_MIN


def main(argv=None) -> int:
    a = parse(argv)
    from ctm.api.settings import load_env
    from ctm.judge.live import LiveJudge, LiveJudgeConfig, cap_line, check_caps, make_asker

    try:
        check_caps(a.mode, a.max_usd, a.max_requests, a.rate, a.demo_reserve, a.demo_reserve_usd,
                   a.background_per_min)
    except ValueError as e:
        print(f"[live-judge] refused: {e}", file=sys.stderr)
        return 2
    load_env()
    from confluent_kafka import Producer

    from ctm.store import sink
    from ctm.stream.config import kafka_bootstrap, pg_dsn

    DEMO_DIR.mkdir(parents=True, exist_ok=True)
    stop_file = DEMO_DIR / "judge.stop"
    stop_file.unlink(missing_ok=True)
    conn = sink.connect(pg_dsn(), SCHEMA)
    prod = Producer({"bootstrap.servers": kafka_bootstrap(), "enable.idempotence": True, "acks": "all",
                     "linger.ms": 5, "partitioner": "murmur2_random"})
    try:
        asker = make_asker(a.mode, a.max_usd)
    except ValueError as e:
        print(f"[live-judge] refused: {e}", file=sys.stderr)
        return 2
    if a.mode == "live":
        print(cap_line(asker, a.max_usd, a.max_requests, a.demo_reserve, a.demo_reserve_usd), flush=True)
    cfg = LiveJudgeConfig(mode=a.mode, max_usd=a.max_usd, max_requests=a.max_requests, rate=a.rate,
                          demo_reserve_requests=a.demo_reserve, demo_reserve_usd=a.demo_reserve_usd,
                          background_per_min=a.background_per_min,
                          select_limit=a.select_limit, status_path=DEMO_DIR / "judge_status.json",
                          asked_path=DEMO_DIR / f"asked_{a.mode}.jsonl", label=f"live-demo-{a.mode}",
                          injections_path=DEMO_DIR / "injections.jsonl")
    lj = LiveJudge(conn, prod, TOPIC, asker, cfg, log=lambda m: print(m, flush=True))
    pace = f"background {a.background_per_min:g}/min" if a.background_per_min else "background not paced"
    print(f"[live-judge] mode {a.mode}, model {asker.model}, cap US${a.max_usd:.2f} / {a.max_requests} calls, "
          f"{a.rate}/s, {pace}; schema {SCHEMA}, topic {TOPIC}", flush=True)
    t0 = time.time()
    st = lj.run(should_stop=stop_file.exists, max_wall_s=a.max_minutes * 60 if a.max_minutes else None)
    print(f"[live-judge] stopped after {time.time() - t0:.0f} s: {json.dumps(st, default=str)}", flush=True)
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
