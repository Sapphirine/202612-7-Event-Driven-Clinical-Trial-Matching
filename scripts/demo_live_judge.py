"""Live demo judge: answer pending text-criterion questions one at a time while the live stream runs.

    .venv\\Scripts\\python.exe scripts\\demo_live_judge.py                      # stub: no model call, no cost
    .venv\\Scripts\\python.exe scripts\\demo_live_judge.py --mode live --max-usd 0.50 --max-requests 300

The questions, their order and the caps are described in ``ctm.judge.live``. The worker reads and writes the
live schema only (``stream_live``: judge_tasks, judge_chunks, judge_deliveries) and sends the answers on the
live topic, where the stream applies them. It stops at the first cap reached, on ``--max-minutes``, or when the
stop file ``data/processed/demo_live/judge.stop`` exists; its status (mode, model, spent, stop reason) is in
``data/processed/demo_live/judge_status.json`` and in ``GET /api/pipeline``.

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
    ap.add_argument("--max-minutes", type=float, default=None, help="stop after this many minutes")
    ap.add_argument("--select-limit", type=int, default=20, help="questions taken per look-up")
    return ap.parse_args(argv)


def main(argv=None) -> int:
    a = parse(argv)
    from ctm.api.settings import load_env
    from ctm.judge.live import LiveJudge, LiveJudgeConfig, cap_line, check_caps, make_asker

    try:
        check_caps(a.mode, a.max_usd, a.max_requests, a.rate)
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
        print(cap_line(asker, a.max_usd, a.max_requests), flush=True)
    cfg = LiveJudgeConfig(mode=a.mode, max_usd=a.max_usd, max_requests=a.max_requests, rate=a.rate,
                          select_limit=a.select_limit, status_path=DEMO_DIR / "judge_status.json",
                          asked_path=DEMO_DIR / f"asked_{a.mode}.jsonl", label=f"live-demo-{a.mode}",
                          injections_path=DEMO_DIR / "injections.jsonl")
    lj = LiveJudge(conn, prod, TOPIC, asker, cfg, log=lambda m: print(m, flush=True))
    print(f"[live-judge] mode {a.mode}, model {asker.model}, cap US${a.max_usd:.2f} / {a.max_requests} calls, "
          f"{a.rate}/s; schema {SCHEMA}, topic {TOPIC}", flush=True)
    t0 = time.time()
    st = lj.run(should_stop=stop_file.exists, max_wall_s=a.max_minutes * 60 if a.max_minutes else None)
    print(f"[live-judge] stopped after {time.time() - t0:.0f} s: {json.dumps(st, default=str)}", flush=True)
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
