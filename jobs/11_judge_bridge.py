"""Judge bridge: open judge tasks in PostgreSQL -> judge -> answer messages on the patient-events topic.

Runs on the Windows host (``.venv``) or in the spark container, next to the streaming job
(jobs/08_stream_match.py started with ``--async-judge``). See ``ctm.stream.bridge`` and
docs/results/07_async_judging.md. Examples::

    # stub judge (default; no model, no network), until 60 s without work
    .venv\\Scripts\\python jobs\\11_judge_bridge.py --schema stream --idle-exit 60

    # another judge: any callable judge(requests) -> answers, given as module:function
    .venv\\Scripts\\python jobs\\11_judge_bridge.py --schema stream --judge mypkg.myjudge:judge

Restart: just start it again. Answered-but-undelivered requests are sent first; answers sent twice
are dropped by the operator (same criterion and facts hash already accepted).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.store import sink  # noqa: E402
from ctm.stream.bridge import Bridge, load_judge  # noqa: E402
from ctm.stream.config import EVENTS_TOPIC, kafka_bootstrap, pg_dsn  # noqa: E402


def producer(bootstrap: str):
    from confluent_kafka import Producer

    # same partitioner as the replayer (jobs/07): an answer lands in its patient's partition
    return Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all",
                     "linger.ms": 5, "compression.type": "lz4", "queue.buffering.max.messages": 1_000_000,
                     "queue.buffering.max.kbytes": 1_048_576, "partitioner": "murmur2_random"})


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--schema", default="stream")
    ap.add_argument("--topic", default=EVENTS_TOPIC)
    ap.add_argument("--bootstrap", default=None)
    ap.add_argument("--judge", default="stub", help="module:function (default: ctm.match.judging stub)")
    ap.add_argument("--tasks-per-round", type=int, default=5000)
    ap.add_argument("--judge-batch", type=int, default=500)
    ap.add_argument("--poll", type=float, default=0.5, help="seconds to sleep when there is nothing to do")
    ap.add_argument("--idle-exit", type=float, default=None, help="stop after this many seconds without work")
    ap.add_argument("--max-rounds", type=int, default=None)
    ap.add_argument("--stop-file", default=None, help="stop when this file exists")
    ap.add_argument("--crash-after-flush", type=int, default=None,
                    help="test hook: hard exit after this many producer flushes, before recording them")
    ap.add_argument("--order", choices=("priority", "fifo"), default="priority",
                    help="priority: tasks of pairs with the fewest items left to confirm first; fifo: oldest first")
    ap.add_argument("--all-tasks", action="store_true",
                    help="also judge tasks superseded by a newer request of the same patient and criterion")
    ap.add_argument("--max-per-hour", type=int, default=None, help="cap on tasks handed to the judge per hour")
    ap.add_argument("--stats-out", default=None)
    a = ap.parse_args(argv)

    conn = sink.connect(pg_dsn(), a.schema)
    b = Bridge(conn, producer(a.bootstrap or kafka_bootstrap()), a.topic, load_judge(a.judge),
               tasks_per_round=a.tasks_per_round, judge_batch=a.judge_batch,
               crash_after_flush=a.crash_after_flush, order=a.order, latest_only=not a.all_tasks,
               max_per_hour=a.max_per_hour,
               log=lambda s: print(s, flush=True))
    t0 = time.time()
    n = b.recover()
    print(f"[bridge] schema {a.schema}, judge {a.judge}: recovery delivered {n} answers, cursor {b.cursor}",
          flush=True)
    stop = (lambda: os.path.exists(a.stop_file)) if a.stop_file else None
    st = b.run(idle_exit_s=a.idle_exit, poll_s=a.poll, max_rounds=a.max_rounds, stop=stop)
    st["wall_s"] = round(time.time() - t0, 1)
    print("[bridge] done " + json.dumps(st), flush=True)
    if a.stats_out:
        Path(a.stats_out).write_text(json.dumps(st, indent=1), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
