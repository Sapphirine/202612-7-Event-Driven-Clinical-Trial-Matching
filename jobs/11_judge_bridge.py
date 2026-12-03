"""Judge bridge: open judge tasks in PostgreSQL -> judge -> answer messages on the patient-events topic.

Runs on the Windows host (``.venv``) or in the spark container, next to the streaming job
(jobs/08_stream_match.py started with ``--async-judge``). See ``ctm.stream.bridge`` and
docs/architecture.md (the LLM judge loop). Examples::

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


def drain(a, conn) -> int:
    from ctm.stream.drain import BatchDrain

    spec = a.judge_batch or "stub"
    fn = load_judge("ctm.match.judging:stub_judge_batch" if spec == "stub" else spec)
    patients = None
    if a.patients_file:
        patients = [ln.strip() for ln in Path(a.patients_file).read_text(encoding="utf-8").splitlines() if ln.strip()]
    crash = None
    if a.crash_after:
        at, _, n = a.crash_after.partition(":")
        crash = (at, int(n))
    need_kafka = not a.dry_run or a.fetch_views
    d = BatchDrain(conn, producer(a.bootstrap or kafka_bootstrap()) if need_kafka else None, a.topic, fn,
                   chunk_size=a.chunk_size, max_requests=a.max_requests, max_usd=a.max_usd,
                   usd_per_request=a.usd_per_request, patients=patients, max_to_confirm=a.max_to_confirm,
                   limit=a.limit, order=a.order, include_ruled_out=a.include_ruled_out,
                   view_timeout_s=a.view_timeout, label=a.label, crash_after=crash,
                   log=lambda s: print(s, flush=True))
    t0 = time.time()
    if a.dry_run:
        out = d.dry_run(one_per_pair=bool(a.one_per_pair or a.rounds), first=a.first, fetch_views=a.fetch_views)
        print("[drain] dry run (nothing sent) " + json.dumps(out), flush=True)
    elif a.one_per_pair or a.rounds:
        out = d.run_rounds(rounds=a.rounds, first=a.first, apply_timeout_s=a.apply_timeout)
        out["wall_s"] = round(time.time() - t0, 1)
        print("[drain] done " + json.dumps(out), flush=True)
    else:
        out = d.run()
        out["wall_s"] = round(time.time() - t0, 1)
        print("[drain] done " + json.dumps(out), flush=True)
    if a.stats_out:
        Path(a.stats_out).write_text(json.dumps(out, indent=1), encoding="utf-8")
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--schema", default="stream")
    ap.add_argument("--topic", default=EVENTS_TOPIC)
    ap.add_argument("--bootstrap", default=None)
    ap.add_argument("--judge", default="stub", help="module:function (default: ctm.match.judging stub)")
    ap.add_argument("--tasks-per-round", type=int, default=5000)
    ap.add_argument("--per-call", type=int, default=500, help="continuous mode: tasks per judge call")
    d = ap.add_argument_group("batch drain (after the end of the window; a slow, priced batch judge)")
    d.add_argument("--judge-batch", default=None, metavar="MODULE:FUNCTION",
                   help="drain mode: function(list of request dicts) -> list of answer dicts (any order, maybe "
                        "fewer); 'stub' = ctm.match.judging:stub_judge_batch")
    d.add_argument("--patients-file", default=None, help="only these patient ids (one per line)")
    d.add_argument("--max-to-confirm", type=int, default=None,
                   help="only pairs with at most N items left: every pending item on the pair counts (text, "
                        "rule-unknown, partial rule, human, unobservable, unclear polarity) = pair_status.blocking")
    d.add_argument("--limit", type=int, default=None, help="at most this many latest requests")
    d.add_argument("--include-ruled-out", action="store_true", help="also pairs already ruled out")
    d.add_argument("--chunk-size", type=int, default=1000, help="requests per judge call")
    d.add_argument("--dry-run", action="store_true", help="send nothing; print what would be sent "
                   "(with --one-per-pair: round 1 only)")
    d.add_argument("--fetch-views", action="store_true",
                   help="dry run: fetch the fact views first (stream must run; no judge call, no result changes) so "
                        "the with-facts / zero-facts split and the paid count are exact")
    d.add_argument("--max-requests", type=int, default=None, help="budget: requests sent in total (this schema)")
    d.add_argument("--max-usd", type=float, default=None, help="budget: estimated dollars in total (this schema)")
    d.add_argument("--usd-per-request", type=float, default=0.00012,
                   help="for estimates and --max-usd (default: measured batch price of the chosen cloud "
                        "configuration on our structured requests)")
    d.add_argument("--one-per-pair", action="store_true",
                   help="rounds: at most one pending text criterion per candidate pair per round; the next round "
                        "only asks pairs that are still candidates")
    d.add_argument("--rounds", type=int, default=None, help="round mode with at most N rounds (implies --one-per-pair)")
    d.add_argument("--first", choices=("given", "likely-rule-out"), default="given",
                   help="round mode: which criterion of a pair goes first")
    d.add_argument("--apply-timeout", type=float, default=900, help="round mode: seconds to wait for the stream")
    d.add_argument("--label", default="", help="label stored with each chunk")
    d.add_argument("--view-timeout", type=float, default=900, help="seconds to wait for fact views")
    d.add_argument("--crash-after", default=None, metavar="sent:N|answered:N",
                   help="test hook: hard exit after chunk N was sent (before storing answers) or answered "
                        "(before delivering)")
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
    if a.judge_batch or a.dry_run:
        return drain(a, conn)
    b = Bridge(conn, producer(a.bootstrap or kafka_bootstrap()), a.topic, load_judge(a.judge),
               tasks_per_round=a.tasks_per_round, judge_batch=a.per_call,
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
