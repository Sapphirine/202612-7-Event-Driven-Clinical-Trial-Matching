"""Job 13: the trial update stream - new and changed trials matched against the existing patients.

Kafka ``trial-updates`` (key = nct_id) -> Spark Structured Streaming (``foreachBatch``) -> PostgreSQL
(own schema, default ``stream_trialupd``). Rule set ``full_a_conv3``; criteria without an existing
conversion are kept as "not yet converted" text criteria (no model is called). Patient states are
taken at one simulated time (``--as-of``, default the end of the replay window).

    # host: put fetched update days on the topic (one message per study; the consumer decides the scope)
    .venv\\Scripts\\python jobs\\13_trial_updates.py produce --days 2026-11-23 2026-11-24 --topic trial-updates

    # container: patient states at --as-of (once per patient set), then the consumer
    docker compose run --rm -e SPARK_DRIVER_MEMORY=4g spark python3 jobs/13_trial_updates.py snapshot \\
        --name tu1000 --sample 1000
    docker compose run --rm -e SPARK_DRIVER_MEMORY=4g spark python3 jobs/13_trial_updates.py run \\
        --name tu1000 --schema stream_trialupd --topic trial-updates

    # host: counted cost of converting the criteria that have no conversion yet (no API call)
    .venv\\Scripts\\python jobs\\13_trial_updates.py estimate --days 2026-11-23 2026-11-24

Files of a run: ``/scratch/ctm_stream/trialupd/<name>/`` (snapshot, checkpoint); per-batch metrics in
``data/processed/stream/trial_updates/<name>_batches.jsonl``.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.stream.config import (EVENTS_DIR, MANIFEST, PATIENTS_DIR, SCRATCH, WINDOW_END, WINDOW_START,  # noqa: E402
                               kafka_bootstrap, pg_dsn, repo_path)

RULES = "data/processed/rules/full_a/criteria_rules.jsonl"
TRIALS = "data/processed/rules/full_a/trials.json"
# base conversions first, then the overlay of criteria converted later for trial updates (last one wins)
CONVERSIONS = ["data/processed/rules/full_a/converted.jsonl", "data/processed/rules/trial_updates/converted.jsonl"]
UPDATES = "data/raw/ctgov_updates"
OUT = "data/processed/stream/trial_updates"


def run_dir(name: str) -> Path:
    return Path(SCRATCH) / "trialupd" / name


def day_files(days: list[str]) -> list[Path]:
    import datetime as dt

    if len(days) == 2:
        a, b = dt.date.fromisoformat(days[0]), dt.date.fromisoformat(days[1])
        days = [(a + dt.timedelta(d)).isoformat() for d in range((b - a).days + 1)]
    out = []
    for d in days:
        p = Path(repo_path(UPDATES)) / f"{d}.jsonl"
        if not p.is_file():
            raise SystemExit(f"{p} not found (fetch it with scripts/fetch_trial_updates.py {d})")
        out.append(p)
    return out


def resolver():
    from ctm.trialupd.resolve import Resolver

    return Resolver.from_files(repo_path(RULES), repo_path(TRIALS), repo_path(MANIFEST),
                               [repo_path(c) for c in CONVERSIONS])


def cmd_produce(a) -> int:
    from ctm.stream.topics import ensure_topics
    from ctm.trialupd.study import produce, read_update_day

    ensure_topics(kafka_bootstrap(), names=[a.topic], partitions={a.topic: 4})
    n = 0
    for f in day_files(a.days):
        n += produce(kafka_bootstrap(), a.topic, read_update_day(f))
    for f in a.extra or []:  # extra messages (JSONL, already in message form)
        from ctm.trialupd.resolve import load_jsonl

        n += produce(kafka_bootstrap(), a.topic, load_jsonl(f))
    print(json.dumps({"topic": a.topic, "messages": n}))
    return 0


def sample_ids(n: int, seed: int) -> list[str] | None:
    from ctm.replay.source import load_patients, sample_patients

    if not n:
        return None
    return [p["patient_id"] for p in sample_patients(load_patients(repo_path(PATIENTS_DIR)), n, seed)]


def cmd_snapshot(a) -> int:
    from ctm.stream.spark_job import spark_session
    from ctm.trialupd.spark import build_snapshot

    d = run_dir(a.name)
    d.mkdir(parents=True, exist_ok=True)
    ids = sample_ids(a.sample, a.seed)
    spark = spark_session("ctm-trialupd-snapshot", a.master, a.shuffle_partitions, kafka=False,
                          extra={"spark.sql.execution.arrow.maxRecordsPerBatch": "500"})
    info = build_snapshot(spark, ids, a.as_of, str(d / "snapshot"), repo_path(EVENTS_DIR), repo_path(PATIENTS_DIR),
                          repo_path(MANIFEST), partitions=a.partitions)
    info.update(name=a.name, sample=a.sample, seed=a.seed)
    (d / "snapshot.json").write_text(json.dumps(info, indent=1))
    out = Path(repo_path(OUT)) / f"{a.name}_snapshot.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(info, indent=1))
    print(f"[snapshot] {json.dumps(info)}")
    spark.stop()
    return 0


def cmd_run(a) -> int:
    from ctm.stream.spark_job import spark_session
    from ctm.trialupd import store
    from ctm.trialupd.consumer import Consumer
    from ctm.trialupd.spark import spark_evaluator, start_consumer

    d = run_dir(a.name)
    d.mkdir(parents=True, exist_ok=True)
    sd = run_dir(a.snapshot or a.name)   # a snapshot may be shared by runs (same patients, same as_of)
    snap = sd / "snapshot"
    info = json.loads((sd / "snapshot.json").read_text()) if (sd / "snapshot.json").exists() else None
    if info is None:
        print(f"[run] no snapshot at {snap}; run 'snapshot' first", file=sys.stderr)
        return 2
    as_of = info["as_of"]
    conn = store.connect(pg_dsn(), a.schema)
    spark = spark_session("ctm-trialupd", a.master, a.shuffle_partitions, kafka=True,
                          extra={"spark.sql.execution.arrow.maxRecordsPerBatch": "500"})
    t0 = time.perf_counter()
    res = resolver()
    print(f"[run] resolver ready in {time.perf_counter() - t0:.1f} s: {len(res.base_by_trial)} base trials, "
          f"{len(res.cache)} cached conversions; as_of {as_of}; {info['patients']} patients")
    ev = spark_evaluator(spark, str(snap), repo_path(MANIFEST), as_of, (WINDOW_START, WINDOW_END))
    consumer = Consumer(res, ev, store.PgStore(conn), as_of=as_of)
    metrics = Path(repo_path(OUT)) / f"{a.name}_batches.jsonl"
    q = start_consumer(spark, consumer, topic=a.topic, checkpoint=a.checkpoint or str(d / "checkpoint"),
                       max_offsets=a.max_offsets or None, trigger=a.trigger, query_name=f"trialupd_{a.name}",
                       metrics_file=str(metrics))
    t1 = time.time()
    try:
        if a.trigger == "available_now":
            q.awaitTermination()
        else:
            last = time.time()
            while q.isActive:
                p = q.lastProgress
                if p and p.get("numInputRows", 0) > 0:
                    last = time.time()
                if a.max_idle_s and time.time() - last > a.max_idle_s:
                    print(f"[run] idle for {a.max_idle_s} s; stopping")
                    q.stop()
                    break
                time.sleep(1)
    except KeyboardInterrupt:
        q.stop()
    print(f"[run] finished after {time.time() - t1:.1f} s")
    spark.stop()
    conn.close()
    return 0


def cmd_estimate(a) -> int:
    from ctm.trialupd.estimate import estimate

    files = day_files(a.days)
    out = estimate(resolver(), files, repo_path("data/processed/rules/spend_ledger.jsonl"),
                   repo_path(CONVERSIONS[0]), extra=a.extra or [])
    p = Path(repo_path(OUT)) / (a.out or "conversion_estimate.json")
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(out, indent=1))
    print(json.dumps({k: v for k, v in out.items() if k != "unconverted_examples"}, indent=1))
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("produce", help="fetched update days -> Kafka")
    p.add_argument("--days", nargs="+", default=[], help="days, or a range FIRST LAST")
    p.add_argument("--extra", nargs="*", help="JSONL files of extra messages (sent after the days)")
    p.add_argument("--topic", default="trial-updates")
    for name in ("snapshot", "run"):
        p = sub.add_parser(name)
        p.add_argument("--name", required=True)
        p.add_argument("--master", default="local[8]")
        p.add_argument("--shuffle-partitions", type=int, default=16)
        if name == "snapshot":
            p.add_argument("--sample", type=int, default=1000, help="0 = every patient")
            p.add_argument("--seed", type=int, default=6893)
            p.add_argument("--as-of", default=WINDOW_END, help="simulated time of the patient states")
            p.add_argument("--partitions", type=int, default=16, help="files of the snapshot")
        else:
            p.add_argument("--schema", default="stream_trialupd")
            p.add_argument("--snapshot", default=None, help="use the snapshot of this run name (default: --name)")
            p.add_argument("--topic", default="trial-updates")
            p.add_argument("--checkpoint", default=None)
            p.add_argument("--max-offsets", type=int, default=1000, help="max messages per micro-batch (0 = all)")
            p.add_argument("--trigger", default="available_now", help="'available_now' or e.g. '5 seconds'")
            p.add_argument("--max-idle-s", type=float, default=0, help="with a processing-time trigger: stop after "
                                                                       "this long without input")
    p = sub.add_parser("estimate", help="counted cost of converting the not yet converted criteria")
    p.add_argument("--days", nargs="+", required=True)
    p.add_argument("--extra", nargs="*")
    p.add_argument("--out", default=None)
    a = ap.parse_args(argv)
    return {"produce": cmd_produce, "snapshot": cmd_snapshot, "run": cmd_run, "estimate": cmd_estimate}[a.cmd](a)


if __name__ == "__main__":
    raise SystemExit(main())
