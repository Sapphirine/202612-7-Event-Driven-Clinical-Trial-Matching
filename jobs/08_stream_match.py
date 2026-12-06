"""Streaming matcher: Kafka -> Spark Structured Streaming (transformWithState, state API v2) -> PostgreSQL.

Runs in the spark container. Two steps, both under one run name (files in
``/scratch/ctm_stream/<name>/``)::

    # 1. starting state: history phase + initial evaluation at 2016-11-01, per patient (batch job),
    #    plus the reference tables and the initial rows in PostgreSQL (schema "stream")
    docker compose run --rm spark python3 jobs/08_stream_match.py init-state --name acc --sample 1000

    # 2. the streaming query (until the topic is drained: --trigger available_now; or keep running:
    #    --trigger "0 seconds"; stop it with Ctrl-C / docker stop, restart with the same command)
    docker compose run --rm spark python3 jobs/08_stream_match.py run --name acc

    # asynchronous judging: add --async-judge to init-state (run follows), and run jobs/11_judge_bridge.py
    docker compose run --rm spark python3 jobs/08_stream_match.py init-state --name acc --sample 1000 --async-judge

    # remove a run's checkpoint and initial state (the database is reset with ctm.store.apply --reset)
    docker compose run --rm spark python3 jobs/08_stream_match.py clean --name acc

Defaults are the R4 configuration of the offline replay (rules pilot_v2, gate
``now``, cascade, untrack at death), RocksDB state store, watermark delay 1 simulated second (the single
partition is in time order; the second only keeps the rest of a same-second burst from counting as late),
at most 200,000 Kafka messages per micro-batch.
"""

from __future__ import annotations

import argparse
import json
import shutil
import signal
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.stream.config import (EVENTS_DIR, EVENTS_TOPIC, PATIENTS_DIR, RULES_V2, SCRATCH, TRIALS_V2,  # noqa: E402
                               WINDOW_END, EngineConfig, ProcessorConfig, pg_dsn, repo_path)


def run_dir(name: str) -> Path:
    return SCRATCH / name


def sample_ids(n: int, seed: int, patients_dir: str = PATIENTS_DIR) -> list[str] | None:
    from ctm.replay.source import load_patients, sample_patients

    if not n:
        return None
    return [p["patient_id"] for p in sample_patients(load_patients(repo_path(patients_dir)), n, seed)]


def read_ids(path: str) -> list[str]:
    """Patient ids, one per line (blank lines and '#' comments ignored)."""
    return [ln.strip() for ln in Path(repo_path(path)).read_text(encoding="utf-8").splitlines()
            if ln.strip() and not ln.strip().startswith("#")]


NAMED_RULES = {  # same names as jobs/06 --rules
    "pilot_v2": (RULES_V2, TRIALS_V2),
    "full_a_conv3": ("data/processed/rules/full_a/criteria_rules.jsonl", "data/processed/rules/full_a/trials.json"),
    "full_a_cancer": ("data/processed/rules/full_a/criteria_rules_cancer_sample.jsonl",
                      "data/processed/rules/full_a/trials_cancer_sample.json"),
}


def proc_cfg(a) -> ProcessorConfig:
    rules, trials = NAMED_RULES.get(a.rules, (a.rules, a.trials))
    if a.rules in NAMED_RULES and a.trials != TRIALS_V2:
        trials = a.trials
    eng = EngineConfig(rules=rules, trials=trials)
    async_judge = bool(getattr(a, "async_judge", False))
    init_name = getattr(a, "init_from", None) or a.name  # the run whose init-state made the starting state
    if not async_judge and a.cmd == "run":  # the run follows what init-state chose
        f = run_dir(init_name) / "run.json"
        if f.exists():
            async_judge = bool(json.loads(f.read_text()).get("config", {}).get("async_judge", False))
    facts_view = not getattr(a, "no_facts_view", False)
    if a.cmd == "run":
        f = run_dir(init_name) / "run.json"
        if f.exists():
            facts_view = bool(json.loads(f.read_text()).get("config", {}).get("facts_view", facts_view))
    return ProcessorConfig(engine=eng, horizon=None if a.horizon == "none" else a.horizon, step_mode=a.step_mode,
                           judge_hash=not a.no_judge_hash, compress_level=a.compress, async_judge=async_judge,
                           facts_view=facts_view)


def cmd_init(a) -> int:
    import psycopg

    from ctm.replay.rulesets import load_ruleset
    from ctm.replay.source import load_patients
    from ctm.store import sink
    from ctm.store.apply import apply
    from ctm.stream.spark_job import build_initial_state, spark_session, write_initial_rows

    cfg = proc_cfg(a)
    d = run_dir(a.name)
    d.mkdir(parents=True, exist_ok=True)
    ids = read_ids(a.patients_file) if a.patients_file else sample_ids(a.sample, a.seed, a.patients)
    (d / "run.json").write_text(json.dumps({"name": a.name, "sample": a.sample, "seed": a.seed,
                                            "events": a.events, "patients": a.patients,
                                            "patients_file": a.patients_file, "initial_rows": not a.no_initial_rows,
                                            "config": cfg.to_dict()}, indent=1))
    with psycopg.connect(pg_dsn()) as conn:
        apply(conn, a.schema, reset=a.reset_db)
    spark = spark_session("ctm-init-state", a.master, a.shuffle_partitions, kafka=False)
    t0 = time.time()
    info = build_initial_state(spark, cfg, ids, str(d / "init"), a.events, a.patients, state_only=a.no_initial_rows)
    print(f"[init] state for {info['patients']} patients in {info['wall_s']} s")
    if a.no_initial_rows:  # load tests: no reference tables, no batch -1 rows in the database
        out = {"patients": info["patients"], "build_s": info["wall_s"], "total_s": round(time.time() - t0, 1),
               "initial_rows": None}
        (d / "init_info.json").write_text(json.dumps(out, indent=1))
        print(f"[init] {json.dumps(out)}")
        spark.stop()
        return 0
    rs = load_ruleset(repo_path(cfg.engine.rules), repo_path(cfg.engine.trials), repo_path(cfg.engine.manifest))
    pats = load_patients(repo_path(a.patients))
    if ids is not None:
        keep = set(ids)
        pats = [p for p in pats if p["patient_id"] in keep]
    conn = sink.connect(pg_dsn(), a.schema)
    st = sink.load_static(conn, rs, pats)
    conn.close()
    rows = write_initial_rows(spark, str(d / "init" / "rows"), a.schema, request_rows=a.judge_rows == "all")
    out = {"patients": info["patients"], "build_s": info["wall_s"], "total_s": round(time.time() - t0, 1),
           "static": st, "initial_rows": rows}
    (d / "init_info.json").write_text(json.dumps(out, indent=1))
    print(f"[init] {json.dumps(out)}")
    spark.stop()
    return 0


def cmd_run(a) -> int:
    from ctm.stream.spark_job import spark_session, start_query, write_jvm_memory

    cfg = proc_cfg(a)
    d = run_dir(a.name)
    init = (run_dir(a.init_from) if a.init_from else d) / "init" / "state"
    if not init.exists():
        print(f"[run] no initial state at {init}; run init-state first", file=sys.stderr)
        return 2
    ck = Path(a.checkpoint) if a.checkpoint else d / "checkpoint"
    extra = {}
    if a.max_result_size:  # large batches: the batch's output rows are collected to the driver (foreachBatch)
        extra["spark.driver.maxResultSize"] = a.max_result_size
    import psycopg

    from ctm.store import sink, staging
    from ctm.store.apply import apply

    with psycopg.connect(pg_dsn()) as conn:  # a schema made by older code: add the staging tables
        if conn.execute("SELECT to_regclass(%s)", (f"{a.schema}.sink_batches",)).fetchone()[0] is None:
            apply(conn, a.schema)
    if a.bulk_indexes:  # the stream itself needs none of the secondary indexes; rebuilt once at the end
        conn = sink.connect(pg_dsn(), a.schema)
        print(f"[run] bulk: dropped indexes {', '.join(staging.drop_secondary_indexes(conn))}")
        conn.close()
    spark = spark_session("ctm-stream-match", a.master, a.shuffle_partitions, kafka=True, extra=extra)
    q = start_query(spark, cfg, schema=a.schema, checkpoint=str(ck), init_state=str(init), topic=a.topic,
                    max_offsets=a.max_offsets or None, delay_s=a.delay, trigger=a.trigger, query_name=a.name,
                    min_partitions=a.min_partitions or a.shuffle_partitions, api=a.api,
                    request_rows=a.judge_rows == "all", sink_mode=a.sink)
    stop = {"flag": False}

    def on_term(signum, frame):
        stop["flag"] = True

    signal.signal(signal.SIGTERM, on_term)
    t0 = time.time()
    idle_since = None
    last_input = (None, time.time())  # (batch id of the last batch with input, when it was seen)
    stop_wm = None
    if a.stop_at_watermark:
        from ctm.state.timeutil import to_epoch

        stop_wm = to_epoch(a.stop_at_watermark) * 1000
    mem_file = repo_path(a.jvm_memory_file) if a.jvm_memory_file else None
    mem_at = 0.0
    try:
        while q.isActive:
            if mem_file and time.time() - mem_at >= 10:
                mem_at = time.time()
                write_jvm_memory(spark, mem_file)
            if stop["flag"]:
                # stop after the running batch (its merge commits first), at most 10 minutes later
                b0 = (q.lastProgress or {}).get("batchId")
                t_sig = time.time()
                while (q.isActive and q.status.get("isTriggerActive")
                       and (q.lastProgress or {}).get("batchId") == b0 and time.time() - t_sig < 600):
                    time.sleep(0.2)
                print(f"[run] SIGTERM: stopping the query (last finished batch "
                      f"{(q.lastProgress or {}).get('batchId')})", flush=True)
                q.stop()
                break
            p = q.lastProgress
            # idle = no new batch with input for max_idle_s (Spark neither runs nor reports batches without data)
            if p is not None and p.get("numInputRows", 0) > 0 and p["batchId"] != last_input[0]:
                last_input = (p["batchId"], time.time())
            idle_since = last_input[1]
            if p is not None and a.trigger != "available_now":
                busy = p.get("numInputRows", 0) > 0
                wm = (p.get("eventTime") or {}).get("watermark")
                if stop_wm is not None and wm:
                    from datetime import datetime

                    wm_ms = int(datetime.fromisoformat(wm.replace("Z", "+00:00")).timestamp() * 1000)
                    if wm_ms >= stop_wm and not busy:
                        print(f"[run] watermark {wm} reached the stop point; stopping")
                        q.stop()
                        break
                if a.max_idle_s and idle_since and time.time() - idle_since > a.max_idle_s:
                    print(f"[run] idle for {a.max_idle_s} s; stopping")
                    q.stop()
                    break
            time.sleep(1)
        q.awaitTermination()
    except KeyboardInterrupt:
        q.stop()
    print(f"[run] finished after {time.time() - t0:.1f} s")
    spark.stop()
    if a.bulk_indexes:
        t1 = time.time()
        with psycopg.connect(pg_dsn()) as conn:
            apply(conn, a.schema)  # CREATE INDEX IF NOT EXISTS for the dropped ones
        print(f"[run] bulk: indexes rebuilt in {time.time() - t1:.1f} s")
    return 0


def cmd_clean(a) -> int:
    d = run_dir(a.name)
    if d.exists():
        shutil.rmtree(d)
        print(f"[clean] removed {d}")
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("init-state", "run", "clean"):
        p = sub.add_parser(name)
        p.add_argument("--name", required=True, help="run name (folder under /scratch/ctm_stream)")
        if name == "clean":
            continue
        p.add_argument("--schema", default="stream", help="PostgreSQL schema")
        p.add_argument("--master", default="local[16]")
        p.add_argument("--shuffle-partitions", type=int, default=24,
                       help="partitions of the stateful operator (fixed by the first run of a checkpoint)")
        p.add_argument("--rules", default=RULES_V2)
        p.add_argument("--trials", default=TRIALS_V2)
        p.add_argument("--horizon", default=WINDOW_END, help="never move a patient past this time ('none')")
        p.add_argument("--step-mode", default="session", choices=("session", "pure"))
        p.add_argument("--no-judge-hash", action="store_true")
        p.add_argument("--compress", type=int, default=1,
                       help="zlib level for stored blobs (0 = none; 1 is faster overall: smaller state transfers)")
        p.add_argument("--async-judge", action="store_true",
                       help="text criteria wait for judge answers: requests go to judge_tasks, answers come back "
                            "on the topic (jobs/11_judge_bridge.py). 'run' follows the choice of 'init-state'")
        p.add_argument("--no-facts-view", action="store_true",
                       help="async: requests carry no fact view (the batch drain fetches views of the latest "
                            "requests at the end); for large rule sets. 'run' follows 'init-state'")
        p.add_argument("--judge-rows", choices=("all", "latest"), default="all",
                       help="all: every request into judge_requests; latest: only judge_latest (large rule sets)")
        if name == "init-state":
            p.add_argument("--sample", type=int, default=1000, help="0 = everyone")
            p.add_argument("--seed", type=int, default=6893)
            p.add_argument("--patients-file", default=None,
                           help="only these patients (one patient_id per line); replaces --sample")
            p.add_argument("--events", default=EVENTS_DIR, help="event Parquet (phase=history is read)")
            p.add_argument("--patients", default=PATIENTS_DIR, help="patient Parquet")
            p.add_argument("--no-initial-rows", action="store_true",
                           help="load tests: build only the initial state; write no reference tables and no "
                                "batch -1 rows to the database")
            p.add_argument("--reset-db", action="store_true", help="drop and recreate the schema first")
        else:
            p.add_argument("--init-from", default=None,
                           help="use the initial state (and init-state choices) of this other run name; the "
                                "checkpoint is still this run's own")
            p.add_argument("--topic", default=EVENTS_TOPIC)
            p.add_argument("--checkpoint", default=None)
            p.add_argument("--max-offsets", type=int, default=200_000, help="max Kafka messages per batch (0 = all)")
            p.add_argument("--delay", type=int, default=1,
                           help="watermark delay, simulated seconds. The topic's one partition is in time order, "
                                "but Spark treats a row with event time <= the (previous batch's) watermark as late, "
                                "so the rest of a same-second burst could be dropped with 0; 1 s avoids that")
            p.add_argument("--min-partitions", type=int, default=None,
                           help="Kafka read tasks per batch (default: the shuffle partitions)")
            p.add_argument("--trigger", default="available_now", help="'available_now' or e.g. '0 seconds'")
            p.add_argument("--stop-at-watermark", default=None, help="stop once the watermark reaches this time")
            p.add_argument("--max-idle-s", type=float, default=0, help="stop after this long without input")
            p.add_argument("--max-result-size", default=None,
                           help="spark.driver.maxResultSize (default 1g); raise it for very large batches")
            p.add_argument("--api", default="row", choices=("row", "pandas"),
                           help="transformWithState (Row API) or transformWithStateInPandas")
            p.add_argument("--sink", default="parallel", choices=("parallel", "driver"),
                           help="parallel: Spark tasks COPY into staging tables, the driver merges once per batch "
                                "(ctm.store.staging); driver: the old sink (all rows collected to the driver)")
            p.add_argument("--bulk-indexes", action="store_true",
                           help="drop the secondary indexes for the run and rebuild them at the end (bulk loads)")
            p.add_argument("--jvm-memory-file", default=None,
                           help="every 10 s, write the driver JVM's heap and non-heap use (JSON) to this file "
                                "(relative to the repository); read by 'demo_live.py memory'")
    a = ap.parse_args(argv)
    return {"init-state": cmd_init, "run": cmd_run, "clean": cmd_clean}[a.cmd](a)


if __name__ == "__main__":
    raise SystemExit(main())
