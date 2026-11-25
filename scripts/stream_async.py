"""Asynchronous judging end to end: Kafka -> Spark (async_judge) -> PostgreSQL -> judge bridge -> Kafka.

Two commands (from the repo root, Windows host, Docker running; no model, no network: stub judge)::

    # acceptance: 1,000 patients, paced replay, the stream killed once and the bridge crashed twice;
    # then the offline replay is fed the answers in the order the stream applied them and must give
    # the same status changes, final pairs and counters
    .venv\\Scripts\\python scripts\\stream_async.py acceptance

    # demo speed (one simulated month per 10 s), everyone, 3 simulated years: latencies
    .venv\\Scripts\\python scripts\\stream_async.py demo --years 3

What "the same answers in the same order" means: the stream records, for every answer message it
consumed, the patient, how many bursts of that patient it had applied before (``after_bursts``), the
patient's simulated clock when it applied it (``at``), which answers it applied together in one call
(``grp``) and the outcome (``judge_answers``). The offline replay (jobs/06 ``--judge schedule``)
applies exactly those answers to that patient after that many bursts at that simulated time, in that
order and grouping. Everything else (events, timers, gate) is the same deterministic replay.

Reports: data/processed/stream/async/<name>.json
"""

from __future__ import annotations

import argparse
import json
import random
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))
PY = sys.executable
OUT = REPO / "data/processed/stream/async"
MONTH_S = 30.44 * 86400
RULES = "data/processed/rules/pilot_v2/criteria_rules.jsonl"


def sh(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess:
    print("$ " + " ".join(cmd), flush=True)
    r = subprocess.run(cmd, cwd=REPO, text=True, capture_output=True, encoding="utf-8", errors="replace")
    for line in r.stdout.splitlines():
        if line.startswith(("[", "{", "status", "final", "counters", "IDENTICAL", "candidate", "stream run")):
            print("   " + line[:400], flush=True)
    if check and r.returncode != 0:
        print(r.stdout[-4000:])
        print(r.stderr[-4000:])
        raise SystemExit(f"failed: {' '.join(cmd)}")
    return r


def spark(args: list[str], name: str | None = None, env: dict | None = None) -> list[str]:
    base = ["docker", "compose", "run", "--rm"]
    if name:
        base += ["--name", name]
    for k, v in (env or {}).items():
        base += ["-e", f"{k}={v}"]
    return base + ["spark", "python3", "jobs/08_stream_match.py"] + args


def q(schema: str, sql: str, params=()):
    import psycopg

    from ctm.stream.config import pg_dsn

    with psycopg.connect(pg_dsn()) as conn:
        conn.execute(f"SET search_path TO {schema}")
        return conn.execute(sql, params).fetchall()


def q1(schema: str, sql: str, params=()):
    try:
        return q(schema, sql, params)[0][0]
    except Exception:
        return None


class Proc:
    """A background process with its output in a log file."""

    def __init__(self, cmd: list[str], log: Path):
        self.cmd = cmd
        self.log = log
        print(f"$ {' '.join(cmd)}  (background, log {log.name})", flush=True)
        self.fh = open(log, "a", encoding="utf-8")
        self.p = subprocess.Popen(cmd, cwd=REPO, stdout=self.fh, stderr=subprocess.STDOUT)

    def alive(self) -> bool:
        return self.p.poll() is None

    def wait(self, timeout=None):
        try:
            return self.p.wait(timeout)
        finally:
            self.fh.flush()

    def kill(self):
        self.p.kill()
        self.p.wait()


def bridge_cmd(schema: str, *extra: str) -> list[str]:
    return [PY, "jobs/11_judge_bridge.py", "--schema", schema, *extra]


def reset(name: str, schema: str, replayer_state: Path) -> None:
    sh([PY, "-m", "ctm.store.apply", "--schema", schema, "--reset"])
    sh([PY, "jobs/07_replay_to_kafka.py", "topics", "--recreate"])
    sh(["docker", "compose", "run", "--rm", "--no-deps", "spark", "python3", "jobs/08_stream_match.py", "clean",
        "--name", name])
    replayer_state.unlink(missing_ok=True)


def wait_first_batch(schema: str, p: Proc, timeout: float = 600) -> None:
    t = time.time()
    while time.time() - t < timeout:
        if (q1(schema, "SELECT count(*) FROM batch_metrics WHERE batch_id >= 0") or 0) >= 1:
            return
        if not p.alive():
            raise SystemExit("stream exited before its first batch")
        time.sleep(2)
    raise SystemExit("no first batch")


def finish_loop(schema: str, common: list[str], name: str, logdir: Path, max_offsets: int) -> list[dict]:
    """After the replay: alternate bridge and stream (available_now) until nothing is open or undelivered."""
    rounds = []
    for i in range(30):
        r = sh(bridge_cmd(schema, "--idle-exit", "3"))
        st = json.loads(r.stdout.split("[bridge] done ", 1)[1].splitlines()[0])
        sh(spark(["run", *common, "--max-offsets", str(max_offsets)], name=f"ctm-stream-{name}"))
        open_ = q1(schema, "SELECT count(*) FROM judge_tasks WHERE status = 'open'")
        undel = q1(schema, "SELECT count(*) FROM judge_requests r JOIN judge_tasks t USING (criterion_id, facts_hash) "
                           "WHERE t.status = 'answered' AND r.request_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM judge_deliveries d "
                           "WHERE d.request_id = r.request_id)")
        rounds.append({"bridge_delivered": st["delivered"], "tasks_judged": st["tasks_judged"], "open_tasks": open_,
                       "undelivered": undel})
        print(f"   finish round {i}: {rounds[-1]}", flush=True)
        if st["delivered"] == 0 and st["tasks_judged"] == 0 and not open_ and not undel:
            return rounds
    return rounds


def export_schedule_grouped(schema: str, path: Path) -> int:
    """The schedule with the groups (answers applied in one call): from the stored payload of judge_answers."""
    rows = q(schema, "SELECT patient_id, after_bursts, extract(epoch FROM at)::bigint, answer, grp "
                     "FROM judge_answers ORDER BY batch_id, src, patient_id, seq")
    with open(path, "w", encoding="utf-8") as fh:
        for pid, k, at, ans, grp in rows:
            fh.write(json.dumps({"patient_id": pid, "after_bursts": k, "at": at, "answer": ans, "grp": grp}) + "\n")
    return len(rows)


def latencies(schema: str) -> dict:
    """Wall-clock latencies from the tables (batch -1, the initial state, is reported apart)."""
    import statistics

    def qs(v):
        v = sorted(x for x in v if x is not None)
        if not v:
            return None
        pick = lambda p: v[min(len(v) - 1, max(0, int(round(p * len(v))) - 1))]  # noqa: E731
        return {"n": len(v), "p50": round(pick(0.5), 2), "p95": round(pick(0.95), 2), "p99": round(pick(0.99), 2),
                "max": round(v[-1], 2), "mean": round(statistics.mean(v), 2)}

    # request committed -> answer applied (committed), per applied answer, requests of stream batches only
    rows = q(schema, """
        WITH req AS (SELECT DISTINCT ON (request_id) request_id, batch_id FROM judge_requests
                     WHERE request_id IS NOT NULL ORDER BY request_id, batch_id)
        SELECT extract(epoch FROM bm_a.committed_at - bm_r.committed_at),
               extract(epoch FROM t.stored_at - bm_r.committed_at),
               extract(epoch FROM a.kafka_ts - t.stored_at),
               extract(epoch FROM bm_a.committed_at - a.kafka_ts),
               req.batch_id
        FROM judge_answers a
        JOIN req ON req.request_id = a.request_id
        JOIN batch_metrics bm_r ON bm_r.batch_id = req.batch_id
        JOIN batch_metrics bm_a ON bm_a.batch_id = a.batch_id
        JOIN judge_tasks t ON t.criterion_id = a.criterion_id AND t.facts_hash = a.facts_hash
        WHERE a.outcome = 'applied' AND req.batch_id >= 0""")
    tot = [float(r[0]) for r in rows]
    out = {"request_to_answer_applied_s": qs(tot),
           "request_commit_to_task_answered_s": qs([float(r[1]) for r in rows if r[1] is not None]),
           "task_answered_to_produced_s": qs([float(r[2]) for r in rows if r[2] is not None]),
           "produced_to_applied_commit_s": qs([float(r[3]) for r in rows if r[3] is not None])}
    # event -> its results (status rows and judge requests, one transaction): the batch latency histogram
    hist = {}
    for (h,) in q(schema, "SELECT latency_hist FROM batch_metrics WHERE batch_id >= 0 AND latency_hist IS NOT NULL"):
        for k, n in (h or {}).items():
            hist[int(k)] = hist.get(int(k), 0) + n
    from ctm.store.sink import hist_quantiles

    eq = hist_quantiles({str(k): n for k, n in hist.items()})
    out["event_to_result_and_request_ms"] = eq
    # simulated delay between asking and applying (how far the patient's clock moved)
    rows = q(schema, """
        WITH req AS (SELECT DISTINCT ON (request_id) request_id, ts FROM judge_requests
                     WHERE request_id IS NOT NULL ORDER BY request_id, batch_id)
        SELECT extract(epoch FROM a.at - req.ts) / 86400.0, a.outcome FROM judge_answers a
        JOIN req ON req.request_id = a.request_id""")
    out["simulated_days_request_to_answer"] = qs([float(r[0]) for r in rows if r[1] == "applied"])
    return out


def counts(schema: str) -> dict:
    c = {}
    c["judge_requests"] = q1(schema, "SELECT count(*) FROM judge_requests")
    c["judge_requests_initial"] = q1(schema, "SELECT count(*) FROM judge_requests WHERE batch_id = -1")
    c["judge_tasks"] = q1(schema, "SELECT count(*) FROM judge_tasks")
    c["judge_tasks_open"] = q1(schema, "SELECT count(*) FROM judge_tasks WHERE status = 'open'")
    c["deliveries"] = q1(schema, "SELECT count(*) FROM judge_deliveries")
    c["answer_messages_consumed"] = q1(schema, "SELECT count(*) FROM judge_answers")
    c["answer_outcomes"] = dict(q(schema, "SELECT outcome, count(*) FROM judge_answers GROUP BY 1 ORDER BY 1"))
    c["tasks_by_status"] = dict(q(schema, "SELECT status, count(*) FROM judge_tasks GROUP BY 1"))
    c["requests_of_superseded_tasks"] = q1(schema, "SELECT count(*) FROM judge_requests r JOIN judge_tasks t "
                                                   "USING (criterion_id, facts_hash) WHERE t.status = 'superseded'")
    c["verdicts_of_tasks"] = dict(q(schema, "SELECT verdict, count(*) FROM judge_tasks WHERE status = 'answered' "
                                            "GROUP BY 1"))
    c["status_changes_by_trigger"] = dict(q(schema, "SELECT trigger, count(*) FROM status_changes GROUP BY 1"))
    c["status_changes_real_by_trigger"] = dict(q(schema, "SELECT trigger, count(*) FROM status_changes "
                                                         "WHERE from_status IS DISTINCT FROM to_status GROUP BY 1"))
    c["answer_changes_by_transition"] = {f"{a}->{b}": n for a, b, n in q(
        schema, "SELECT from_status, to_status, count(*) FROM status_changes WHERE trigger = 'answer' "
                "AND from_status IS DISTINCT FROM to_status GROUP BY 1, 2 ORDER BY 3 DESC")}
    c["final_pairs"] = dict(q(schema, "SELECT status, count(*) FROM pair_status WHERE tracked GROUP BY 1"))
    c["facts_z_mb"] = round(float(q1(schema, "SELECT coalesce(sum(octet_length(facts_z)), 0) FROM judge_tasks")
                                  or 0) / 1e6, 1)
    c["batches"] = q1(schema, "SELECT count(*) FROM batch_metrics WHERE batch_id >= 0")
    c["retried_batches"] = [list(r) for r in q(schema, "SELECT batch_id, attempts, replaced_rows FROM batch_metrics "
                                                       "WHERE attempts > 1 ORDER BY 1")]
    c["dropped_by_watermark"] = q1(schema, "SELECT coalesce(sum(rows_dropped_by_watermark), 0) FROM batch_metrics")
    return c


# ---------------------------------------------------------------------------------------------- commands


def cmd_acceptance(a) -> int:
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    logdir = OUT / f"{a.name}_logs"
    logdir.mkdir(parents=True, exist_ok=True)
    for f in logdir.glob("*.log"):
        f.unlink()
    rep: dict = {"name": a.name, "schema": a.schema, "sample": a.sample, "seconds_per_month": a.seconds_per_month,
                 "delay_s": 1, "max_offsets": a.max_offsets, "crash_after_sink": a.crash_after_sink,
                 "kill_stream_after": a.kill_stream_after, "bridge_crash_after": a.bridge_crash_after}
    state = REPO / f"data/processed/stream/replayer/{a.name}.json"
    reset(a.name, a.schema, state)
    common = ["--name", a.name, "--schema", a.schema, "--master", a.master, "--shuffle-partitions",
              str(a.shuffle_partitions)]
    t = time.time()
    sh(spark(["init-state", *common, "--sample", str(a.sample), "--async-judge"]))
    rep["init_state_s"] = round(time.time() - t, 1)
    rep["initial_requests"] = q1(a.schema, "SELECT count(*) FROM judge_requests WHERE batch_id = -1")

    run = spark(["run", *common, "--max-offsets", str(a.max_offsets), "--trigger", "0 seconds",
                 "--max-idle-s", str(a.idle_s)], name=f"ctm-stream-{a.name}")
    # first stream process: hard exit right after the database commit of one batch (before Spark marks
    # it done), so Spark runs that batch again after the restart: the sink must replace, not add
    first = spark(["run", *common, "--max-offsets", str(a.max_offsets), "--trigger", "0 seconds",
                   "--max-idle-s", str(a.idle_s)], name=f"ctm-stream-{a.name}",
                  env={"CTM_CRASH_AFTER_SINK": a.crash_after_sink} if a.crash_after_sink else None)
    stream = Proc(first, logdir / "stream_1.log")
    bridge = Proc(bridge_cmd(a.schema, "--crash-after-flush", str(a.bridge_crash_after)), logdir / "bridge_1.log")
    time.sleep(15)
    sh([PY, "jobs/07_replay_to_kafka.py", "tick", "--at", "2016-10-31T23:59:59Z"])
    wait_first_batch(a.schema, stream)
    speed = MONTH_S / a.seconds_per_month
    replay = Proc([PY, "jobs/07_replay_to_kafka.py", "run", "--sample", str(a.sample), "--speed", str(round(speed)),
                   "--state", str(state), "--stats-out", str(logdir / "replay_stats.json")], logdir / "replay.log")
    events = []
    rng = random.Random(a.seed)
    stream_killed = bridge_killed = False
    bridge_n = 1
    stream_n = 1
    kill_at = a.kill_stream_after
    t_replay = time.time()
    while replay.alive() or not (stream_killed and bridge_killed):
        time.sleep(1)
        mb = q1(a.schema, "SELECT coalesce(max(batch_id), -1) FROM batch_metrics") or -1
        if not bridge.alive():  # the crash hook (or the kill below) ended it: restart without the hook
            events.append({"bridge_exit": bridge.p.returncode, "after_s": round(time.time() - t_replay, 1),
                           "stream_batch": mb})
            bridge_n += 1
            bridge = Proc(bridge_cmd(a.schema), logdir / f"bridge_{bridge_n}.log")
        if not stream_killed and mb >= kill_at:
            time.sleep(rng.uniform(0.2, 1.5))  # land inside a batch
            mb = q1(a.schema, "SELECT coalesce(max(batch_id), -1) FROM batch_metrics")
            subprocess.run(["docker", "kill", f"ctm-stream-{a.name}"], capture_output=True)
            stream.wait()
            subprocess.run(["docker", "rm", "-f", f"ctm-stream-{a.name}"], capture_output=True)
            events.append({"stream_killed_after_committed_batch": mb, "after_s": round(time.time() - t_replay, 1)})
            print(f"   docker kill: stream killed after committed batch {mb}", flush=True)
            time.sleep(3)
            stream_n += 1
            stream = Proc(run, logdir / f"stream_{stream_n}.log")
            stream_killed = True
            kill_bridge_at = time.time() + rng.uniform(20, 40)
        if stream_killed and not bridge_killed and time.time() >= kill_bridge_at:
            bridge.kill()
            events.append({"bridge_killed_hard": True, "after_s": round(time.time() - t_replay, 1),
                           "stream_batch": mb})
            print("   bridge killed (TerminateProcess)", flush=True)
            bridge_killed = True
            # restarted by the check at the top of the loop
        if not stream.alive() and replay.alive():  # the crash hook ended it
            events.append({"stream_exit": stream.p.returncode, "after_s": round(time.time() - t_replay, 1),
                           "stream_batch": mb})
            subprocess.run(["docker", "rm", "-f", f"ctm-stream-{a.name}"], capture_output=True)
            stream_n += 1
            stream = Proc(run, logdir / f"stream_{stream_n}.log")
        if not replay.alive() and not stream_killed:
            kill_at = mb  # replay ended before the planned kill: kill now
    replay.wait()
    rep["replay"] = json.loads((logdir / "replay_stats.json").read_text(encoding="utf-8"))
    rep["replay_wall_s"] = round(time.time() - t_replay, 1)
    sh([PY, "jobs/07_replay_to_kafka.py", "tick", "--at", "2026-11-01T00:00:01Z"])
    stream.wait()  # stops after idle_s without input
    bridge.kill()
    events.append({"bridge_stopped_for_finish": True})
    rep["interruptions"] = events
    rep["finish_rounds"] = finish_loop(a.schema, common, a.name, logdir, a.max_offsets)
    return evaluate(a, rep, t0)


def evaluate(a, rep: dict, t0: float) -> int:
    """Offline replay fed the stream's answers, comparison, counts and latencies; writes the report."""
    sched = OUT / f"{a.name}_schedule.jsonl"
    rep["schedule_rows"] = export_schedule_grouped(a.schema, sched)
    ref = f"AJ_{a.name}_offline_schedule"
    sh([PY, "jobs/06_local_replay.py", "--rules", RULES, "--sample", str(a.sample), "--workers", "12", "--cascade",
        "--consistency-fraction", str(a.consistency), "--judge", "schedule", "--answer-schedule", str(sched),
        "--run-name", ref])
    refdir = REPO / "data/processed/replay" / ref
    m = json.loads((refdir / "metrics.json").read_text(encoding="utf-8"))
    rep["offline"] = {"run": ref, "consistency": m.get("consistency"),
                      "engine": {k: m["engines"]["ours_burst"].get(k) for k in (
                          "judge_requests", "judge_requests_repeated", "judge_answers_reused", "answers_received",
                          "answers_applied", "answers_stale", "answers_duplicate", "answers_untracked",
                          "status_changes")}}
    out = OUT / f"{a.name}_compare.json"
    sh([PY, "scripts/stream_compare.py", "--schema", a.schema, "--reference", str(refdir), "--out", str(out)],
       check=False)
    cmp_ = json.loads(out.read_text(encoding="utf-8"))
    rep["identical"] = cmp_["identical"]
    rep["compare"] = {
        "status_changes": {k: cmp_["status_changes"][k] for k in ("offline", "stream", "only_offline", "only_stream")},
        "final_pairs": {k: cmp_["final_pairs"][k] for k in ("offline", "stream", "different")},
        "counters_different": cmp_.get("counters", {}).get("different"),
        "candidate_picture_different": cmp_["candidate_picture"]["different"]}
    rep["counts"] = counts(a.schema)
    rep["latency"] = latencies(a.schema)
    rep["wall_s"] = round(time.time() - t0, 1)
    (OUT / f"{a.name}.json").write_text(json.dumps(rep, indent=1, default=str), encoding="utf-8")
    print(json.dumps({k: rep[k] for k in ("identical", "compare", "interruptions")}, indent=1, default=str))
    print(f"ASYNC ACCEPTANCE {'PASSED: identical' if rep['identical'] else 'FAILED: different'} ({rep['wall_s']} s)")
    return 0 if rep["identical"] else 1


def cmd_evaluate(a) -> int:
    """Redo the offline side and the comparison of an acceptance run (its report must exist)."""
    f = OUT / f"{a.name}.json"
    rep = json.loads(f.read_text(encoding="utf-8")) if f.is_file() else {"name": a.name, "schema": a.schema}
    return evaluate(a, rep, time.time() - float(rep.get("wall_s") or 0))


def cmd_demo(a) -> int:
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    logdir = OUT / f"{a.name}_logs"
    logdir.mkdir(parents=True, exist_ok=True)
    state = REPO / f"data/processed/stream/replayer/{a.name}.json"
    reset(a.name, a.schema, state)
    common = ["--name", a.name, "--schema", a.schema, "--master", a.master, "--shuffle-partitions",
              str(a.shuffle_partitions)]
    rep: dict = {"name": a.name, "schema": a.schema, "sample": a.sample, "years": a.years,
                 "seconds_per_month": a.seconds_per_month, "delay_s": 1, "max_offsets": a.max_offsets}
    t = time.time()
    sh(spark(["init-state", *common, "--sample", str(a.sample), "--async-judge"]))
    rep["init_state_s"] = round(time.time() - t, 1)
    rep["initial_requests"] = q1(a.schema, "SELECT count(*) FROM judge_requests WHERE batch_id = -1")
    rep["initial_tasks"] = q1(a.schema, "SELECT count(*) FROM judge_tasks")
    stream = Proc(spark(["run", *common, "--max-offsets", str(a.max_offsets), "--trigger", "0 seconds",
                         "--max-idle-s", str(a.idle_s)], name=f"ctm-stream-{a.name}"), logdir / "stream.log")
    # the bridge answers the initial requests first; the demo clock starts once that backlog is delivered
    bridge = Proc(bridge_cmd(a.schema), logdir / "bridge.log")
    time.sleep(15)
    sh([PY, "jobs/07_replay_to_kafka.py", "tick", "--at", "2016-10-31T23:59:59Z"])
    wait_first_batch(a.schema, stream, timeout=1800)
    t = time.time()
    while time.time() - t < 3600:
        open_ = q1(a.schema, "SELECT count(*) FROM judge_tasks WHERE status = 'open'")
        n_ans = q1(a.schema, "SELECT count(*) FROM judge_answers")
        if open_ == 0 and n_ans:
            break
        time.sleep(5)
    rep["initial_backlog_delivered_s"] = round(time.time() - t, 1)
    end = f"{2016 + a.years}-11-01T00:00:00Z"
    speed = MONTH_S / a.seconds_per_month
    t_replay = time.time()
    r = sh([PY, "jobs/07_replay_to_kafka.py", "run", "--sample", str(a.sample), "--speed", str(round(speed)),
            "--fresh", "--state", str(state), "--to", end])
    rep["replay"] = json.loads([ln for ln in r.stdout.splitlines() if ln.startswith("{")][-1])
    rep["replay_wall_s"] = round(time.time() - t_replay, 1)
    rep["first_replay_batch"] = q1(a.schema, "SELECT min(batch_id) FROM batch_metrics WHERE committed_at >= "
                                             "to_timestamp(%s)", (t_replay,))
    stream.wait()
    bridge.kill()
    rep["counts"] = counts(a.schema)
    rep["latency"] = latencies(a.schema)
    rep["wall_s"] = round(time.time() - t0, 1)
    (OUT / f"{a.name}.json").write_text(json.dumps(rep, indent=1, default=str), encoding="utf-8")
    print(json.dumps({k: rep[k] for k in ("counts", "latency")}, indent=1, default=str))
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for n in ("acceptance", "evaluate", "demo"):
        p = sub.add_parser(n)
        p.add_argument("--name", default="demo_async" if n == "demo" else "acc_async")
        p.add_argument("--schema", default="stream_demo_async" if n == "demo" else "stream")
        p.add_argument("--sample", type=int, default=0 if n == "demo" else 1000)
        p.add_argument("--master", default="local[16]")
        p.add_argument("--shuffle-partitions", type=int, default=16 if n == "acceptance" else 24)
        p.add_argument("--max-offsets", type=int, default=20000 if n == "acceptance" else 0)
        p.add_argument("--seconds-per-month", type=float, default=2.0 if n == "acceptance" else 10.0)
        p.add_argument("--idle-s", type=float, default=60)
        if n in ("acceptance", "evaluate"):
            p.add_argument("--kill-stream-after", type=int, default=40, help="docker kill after this batch")
            p.add_argument("--crash-after-sink", type=int, default=12,
                           help="first stream process: hard exit after the database commit of this batch (0 = never)")
            p.add_argument("--bridge-crash-after", type=int, default=3,
                           help="first bridge: hard exit after this many flushes, before recording them")
            p.add_argument("--consistency", type=float, default=1.0,
                           help="offline: share of patients compared with full_recompute at checkpoints")
            p.add_argument("--seed", type=int, default=7)
        else:
            p.add_argument("--years", type=int, default=3)
    a = ap.parse_args(argv)
    return {"acceptance": cmd_acceptance, "evaluate": cmd_evaluate, "demo": cmd_demo}[a.cmd](a)


if __name__ == "__main__":
    raise SystemExit(main())
