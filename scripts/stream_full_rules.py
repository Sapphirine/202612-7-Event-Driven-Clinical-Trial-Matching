"""The stream on the full rule set (full_a_conv3): 1,000-patient run, measurements, comparison with R5.

    .venv\\Scripts\\python scripts\\stream_full_rules.py run          # topic, init, stream, end tick, compare
    .venv\\Scripts\\python scripts\\stream_full_rules.py measure      # sizes and numbers of a finished run

Defaults: rule set full_a_conv3, the 1,000-patient sample of R5_full_a_conv3_1000p (seed 6893), own topic
``patient-events-full``, own schema ``stream_full_1000``, own run name ``full1000`` (checkpoint and initial
state under /scratch/ctm_stream/full1000). Asynchronous judging without fact views (no answers in this part:
every text criterion stays "awaiting model", which gives the same results as the offline replay without
answers). Report: data/processed/stream/full_rules/<name>.json
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))
sys.path.insert(0, str(REPO / "scripts"))
PY = sys.executable
OUT = REPO / "data/processed/stream/full_rules"
REF = REPO / "data/processed/replay/R5_full_a_conv3_1000p"

from stream_perf import MemSampler, du, summarize  # noqa: E402


def sh(cmd, check=True):
    print("$ " + " ".join(cmd), flush=True)
    r = subprocess.run(cmd, cwd=REPO, text=True, capture_output=True, encoding="utf-8", errors="replace")
    for ln in r.stdout.splitlines():
        if ln.startswith(("[", "{", "status", "final", "to_confirm", "counters", "candidate", "pair_status", "stream run",
                          "IDENTICAL")):
            print("   " + ln[:300], flush=True)
    if check and r.returncode != 0:
        print(r.stdout[-4000:], r.stderr[-4000:])
        raise SystemExit(f"failed: {' '.join(cmd)}")
    return r


def spark(args, name=None):
    return (["docker", "compose", "run", "--rm"] + (["--name", name] if name else [])
            + ["spark", "python3", "jobs/08_stream_match.py"] + args)


def q(schema, sql):
    import psycopg

    from ctm.stream.config import pg_dsn

    with psycopg.connect(pg_dsn()) as conn:
        conn.execute(f"SET search_path TO {schema}")
        return conn.execute(sql).fetchall()


def table_sizes(schema: str) -> dict:
    rows = q(schema, "SELECT c.relname, pg_total_relation_size(c.oid), c.reltuples::bigint FROM pg_class c "
                     "JOIN pg_namespace n ON n.oid = c.relnamespace "
                     f"WHERE n.nspname = '{schema}' AND c.relkind = 'r' ORDER BY 2 DESC")
    return {name: {"mb": round(size / 1e6, 1), "rows_est": n} for name, size, n in rows}


def cmd_run(a) -> int:
    from ctm.stream.config import kafka_bootstrap
    from ctm.stream.topics import ensure_topics

    OUT.mkdir(parents=True, exist_ok=True)
    t_all = time.time()
    rep: dict = {"name": a.name, "schema": a.schema, "topic": a.topic, "rules": a.rules, "sample": a.sample,
                 "max_offsets": a.max_offsets, "master": a.master, "shuffle_partitions": a.shuffle,
                 "delay_s": 1, "async_judge": True, "facts_view": False}
    sh([PY, "-m", "ctm.store.apply", "--schema", a.schema, "--reset"])
    print(json.dumps(ensure_topics(kafka_bootstrap(), recreate=True, names=[a.topic])), flush=True)
    sh(["docker", "compose", "run", "--rm", "--no-deps", "spark", "python3", "jobs/08_stream_match.py", "clean",
        "--name", a.name])
    state = REPO / f"data/processed/stream/replayer/{a.name}.json"
    state.unlink(missing_ok=True)
    t = time.time()
    r = sh([PY, "jobs/07_replay_to_kafka.py", "run", "--topic", a.topic, "--sample", str(a.sample), "--fast",
            "--state", str(state)])
    rep["replay"] = json.loads([ln for ln in r.stdout.splitlines() if ln.startswith("{")][-1])
    common = ["--name", a.name, "--schema", a.schema, "--master", a.master, "--shuffle-partitions", str(a.shuffle),
              "--rules", a.rules]
    t = time.time()
    with MemSampler("ctm-init-full") as ms:
        r = sh(spark(["init-state", *common, "--sample", str(a.sample), "--async-judge", "--no-facts-view",
                      "--judge-rows", a.judge_rows], name="ctm-init-full"), check=False)
    done = [ln for ln in r.stdout.splitlines() if ln.startswith("[init] {")]
    if not done:  # the summary line comes after the state and the initial rows are written
        print(r.stdout[-4000:], r.stderr[-4000:])
        raise SystemExit("init-state failed")
    rep["init"] = {"wall_s": round(time.time() - t, 1), "memory": ms.summary(), "exit_code": r.returncode,
                   "info": json.loads(done[-1][7:])}
    run = spark(["run", *common, "--topic", a.topic, "--max-offsets", str(a.max_offsets),
                 "--judge-rows", a.judge_rows, "--sink", a.sink], name="ctm-stream-full")
    for kv in a.run_env or []:  # e.g. CTM_SINK_PID_DIR=/tmp/ctm_sink_pids (memory measurements)
        run[4:4] = ["-e", kv]
    rep["sink"] = a.sink
    t = time.time()
    crashes = []
    for var, b in (("CTM_CRASH_AFTER_STAGING", a.crash_after_staging), ("CTM_CRASH_AFTER_SINK", a.crash_after_sink)):
        if not b:
            continue  # hard exit (os._exit) inside batch b, then the next run resumes from the checkpoint
        r = sh(run[:4] + ["-e", f"{var}={b}"] + run[4:], check=False)
        subprocess.run(["docker", "rm", "-f", "ctm-stream-full"], capture_output=True)
        crashes.append({"var": var, "batch": b, "exit_code": r.returncode, "wall_s": round(time.time() - t, 1)})
        print(f"   {var}={b}: exit code {r.returncode}", flush=True)
    rep["crashes"] = crashes
    with MemSampler("ctm-stream-full") as ms:
        r = sh(run + (["--bulk-indexes"] if a.bulk_indexes else []))
    rep["stream"] = {"wall_s": round(time.time() - t, 1), "memory": ms.summary()}
    rebuilt = [ln for ln in r.stdout.splitlines() if "indexes rebuilt in" in ln]
    if rebuilt:
        rep["stream"]["index_rebuild"] = rebuilt[-1]
    sh([PY, "jobs/07_replay_to_kafka.py", "tick", "--topic", a.topic, "--at", "2026-11-01T00:00:01Z"])
    t = time.time()
    with MemSampler("ctm-stream-full") as ms:
        sh(run)
    rep["after_tick"] = {"wall_s": round(time.time() - t, 1), "memory": ms.summary()}
    rep["end_to_end_s"] = round(time.time() - t_all, 1)
    (OUT / f"{a.name}.json").write_text(json.dumps(rep, indent=1, default=str), encoding="utf-8")
    return cmd_measure(a)


def cmd_measure(a) -> int:
    f = OUT / f"{a.name}.json"
    rep = json.loads(f.read_text(encoding="utf-8")) if f.is_file() else {"name": a.name, "schema": a.schema}
    ref = Path(a.reference) if a.reference else REF
    if (ref / "status_changes.parquet").is_file():  # row-level comparison needs the offline status-change table
        out = OUT / f"{a.name}_compare.json"
        sh([PY, "scripts/stream_compare.py", "--schema", a.schema, "--reference", str(ref), "--out", str(out)],
           check=False)
        cmp_ = json.loads(out.read_text(encoding="utf-8"))
        rep["identical"] = cmp_["identical"]
        rep["compare"] = {
            "status_changes": {k: cmp_["status_changes"][k] for k in ("offline", "stream", "only_offline",
                                                                      "only_stream")},
            "final_pairs": {k: cmp_["final_pairs"][k] for k in ("offline", "stream", "different")},
            "to_confirm": {k: v for k, v in cmp_["to_confirm"].items() if k != "unexplained_examples"},
            "counters_different": cmp_.get("counters", {}).get("different"),
            "candidate_picture_different": cmp_["candidate_picture"]["different"],
            "pair_status_table": cmp_.get("pair_status_table")}
    else:
        rep["identical"] = None
        rep["compare"] = f"{ref} has no status_changes.parquet: use scripts/stream_compare_aggregate.py"
    m = json.loads((ref / "metrics.json").read_text(encoding="utf-8"))
    off_judge = m["engines"]["ours_burst"]["judge_calls"]
    st_judge = q(a.schema, "SELECT count(*) FROM judge_requests")[0][0]
    latest_st = q(a.schema, "SELECT count(*) FROM judge_latest")[0][0]
    latest_distinct = q(a.schema, "SELECT count(DISTINCT (patient_id, criterion_id)) FROM judge_requests")[0][0]
    rep["judge_requests"] = {"offline_judge_calls": off_judge, "stream_requests": st_judge,
                             "stream_latest_rows": latest_st, "stream_distinct_patient_criterion": latest_distinct,
                             "offline_latest_reported": (m.get("full_rule_set", {}).get("overall", {})
                                                         .get("latest_requests", {}).get("all"))}
    rep["summary"] = summarize(a.schema)
    rep["tables"] = table_sizes(a.schema)
    ck = f"/scratch/ctm_stream/{a.name}/checkpoint"
    rep["checkpoint_bytes"] = du(ck)
    rep["checkpoint_state_bytes"] = du(ck + "/state")
    r = subprocess.run(["docker", "compose", "run", "--rm", "--no-deps", "spark", "python3",
                        "scripts/stream_state_stats.py", ck], cwd=REPO, capture_output=True, text=True,
                       encoding="utf-8", errors="replace")
    try:
        rep["state_blobs_end"] = json.loads([ln for ln in r.stdout.splitlines() if ln.startswith("{")][-1])
    except Exception:  # noqa: BLE001
        rep["state_blobs_end"] = {"error": (r.stderr or r.stdout)[-1500:]}
    f.write_text(json.dumps(rep, indent=1, default=str), encoding="utf-8")
    print(json.dumps({k: rep.get(k) for k in ("identical", "compare", "judge_requests", "state_blobs_end",
                                              "checkpoint_state_bytes")}, indent=1, default=str))
    return 0 if rep["identical"] in (True, None) else 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for n in ("run", "measure"):
        p = sub.add_parser(n)
        p.add_argument("--name", default="full1000")
        p.add_argument("--schema", default="stream_full_1000")
        p.add_argument("--topic", default="patient-events-full")
        p.add_argument("--rules", default="full_a_conv3")
        p.add_argument("--sample", type=int, default=1000)
        p.add_argument("--max-offsets", type=int, default=50000)
        p.add_argument("--master", default="local[16]")
        p.add_argument("--shuffle", type=int, default=24)
        p.add_argument("--judge-rows", choices=("all", "latest"), default="all")
        p.add_argument("--reference", default=None, help="offline run directory (default: R5 1,000 patients)")
        p.add_argument("--sink", default="parallel", choices=("parallel", "driver"), help="jobs/08 run --sink")
        p.add_argument("--run-env", nargs="*", default=None, help="KEY=VALUE for the stream container")
        p.add_argument("--bulk-indexes", action="store_true",
                       help="main stream run: drop the secondary indexes, rebuild them at its end (timed)")
        p.add_argument("--crash-after-staging", type=int, default=0,
                       help="first: a run that dies in this batch after the staging writes, before the merge")
        p.add_argument("--crash-after-sink", type=int, default=0,
                       help="then: a run that dies in this batch after the merge commit, before Spark's checkpoint")
    a = ap.parse_args(argv)
    return {"run": cmd_run, "measure": cmd_measure}[a.cmd](a)


if __name__ == "__main__":
    raise SystemExit(main())
