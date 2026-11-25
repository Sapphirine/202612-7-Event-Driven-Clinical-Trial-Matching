"""Acceptance test, end to end: 1,000 patients through Kafka -> Spark -> PostgreSQL vs the offline replay.

One command (from the repo root, Windows host, Docker running):

    .venv\\Scripts\\python scripts\\stream_acceptance.py                 # kill + restart in the middle
    .venv\\Scripts\\python scripts\\stream_acceptance.py --kill-after 0  # no kill

Steps:
 1. reference: the offline R4 run on the same 1,000 patients (jobs/06; produced if missing);
 2. reset: PostgreSQL schema, the patient-events topic, the run's checkpoint and initial state;
 3. replay the sample into Kafka (stopped once half-way and resumed, to exercise the replayer restart);
 4. initial state (Spark batch job: history + initial evaluation);
 5. the streaming query until the topic is drained, interrupted twice: a hard exit right after the
    database commit of batch ``--crash-after-sink`` (before Spark records the batch as done, so Spark
    runs that batch again: the sink must replace, not duplicate), then SIGKILL (docker kill) at a
    random point after ``--kill-after`` batches; each time it restarts from its checkpoint;
 6. the end-of-replay tick, and the query once more (fires the timers up to the window end);
 7. scripts/stream_compare.py: status changes, final pairs, counters, candidate picture.

Report: data/processed/stream/acceptance/<name>.json (and the database schema keeps the result).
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
PY = sys.executable
REF_RUN = "R4_pilot_v2_1000p_stream_ref"
OUT = REPO / "data/processed/stream/acceptance"


def sh(cmd: list[str], check: bool = True, quiet: bool = False) -> subprocess.CompletedProcess:
    print("$ " + " ".join(cmd), flush=True)
    r = subprocess.run(cmd, cwd=REPO, text=True, capture_output=True, encoding="utf-8", errors="replace")
    if not quiet:
        for line in r.stdout.splitlines():
            if line.startswith(("[", "{", "status", "final", "to_confirm", "counters", "candidate", "stream run",
                                "IDENTICAL")):
                print("   " + line)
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


def max_batch(schema: str) -> int:
    import psycopg

    from ctm.stream.config import pg_dsn

    try:
        with psycopg.connect(pg_dsn()) as conn:
            r = conn.execute(f"SELECT coalesce(max(batch_id), -1) FROM {schema}.batch_metrics").fetchone()
            return int(r[0])
    except Exception:
        return -1


def retried(schema: str) -> list[dict]:
    import psycopg

    from ctm.stream.config import pg_dsn

    with psycopg.connect(pg_dsn()) as conn:
        rows = conn.execute(f"SELECT batch_id, attempts, replaced_rows FROM {schema}.batch_metrics "
                            "WHERE attempts > 1 ORDER BY batch_id").fetchall()
    return [{"batch_id": b, "attempts": n, "replaced_rows": r} for b, n, r in rows]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--name", default="acc")
    ap.add_argument("--schema", default="stream")
    ap.add_argument("--sample", type=int, default=1000)
    ap.add_argument("--crash-after-sink", type=int, default=8,
                    help="first run: hard exit right after the database commit of this batch (0 = never)")
    ap.add_argument("--kill-after", type=int, default=20, help="then: docker kill after this many batches (0 = never)")
    ap.add_argument("--max-offsets", type=int, default=20000)
    ap.add_argument("--master", default="local[16]")
    ap.add_argument("--shuffle-partitions", type=int, default=16)
    ap.add_argument("--step-mode", default="session", choices=("session", "pure"))
    ap.add_argument("--reference", default=None, help="offline run dir (default: produce/reuse " + REF_RUN + ")")
    a = ap.parse_args(argv)
    t0 = time.time()
    rep: dict = {"name": a.name, "schema": a.schema, "sample": a.sample, "kill_after": a.kill_after,
                 "max_offsets": a.max_offsets, "master": a.master, "shuffle_partitions": a.shuffle_partitions,
                 "step_mode": a.step_mode}

    # 1. reference
    ref = Path(a.reference) if a.reference else REPO / "data/processed/replay" / REF_RUN
    if not (ref / "status_changes.parquet").is_file():
        sh([PY, "jobs/06_local_replay.py", "--rules", "data/processed/rules/pilot_v2/criteria_rules.jsonl",
            "--sample", str(a.sample), "--workers", "12", "--cascade", "--consistency-fraction", "0",
            "--run-name", ref.name])
    rep["reference"] = str(ref.relative_to(REPO))

    # 2. reset
    sh([PY, "-m", "ctm.store.apply", "--schema", a.schema, "--reset"])
    sh([PY, "jobs/07_replay_to_kafka.py", "topics", "--recreate"])
    sh(["docker", "compose", "run", "--rm", "--no-deps", "spark", "python3", "jobs/08_stream_match.py", "clean",
        "--name", a.name])
    state = REPO / f"data/processed/stream/replayer/{a.name}.json"
    state.unlink(missing_ok=True)

    # 3. replay, stopped half-way and resumed
    rp = ["jobs/07_replay_to_kafka.py", "run", "--sample", str(a.sample), "--fast", "--state", str(state)]
    t = time.time()
    sh([PY, *rp, "--max-messages", "400000"])
    r = sh([PY, *rp])
    last = json.loads([ln for ln in r.stdout.splitlines() if ln.startswith("{")][-1])
    rep["replay"] = {"messages": last["messages_total"], "wall_s": round(time.time() - t, 1)}

    # 4. initial state
    common = ["--name", a.name, "--schema", a.schema, "--master", a.master,
              "--shuffle-partitions", str(a.shuffle_partitions), "--step-mode", a.step_mode]
    t = time.time()
    sh(spark(["init-state", *common, "--sample", str(a.sample)]))
    rep["init_state_s"] = round(time.time() - t, 1)

    # 5. stream (crashed once after a database commit, killed once at a random point)
    run = spark(["run", *common, "--max-offsets", str(a.max_offsets)], name=f"ctm-stream-{a.name}")
    t = time.time()
    kills = []
    if a.crash_after_sink:
        sh(spark(["run", *common, "--max-offsets", str(a.max_offsets)], name=f"ctm-stream-{a.name}",
                 env={"CTM_CRASH_AFTER_SINK": a.crash_after_sink}), check=False)
        kills.append({"hard_exit_after_db_commit_of_batch": a.crash_after_sink, "wall_s": round(time.time() - t, 1)})
        subprocess.run(["docker", "rm", "-f", f"ctm-stream-{a.name}"], capture_output=True)
    if a.kill_after:
        print(f"$ {' '.join(run)}  (to be killed after {a.kill_after} batches)", flush=True)
        p = subprocess.Popen(run, cwd=REPO, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        while p.poll() is None and max_batch(a.schema) < a.kill_after:
            time.sleep(0.5)
        time.sleep(1.3)  # land inside a batch
        mb = max_batch(a.schema)
        subprocess.run(["docker", "kill", f"ctm-stream-{a.name}"], capture_output=True)
        p.wait()
        kills.append({"killed_after_batch": mb, "wall_s": round(time.time() - t, 1)})
        print(f"   killed the query after committed batch {mb}", flush=True)
        subprocess.run(["docker", "rm", "-f", f"ctm-stream-{a.name}"], capture_output=True)
    sh(run)
    rep["stream_s"] = round(time.time() - t, 1)
    rep["kills"] = kills
    rep["retried_batches"] = retried(a.schema)

    # 6. end tick, then fire the remaining timers
    sh([PY, "jobs/07_replay_to_kafka.py", "tick", "--at", "2026-11-01T00:00:01Z"])
    sh(spark(["run", *common, "--max-offsets", str(a.max_offsets)], name=f"ctm-stream-{a.name}"))

    # 7. compare
    OUT.mkdir(parents=True, exist_ok=True)
    out = OUT / f"{a.name}_compare.json"
    r = sh([PY, "scripts/stream_compare.py", "--schema", a.schema, "--reference", str(ref), "--out", str(out)],
           check=False)
    cmp_ = json.loads(out.read_text(encoding="utf-8"))
    rep["identical"] = cmp_["identical"]
    rep["summary"] = {
        "status_changes": {k: cmp_["status_changes"][k] for k in ("offline", "stream", "only_offline", "only_stream")},
        "final_pairs": {k: cmp_["final_pairs"][k] for k in ("offline", "stream", "different")},
        "to_confirm": {k: v for k, v in cmp_["to_confirm"].items() if k != "unexplained_examples"},
        "counters_different": cmp_.get("counters", {}).get("different"),
        "candidate_picture_different": cmp_["candidate_picture"]["different"],
        "stream_run": cmp_["stream_run"],
    }
    rep["counters"] = cmp_.get("counters", {}).get("stream")
    rep["wall_s"] = round(time.time() - t0, 1)
    (OUT / f"{a.name}.json").write_text(json.dumps(rep, indent=1, default=str), encoding="utf-8")
    print(json.dumps(rep["summary"], indent=1, default=str))
    print(f"ACCEPTANCE {'PASSED: identical' if rep['identical'] else 'FAILED: different'} ({rep['wall_s']} s)")
    return 0 if rep["identical"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
