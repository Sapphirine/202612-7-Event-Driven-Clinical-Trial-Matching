"""Performance runs of the streaming job (full population, scaling, paced demo), from the Windows host.

    .venv\\Scripts\\python scripts\\stream_perf.py prefill                 # topic <- all 19.19 M replay events
    .venv\\Scripts\\python scripts\\stream_perf.py init                    # initial state of all 22,901 patients
    .venv\\Scripts\\python scripts\\stream_perf.py full                    # stream the whole topic, measure
    .venv\\Scripts\\python scripts\\stream_perf.py prefill --to 2017-11-01 # topic <- first simulated year only
    .venv\\Scripts\\python scripts\\stream_perf.py scale                   # local[4..24] x shuffle partitions
    .venv\\Scripts\\python scripts\\stream_perf.py readbench               # Kafka read + parse only
    .venv\\Scripts\\python scripts\\stream_perf.py paced --years 3         # demo speed, latency a viewer sees

Results: data/processed/stream/perf/*.json. Database schemas stream_perf* (the acceptance result in
schema "stream" is not touched). Kafka topic patient-events is recreated by prefill / paced.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
from datetime import datetime
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))
PY = sys.executable
OUT = REPO / "data/processed/stream/perf"
NAME = "perf"
MONTH_S = 30.44 * 86400


def sh(cmd, check=True, env=None, show=("[", "{")):
    print("$ " + " ".join(cmd), flush=True)
    full = list(cmd)
    if env:
        i = full.index("run") + 1
        for k, v in env.items():
            full[i:i] = ["-e", f"{k}={v}"]
    r = subprocess.run(full, cwd=REPO, text=True, capture_output=True, encoding="utf-8", errors="replace")
    for ln in r.stdout.splitlines():
        if ln.startswith(show):
            print("   " + ln[:240])
    if check and r.returncode != 0:
        print(r.stdout[-3000:], r.stderr[-3000:])
        raise SystemExit(f"failed: {' '.join(cmd)}")
    return r


def spark_cmd(args, name=None):
    base = ["docker", "compose", "run", "--rm"] + (["--name", name] if name else [])
    return base + ["spark", "python3", "jobs/08_stream_match.py"] + args


class MemSampler:
    """docker stats of the spark run container every few seconds."""

    def __init__(self, container: str, every: float = 2.0):
        self.c, self.every, self.samples, self._stop = container, every, [], False
        self.t = threading.Thread(target=self.loop, daemon=True)

    def loop(self):
        while not self._stop:
            r = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}|{{.CPUPerc}}", self.c],
                               capture_output=True, text=True)
            s = r.stdout.strip()
            if s and "|" in s:
                mem, cpu = s.split("|")
                self.samples.append((time.time(), _bytes(mem.split("/")[0].strip()), float(cpu.strip("% ") or 0)))
            time.sleep(self.every)

    def __enter__(self):
        self.t.start()
        return self

    def __exit__(self, *a):
        self._stop = True

    def summary(self):
        if not self.samples:
            return {}
        mem = [m for _, m, _ in self.samples]
        cpu = [c for _, _, c in self.samples]
        return {"samples": len(mem), "mem_max_gib": round(max(mem) / 2 ** 30, 2),
                "mem_mean_gib": round(sum(mem) / len(mem) / 2 ** 30, 2),
                "cpu_mean_pct": round(sum(cpu) / len(cpu), 1), "cpu_max_pct": round(max(cpu), 1)}


def _bytes(s: str) -> int:
    units = {"KiB": 2 ** 10, "MiB": 2 ** 20, "GiB": 2 ** 30, "TiB": 2 ** 40, "kB": 1e3, "MB": 1e6, "GB": 1e9, "B": 1}
    for u, f in sorted(units.items(), key=lambda x: -len(x[0])):
        if s.endswith(u):
            return int(float(s[:-len(u)]) * f)
    return 0


def du(path: str) -> int:
    r = subprocess.run(["docker", "compose", "run", "--rm", "--no-deps", "spark", "du", "-sb", path], cwd=REPO,
                       capture_output=True, text=True)
    try:
        return int(r.stdout.split()[0])
    except Exception:
        return -1


def summarize(schema: str) -> dict:
    """Throughput, batch durations, latency, time split and state size from batch_metrics."""
    import psycopg
    from psycopg.rows import dict_row

    from ctm.store.sink import hist_quantiles
    from ctm.stream.config import pg_dsn

    with psycopg.connect(pg_dsn(), row_factory=dict_row) as conn:
        rows = conn.execute(f"SELECT * FROM {schema}.batch_metrics WHERE batch_id >= 0 ORDER BY batch_id").fetchall()
    if not rows:
        return {}
    ev = [r for r in rows if (r["events_applied"] or 0) + (r["counters"] or {}).get("events_in", 0) > 0]
    first, last = rows[0], rows[-1]
    events = sum((r["counters"] or {}).get("events_in", 0) for r in rows)
    wall = (max(r["committed_at"] for r in rows) - min(r["started_at"] for r in rows)).total_seconds()
    steady = [r for r in ev if r["batch_id"] > 0]
    s_events = sum((r["counters"] or {}).get("events_in", 0) for r in steady)
    s_wall = ((max(r["committed_at"] for r in steady) - min(r["started_at"] for r in steady)).total_seconds()
              if steady else 0)
    bms = sorted(r["batch_ms"] for r in ev if r["batch_ms"])

    def q(v, p):
        return v[min(len(v) - 1, int(p * len(v)))] if v else None

    hist: dict = {}
    for r in rows:
        for k, n in (r["latency_hist"] or {}).items():
            hist[k] = hist.get(k, 0) + n
    tot = lambda k: sum((r[k] or 0) for r in rows)  # noqa: E731
    c = {}
    for r in rows:
        for k, v in (r["counters"] or {}).items():
            if isinstance(v, (int, float)):
                c[k] = c.get(k, 0) + v
    dur = {}
    for r in rows:
        for k, v in ((r["progress"] or {}).get("durationMs") or {}).items():
            dur[k] = dur.get(k, 0) + v
    so = ((last["progress"] or {}).get("stateOperators") or [{}])[0] if last["progress"] else {}
    cm = so.get("customMetrics", {})
    return {
        "batches": len(rows), "batches_with_events": len(ev), "events": events, "wall_s": round(wall, 1),
        "events_per_s": round(events / wall, 1) if wall else None,
        "steady": {"events": s_events, "wall_s": round(s_wall, 1),
                   "events_per_s": round(s_events / s_wall, 1) if s_wall else None,
                   "note": "batches after the first (the first one also loads the initial state of every patient)"},
        "first_batch_ms": first["batch_ms"], "first_batch_events": (first["counters"] or {}).get("events_in", 0),
        "batch_ms": {"p50": q(bms, .5), "p95": q(bms, .95), "max": bms[-1] if bms else None},
        "latency_ms": hist_quantiles(hist),
        "time_split_s": {"collect (Kafka read + parse + shuffle + stateful step)": round(tot("collect_ms") / 1e3, 1),
                         "sink (PostgreSQL)": round(tot("sink_ms") / 1e3, 1),
                         "python_step_sum_all_workers": round(c.get("step_us", 0) / 1e6, 1),
                         "state_rpc_sum_all_workers (ValueState get/update + timer calls)":
                             round(c.get("state_rpc_us", 0) / 1e6, 1),
                         "codec_sum_all_workers (blob JSON (de)serialisation)": round(c.get("codec_us", 0) / 1e6, 1),
                         "state_io_sum_all_workers (v1: rpc + codec)": round(c.get("state_io_us", 0) / 1e6, 1),
                         "spark_trigger_durations_ms": dur},
        "work": {k: c.get(k, 0) for k in ("events_in", "bursts", "keys", "timer_calls", "judge_requests",
                                          "change_rows", "pair_rows", "timers_fired", "late_bursts", "duplicates",
                                          "events_after_death")},
        "state": {"rows": so.get("numRowsTotal"), "memory_used_bytes": so.get("memoryUsedBytes"),
                  "rocksdb_sst_bytes": cm.get("rocksdbSstFileSize"),
                  "rocksdb_pinned_block_bytes": cm.get("rocksdbPinnedBlocksMemoryUsage")},
        "dropped_by_watermark": sum((r["rows_dropped_by_watermark"] or 0) for r in rows),
        "sim_end": str(max((r["sim_ts_max"] for r in rows if r["sim_ts_max"]), default=None)),
    }


def write(name: str, obj: dict) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / f"{name}.json").write_text(json.dumps(obj, indent=1, default=str), encoding="utf-8")
    print(f"[perf] wrote {OUT / (name + '.json')}")


def run_stream(args, container, schema, extra=(), env=None) -> tuple[dict, dict]:
    sh([PY, "-m", "ctm.store.apply", "--schema", schema, "--reset"])
    t = time.time()
    with MemSampler(container) as ms:
        sh(spark_cmd(["run", "--name", NAME, "--schema", schema, *args, *extra], name=container), env=env)
    wall = time.time() - t
    return summarize(schema), {"container_wall_s": round(wall, 1), "memory": ms.summary()}


# ------------------------------------------------------------------ commands


def cmd_prefill(a):
    sh([PY, "jobs/07_replay_to_kafka.py", "topics", "--recreate"])
    args = ["jobs/07_replay_to_kafka.py", "run", "--sample", str(a.sample), "--fast", "--fresh",
            "--state", str(REPO / "data/processed/stream/replayer/perf_prefill.json"), "--phase", a.phase]
    if a.t_from:
        args += ["--from", a.t_from]
    if a.to:
        args += ["--to", a.to]
    r = sh([PY, *args])
    st = json.loads([ln for ln in r.stdout.splitlines() if ln.startswith("{")][-1])
    write(f"prefill_{a.tag}", st)


def cmd_init(a):
    t = time.time()
    with MemSampler(f"ctm-init-{NAME}") as ms:
        r = sh(spark_cmd(["init-state", "--name", NAME, "--schema", "stream_perf", "--sample", "0",
                          "--master", a.master, "--shuffle-partitions", "48", "--reset-db"], name=f"ctm-init-{NAME}"))
    info = json.loads([ln for ln in r.stdout.splitlines() if ln.startswith("[init] {")][-1][7:])
    info["container_wall_s"] = round(time.time() - t, 1)
    info["memory"] = ms.summary()
    info["state_parquet_bytes"] = du(f"/scratch/ctm_stream/{NAME}/init/state")
    write("init_full", info)


def cmd_full(a):
    ck = f"/scratch/ctm_stream/{NAME}/ck_full"
    subprocess.run(["docker", "compose", "run", "--rm", "--no-deps", "spark", "rm", "-rf", ck], cwd=REPO)
    args = ["--master", a.master, "--shuffle-partitions", str(a.shuffle), "--max-offsets", str(a.max_offsets),
            "--checkpoint", ck, "--api", a.api]
    s, extra = run_stream(args, "ctm-stream-perf", "stream_perf_full")
    # end tick, then let the timers fire (not part of the throughput numbers)
    sh([PY, "jobs/07_replay_to_kafka.py", "tick", "--at", "2026-11-01T00:00:01Z"])
    sh(spark_cmd(["run", "--name", NAME, "--schema", "stream_perf_full", *args], name="ctm-stream-perf"))
    extra["checkpoint_bytes"] = du(ck)
    extra["checkpoint_state_bytes"] = du(ck + "/state")
    write(f"full_{a.tag}", {"config": vars(a), "summary": s, **extra, "after_tick": summarize("stream_perf_full"),
                            "per_batch": per_batch("stream_perf_full")})


def per_batch(schema: str) -> list[dict]:
    import psycopg
    from psycopg.rows import dict_row

    from ctm.stream.config import pg_dsn

    with psycopg.connect(pg_dsn(), row_factory=dict_row) as conn:
        rows = conn.execute(f"SELECT batch_id, batch_ms, collect_ms, sink_ms, python_step_ms, counters, sim_ts_max "
                            f"FROM {schema}.batch_metrics WHERE batch_id >= 0 ORDER BY batch_id").fetchall()
    return [{"batch_id": r["batch_id"], "batch_ms": r["batch_ms"], "collect_ms": r["collect_ms"],
             "sink_ms": r["sink_ms"], "python_step_ms": r["python_step_ms"],
             "state_rpc_ms": (r["counters"] or {}).get("state_rpc_us", 0) // 1000,
             "codec_ms": (r["counters"] or {}).get("codec_us", 0) // 1000,
             "keys": (r["counters"] or {}).get("keys"), "events": (r["counters"] or {}).get("events_in"),
             "sim_ts_max": str(r["sim_ts_max"])} for r in rows]


def cmd_scale(a):
    out = OUT / f"scale_{a.tag}.json"
    res = json.loads(out.read_text(encoding="utf-8"))["runs"] if (a.append and out.is_file()) else []
    configs = [(f"local[{n}]", a.shuffle) for n in (4, 8, 16, 24)] + \
              [(a.master, sp) for sp in (8, 16, 48) if sp != a.shuffle]
    if a.only:
        configs = [(x.split(":")[0], int(x.split(":")[1])) for x in a.only.split(",")]
    for master, sp in configs:
        tag = f"{master.replace('[', '').replace(']', '')}_sp{sp}"
        ck = f"/scratch/ctm_stream/{NAME}/ck_scale_{tag}"
        subprocess.run(["docker", "compose", "run", "--rm", "--no-deps", "spark", "rm", "-rf", ck], cwd=REPO)
        args = ["--master", master, "--shuffle-partitions", str(sp), "--max-offsets", str(a.max_offsets),
                "--checkpoint", ck, "--api", a.api]
        s, extra = run_stream(args, f"ctm-stream-scale", "stream_perf_scale")
        row = {"master": master, "shuffle_partitions": sp, "api": a.api, "max_offsets": a.max_offsets,
               **{k: s.get(k) for k in (
            "events", "wall_s", "events_per_s", "steady", "first_batch_ms", "batch_ms", "batches")},
               "time_split_s": s.get("time_split_s"), **extra}
        res.append(row)
        print(f"[scale] {master} sp={sp}: {s.get('events_per_s')} ev/s (steady {s['steady']['events_per_s']})",
              flush=True)
        write(f"scale_{a.tag}", {"slice": a.tag, "max_offsets": a.max_offsets, "runs": res})
        subprocess.run(["docker", "compose", "run", "--rm", "--no-deps", "spark", "rm", "-rf", ck], cwd=REPO)


def cmd_readbench(a):
    r = sh(["docker", "compose", "run", "--rm", "spark", "python3", "scripts/stream_readbench.py",
            "--master", a.master])
    st = json.loads([ln for ln in r.stdout.splitlines() if ln.startswith("{")][-1])
    write(f"readbench_{a.tag}", st)


BLOB_STATS = r"""
import json, sys, zlib, pyarrow.parquet as pq
t = pq.read_table(sys.argv[1], columns=["blob"])
raw, packed = [], []
for b in t["blob"].to_pylist():
    packed.append(len(b))
    raw.append(len(b) if b[:1] == b"{" else len(zlib.decompress(b)))
def q(v):
    v = sorted(v); n = len(v)
    return {"n": n, "median": v[n // 2], "p90": v[int(.9 * n)], "p99": v[int(.99 * n)], "max": v[-1], "sum": sum(v)}
print(json.dumps({"json_bytes": q(raw), "stored_bytes": q(packed)}))
"""


def cmd_blobs(a):
    """Size distribution of the initial per-patient blobs (JSON and as stored)."""
    r = sh(["docker", "compose", "run", "--rm", "--no-deps", "spark", "python3", "-c", BLOB_STATS,
            f"/scratch/ctm_stream/{NAME}/init/state"])
    write(f"blobs_{a.tag}", json.loads([ln for ln in r.stdout.splitlines() if ln.startswith("{")][-1]))


def cmd_report(a):
    """Print the scaling table (markdown) from scale_<tag>.json."""
    d = json.loads((OUT / f"scale_{a.tag}.json").read_text(encoding="utf-8"))
    print("| master | shuffle | api | batch size | events | wall s | events/s | steady events/s | batch p50 ms | "
          "python step s | state rpc s | codec s | mem max GiB |")
    print("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for r in d["runs"]:
        ts = r.get("time_split_s") or {}
        g = lambda k: next((v for kk, v in ts.items() if kk.startswith(k)), None)  # noqa: E731
        print(f"| {r['master']} | {r['shuffle_partitions']} | {r.get('api', 'row')} | {r.get('max_offsets', '')} | "
              f"{r['events']:,} | {r['wall_s']} | "
              f"{r['events_per_s']:,.0f} | {r['steady']['events_per_s']:,.0f} | {r['batch_ms']['p50']} | "
              f"{g('python_step')} | {g('state_rpc')} | {g('codec')} | {(r.get('memory') or {}).get('mem_max_gib')} |")


def cmd_paced(a):
    """Demo-like: stream running, replayer at ~1 simulated month per 10 s, everyone, a few years."""
    sh([PY, "jobs/07_replay_to_kafka.py", "topics", "--recreate"])
    ck = f"/scratch/ctm_stream/{NAME}/ck_paced"
    subprocess.run(["docker", "compose", "run", "--rm", "--no-deps", "spark", "rm", "-rf", ck], cwd=REPO)
    schema = "stream_perf_paced"
    sh([PY, "-m", "ctm.store.apply", "--schema", schema, "--reset"])
    speed = MONTH_S / a.seconds_per_month
    end = f"{2016 + a.years}-11-01T00:00:00Z"
    container = "ctm-stream-paced"
    cmd = spark_cmd(["run", "--name", NAME, "--schema", schema, "--master", a.master, "--shuffle-partitions",
                     str(a.shuffle), "--max-offsets", "0", "--trigger", a.trigger, "--checkpoint", ck, "--api", a.api,
                     "--max-idle-s", "30"], name=container)
    print("$ " + " ".join(cmd), flush=True)
    with MemSampler(container) as ms:
        p = subprocess.Popen(cmd, cwd=REPO, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        # a tick makes the first batch run (it loads every patient's initial state); wait for it before the
        # replay clock starts. The tick promises "every event <= its time is written", so it must be one second
        # *before* the first event (2016-11-01T00:00:00 has events): otherwise those events count as late.
        import psycopg

        from ctm.stream.config import pg_dsn
        time.sleep(20)
        sh([PY, "jobs/07_replay_to_kafka.py", "tick", "--at", "2016-10-31T23:59:59Z"])
        while True:
            time.sleep(2)
            try:
                with psycopg.connect(pg_dsn()) as conn:
                    n = conn.execute(f"SELECT count(*) FROM {schema}.batch_metrics").fetchone()[0]
                if n >= 1:
                    break
            except Exception:
                pass
            if p.poll() is not None:
                raise SystemExit("stream exited early")
        t0 = time.time()
        r = sh([PY, "jobs/07_replay_to_kafka.py", "run", "--sample", "0", "--speed", str(speed), "--fresh",
                "--state", str(REPO / "data/processed/stream/replayer/perf_paced.json"), "--to", end])
        replay_wall = time.time() - t0
        p.wait()
    s = summarize(schema)
    write(f"paced_{a.tag}", {"config": vars(a), "speed_sim_s_per_wall_s": round(speed, 1), "sim_end": end,
                             "replay_wall_s": round(replay_wall, 1),
                             "replayer": json.loads([ln for ln in r.stdout.splitlines() if ln.startswith("{")][-1]),
                             "summary": s, "memory": ms.summary()})


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for n in ("prefill", "init", "full", "scale", "readbench", "paced", "blobs", "report"):
        p = sub.add_parser(n)
        p.add_argument("--tag", default="v1")
        p.add_argument("--master", default="local[16]")
        p.add_argument("--shuffle", type=int, default=24)
        p.add_argument("--max-offsets", type=int, default=200_000)
        p.add_argument("--api", default="row", choices=("row", "pandas"))
        if n == "prefill":
            p.add_argument("--sample", type=int, default=0)
            p.add_argument("--from", dest="t_from", default=None)
            p.add_argument("--to", default=None)
            p.add_argument("--phase", default="replay", choices=("replay", "history"))
        if n == "scale":
            p.add_argument("--only", default=None, help="e.g. local[16]:24,local[8]:24")
            p.add_argument("--append", action="store_true", help="add to an existing scale_<tag>.json")
        if n == "paced":
            p.add_argument("--years", type=int, default=3)
            p.add_argument("--seconds-per-month", type=float, default=10.0)
            p.add_argument("--trigger", default="0 seconds")
    a = ap.parse_args(argv)
    {"prefill": cmd_prefill, "init": cmd_init, "full": cmd_full, "scale": cmd_scale, "readbench": cmd_readbench,
     "paced": cmd_paced, "blobs": cmd_blobs, "report": cmd_report}[a.cmd](a)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
