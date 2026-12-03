"""Throughput experiment (Experiment 5): drive one stream run at fixed arrival rates and record everything.

All names used here must start with ``exp5`` (run name / checkpoint folder, PostgreSQL schema) or
``patient-events-exp5`` (Kafka topic); the script refuses anything else, so it can never touch other runs.

    # starting state (batch job in the spark container; the memory watch runs alongside)
    .venv\\Scripts\\python scripts\\exp5_ladder.py init --name exp5_l1 --schema exp5_l1
    .venv\\Scripts\\python scripts\\exp5_ladder.py init --name exp5_s2 --schema exp5_s2 --no-initial-rows ^
        --events data/processed/stream/exp5/clones_x4/events --patients data/processed/stream/exp5/clones_x4/patients ^
        --patients-file data/processed/stream/exp5/clones_x4/patients_x2.txt

    # a run: topic, warm-up tick, stream container, memory watch, paced producer, optional tail + end tick
    .venv\\Scripts\\python scripts\\exp5_ladder.py run --name exp5_l1 --schema exp5_l1 ^
        --topic patient-events-exp5-l1 --schedule 1000:420,1500:420 --tail-to 2017-02-01

    # remove a run's checkpoint, topic and schema
    .venv\\Scripts\\python scripts\\exp5_ladder.py clean --name exp5_l1 --schema exp5_l1 --topic patient-events-exp5-l1

``run`` sequence: (re)create the topic with ``--partitions``; send a tick one second before the window start
(the first batch then loads the initial state of every patient before any event arrives); start the stream
(``jobs/08 run``, trigger "0 seconds", the documented working settings) and ``scripts/stream_mem_watch.py``;
wait until batch 0 is committed; send events at the scheduled rates (``ctm.stream.replayer.RateSchedule``),
recording ``(wall clock, messages sent)`` about once a second; then, with ``--tail-to``, send the remaining
events before that time as fast as possible, wait until the stream has read everything, send the end tick
(``--tail-to`` + 1 s; the stream's horizon is ``--tail-to``) and wait until its batch is committed; stop the
stream with SIGTERM (it finishes the running batch) and write ``<out>/<name>_run.json`` (steps, timeline,
clock offsets, sizes) and ``<out>/<name>_batches.json`` (the batch_metrics rows).
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.state.timeutil import to_epoch  # noqa: E402
from ctm.stream.config import EVENTS_DIR, WINDOW_START, kafka_bootstrap, pg_dsn, repo_path  # noqa: E402

OUT = REPO / "data/processed/stream/exp5"
DISK = Path(os.getenv("CTM_DISK_PATH") or REPO)  # free space logged for the volume holding this path


def docker_vhdx() -> str | None:
    """Docker Desktop's virtual disk file on Windows (size logged only): $CTM_DOCKER_VHDX, else the data folder
    in Docker Desktop's settings (CustomWslDistroDir), else its default folder. None elsewhere."""
    if os.getenv("CTM_DOCKER_VHDX"):
        return os.environ["CTM_DOCKER_VHDX"]
    if sys.platform != "win32":
        return None
    base = Path(os.getenv("LOCALAPPDATA", "")) / "Docker" / "wsl"
    try:
        cfg = json.loads((Path(os.environ["APPDATA"]) / "Docker" / "settings-store.json").read_text(encoding="utf-8"))
        base = Path(cfg.get("CustomWslDistroDir") or base)
    except (KeyError, OSError, ValueError):
        pass
    return str(base / "disk" / "docker_data.vhdx")


VHDX = docker_vhdx()
ENV = {"SPARK_DRIVER_MEMORY": "4g", "MALLOC_ARENA_MAX": "2", "CTM_MIN_BATCHES_TO_RETAIN": "3",
       "CTM_MIN_DELTAS_FOR_SNAPSHOT": "5", "CTM_PARQUET_READER_BATCH": "256"}
COMMON = ["--master", "local[16]", "--shuffle-partitions", "48", "--rules", "full_a_conv3", "--judge-rows", "latest"]


def log(msg: str) -> None:
    print(f"[exp5 {datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def check_names(name: str | None = None, schema: str | None = None, topic: str | None = None) -> None:
    if name is not None and not name.startswith("exp5"):
        raise SystemExit(f"run name {name!r} must start with 'exp5'")
    if schema is not None and not schema.startswith("exp5"):
        raise SystemExit(f"schema {schema!r} must start with 'exp5'")
    if topic is not None and not topic.startswith("patient-events-exp5"):
        raise SystemExit(f"topic {topic!r} must start with 'patient-events-exp5'")


def compose_run(container: str, args: list[str]) -> list[str]:
    cmd = ["docker", "compose", "run", "--rm", "--name", container]
    for k, v in ENV.items():
        cmd += ["-e", f"{k}={v}"]
    return cmd + ["spark", "python3", "jobs/08_stream_match.py", *args]


def mem_watch(container: str, schema: str, out: Path, interval: float) -> subprocess.Popen:
    cmd = [sys.executable, str(REPO / "scripts/stream_mem_watch.py"), "--container", container, "--schema", schema,
           "--out", str(out), "--interval", str(interval), "--stop", "--min-avail-gib", "1.0", "--min-avail-s", "30",
           "--min-disk-gb", "102", "--max-hours", "4", "--disk-path", str(DISK)] + (["--vhdx", VHDX] if VHDX else [])
    f = open(out.with_suffix(".console.log"), "a", encoding="utf-8")
    return subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, cwd=REPO)


def clock_offset_ms(n: int = 5) -> dict:
    """Docker VM clock - host clock (ms), from ``date`` in the postgres container bracketed by host time."""
    vals = []
    for _ in range(n):
        t0 = time.time()
        r = subprocess.run(["docker", "exec", "ctm-postgres", "date", "+%s.%N"], capture_output=True, text=True)
        t1 = time.time()
        try:
            vm = float(r.stdout.strip())
        except ValueError:
            continue
        vals.append(((vm - (t0 + t1) / 2) * 1000, (t1 - t0) * 500))
    if not vals:
        return {"offset_ms": None}
    best = min(vals, key=lambda v: v[1])  # the tightest bracket
    return {"offset_ms": round(best[0], 1), "uncertainty_ms": round(best[1], 1), "samples": len(vals)}


def scratch_sizes(name: str) -> dict:
    """du of the run's folder parts in the scratch volume (bytes)."""
    sh = (f"cd /scratch/ctm_stream/{name} 2>/dev/null && du -sb checkpoint init 2>/dev/null; "
          f"du -sb /scratch/ctm_stream/{name}/checkpoint/state 2>/dev/null")
    r = subprocess.run(["docker", "run", "--rm", "-v", "ctm_spark-scratch:/scratch", "alpine", "sh", "-c", sh],
                       capture_output=True, text=True)
    out = {}
    for ln in r.stdout.splitlines():
        f = ln.split()
        if len(f) == 2:
            out[f[1].replace(f"/scratch/ctm_stream/{name}/", "")] = int(f[0])
    return out


def host_avail_mib() -> int | None:
    """Available physical memory of the Windows host (MiB); None on other systems."""
    if sys.platform != "win32":
        return None
    try:
        import ctypes

        class MS(ctypes.Structure):
            _fields_ = [("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong),
                        ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                        ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                        ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
                        ("ullAvailExtendedVirtual", ctypes.c_ulonglong)]

        m = MS()
        m.dwLength = ctypes.sizeof(MS)
        ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m))
        return int(m.ullAvailPhys / 2 ** 20)
    except Exception:  # noqa: BLE001 (not Windows)
        return None


class HostMem:
    """Samples the host's available memory every ``interval`` seconds in a background thread."""

    def __init__(self, interval: float = 15):
        import threading

        if sys.platform != "win32":
            log("host memory sampling needs Windows (GlobalMemoryStatusEx); samples are recorded as null")
        self.samples: list[tuple[float, int | None]] = []
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._loop, args=(interval,), daemon=True)
        self._t.start()

    def _loop(self, interval):
        while not self._stop.is_set():
            self.samples.append((round(time.time(), 1), host_avail_mib()))
            self._stop.wait(interval)

    def stop(self) -> list:
        self._stop.set()
        self._t.join(timeout=5)
        return self.samples


def disk_state() -> dict:
    d = shutil.disk_usage(DISK)
    try:
        vh = Path(VHDX).stat().st_size if VHDX else None
    except OSError:
        vh = None
    return {"d_free_gib": round(d.free / 2 ** 30, 2), "vhdx_gib": round(vh / 2 ** 30, 2) if vh else None}


def schema_bytes(schema: str) -> int | None:
    import psycopg

    with psycopg.connect(pg_dsn()) as c:
        r = c.execute("SELECT coalesce(sum(pg_total_relation_size(c.oid)), 0) FROM pg_class c JOIN pg_namespace n "
                      "ON n.oid = c.relnamespace WHERE n.nspname = %s AND c.relkind IN ('r', 'm')",
                      (schema,)).fetchone()
    return int(r[0]) if r else None


def batches(schema: str) -> list[dict]:
    import psycopg
    from psycopg.rows import dict_row

    with psycopg.connect(pg_dsn(), row_factory=dict_row) as c:
        if c.execute("SELECT to_regclass(%s)", (f"{schema}.batch_metrics",)).fetchone()["to_regclass"] is None:
            return []
        rows = c.execute(
            f"SELECT batch_id, extract(epoch from started_at) AS start_t, extract(epoch from committed_at) AS commit_t, "
            f"input_rows, events_applied, keys, status_changes, pair_rows, judge_requests, timers_fired, late_bursts, "
            f"duplicates, state_rows, rows_dropped_by_watermark, sim_ts_max::text, watermark::text, collect_ms, "
            f"sink_ms, batch_ms, python_step_ms, latency_p50_ms, latency_p95_ms, latency_max_ms, latency_hist, "
            f"progress FROM {schema}.batch_metrics WHERE batch_id >= 0 ORDER BY batch_id").fetchall()
    for r in rows:
        for k in ("start_t", "commit_t"):
            r[k] = float(r[k]) if r[k] is not None else None
    return rows


def wait_batch(schema: str, pred, timeout_s: float, what: str, container: str | None = None) -> bool:
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        try:
            if pred(batches(schema)):
                return True
        except Exception as e:  # noqa: BLE001 (schema may not exist yet)
            log(f"waiting for {what}: {type(e).__name__}")
        if container and time.time() - t0 > 90 and not running(container):  # docker compose run needs a moment
            log(f"container {container} is gone while waiting for {what}")
            return False
        time.sleep(3)
    log(f"timed out waiting for {what}")
    return False


def running(container: str) -> bool:
    r = subprocess.run(["docker", "ps", "-q", "-f", f"name=^{container}$"], capture_output=True, text=True)
    return bool(r.stdout.strip())


def stop_container(container: str, timeout_s: float = 900) -> None:
    if not running(container):
        return
    subprocess.run(["docker", "kill", "--signal", "TERM", container], capture_output=True)
    t0 = time.time()
    while running(container) and time.time() - t0 < timeout_s:
        time.sleep(2)
    if running(container):
        log(f"{container} did not stop after SIGTERM; docker stop")
        subprocess.run(["docker", "stop", "-t", "60", container], capture_output=True)


# ---------------------------------------------------------------------------------------------- commands
def cmd_init(a) -> int:
    check_names(a.name, a.schema)
    OUT.mkdir(parents=True, exist_ok=True)
    container = "ctm-exp5-init"
    args = ["init-state", "--name", a.name, "--schema", a.schema, *COMMON, "--sample", str(a.sample),
            "--async-judge", "--no-facts-view", "--reset-db", "--events", a.events, "--patients", a.patients]
    if a.patients_file:
        args += ["--patients-file", a.patients_file]
    if a.no_initial_rows:
        args.append("--no-initial-rows")
    rec = {"name": a.name, "schema": a.schema, "args": args, "env": ENV, "disk_before": disk_state(),
           "started": time.time()}
    watch = mem_watch(container, a.schema, OUT / f"{a.name}_init_mem.jsonl", 10)
    host = HostMem(10)
    with open(OUT / f"{a.name}_init_console.log", "w", encoding="utf-8") as f:
        rc = subprocess.run(compose_run(container, args), stdout=f, stderr=subprocess.STDOUT, cwd=REPO).returncode
    watch.wait(timeout=120)
    rec.update(host_avail_mib=host.stop(), returncode=rc, wall_s=round(time.time() - rec["started"], 1), disk_after=disk_state(),
               scratch=scratch_sizes(a.name), schema_bytes=schema_bytes(a.schema))
    (OUT / f"{a.name}_init.json").write_text(json.dumps(rec, indent=1), encoding="utf-8")
    log(f"init {a.name}: rc {rc}, {rec['wall_s']} s, {rec['scratch']}, {rec['disk_after']}")
    return rc


def cmd_run(a) -> int:
    from confluent_kafka import Producer

    from ctm.stream.messages import encode_tick
    from ctm.stream.replayer import RateSchedule, Replayer, ReplayPlan
    from ctm.stream.topics import end_offsets, ensure_topics

    check_names(a.name, a.schema, a.topic)
    OUT.mkdir(parents=True, exist_ok=True)
    bs = kafka_bootstrap()
    container = f"ctm-{a.name.replace('_', '-')}"
    if a.reset_schema:
        import psycopg

        from ctm.store.apply import apply

        with psycopg.connect(pg_dsn()) as conn:
            apply(conn, a.schema, reset=True)
    ensure_topics(bs, recreate=True, names=[a.topic], partitions={a.topic: a.partitions}, log=log)
    sched = RateSchedule.parse(a.schedule)
    ids = None
    if a.patients_file:
        ids = [ln.strip() for ln in Path(repo_path(a.patients_file)).read_text().splitlines() if ln.strip()]
    plan = ReplayPlan(repo_path(a.events), "replay", ids, a.t_from, a.tail_to)
    prod = Producer({"bootstrap.servers": bs, "enable.idempotence": True, "acks": "all", "linger.ms": a.linger_ms,
                     "batch.size": 1_000_000, "compression.type": "lz4", "queue.buffering.max.messages": 1_000_000,
                     "queue.buffering.max.kbytes": 1_048_576, "partitioner": "murmur2_random"})
    warm = to_epoch(a.t_from or WINDOW_START) - 1
    for p in range(a.partitions):
        prod.produce(a.topic, value=encode_tick(warm), partition=p)
    prod.flush()
    base = sum(end_offsets(bs, a.topic).values())
    rec: dict = {"name": a.name, "schema": a.schema, "topic": a.topic, "partitions": a.partitions,
                 "schedule": sched.steps, "max_offsets": a.max_offsets, "tail_to": a.tail_to, "t_from": a.t_from,
                 "events": a.events, "patients_file": a.patients_file, "init_from": a.init_from, "env": ENV,
                 "linger_ms": a.linger_ms, "base_offsets": base, "disk_before": disk_state(),
                 "clock_before": clock_offset_ms(), "started": time.time()}
    args = ["run", "--name", a.name, "--schema", a.schema, *COMMON, "--topic", a.topic,
            "--max-offsets", str(a.max_offsets), "--sink", "parallel", "--trigger", "0 seconds"]
    if a.init_from:
        args += ["--init-from", a.init_from]
    if a.tail_to:
        args += ["--horizon", datetime.fromtimestamp(to_epoch(a.tail_to), tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ")]
    rec["stream_args"] = args
    console = open(OUT / f"{a.name}_stream_console.log", "w", encoding="utf-8")
    subprocess.Popen(compose_run(container, args), stdout=console, stderr=subprocess.STDOUT, cwd=REPO)
    watch = mem_watch(container, a.schema, OUT / f"{a.name}_mem.jsonl", a.mem_interval)
    host = HostMem(a.mem_interval)
    status = "ok"
    try:
        if not wait_batch(a.schema, lambda bb: any(b["commit_t"] for b in bb), a.warm_timeout_s, "batch 0",
                          container):
            status = "warm-up failed"
            raise RuntimeError(status)
        rec["warm_committed"] = time.time()
        log(f"batch 0 committed (initial state loaded) after {rec['warm_committed'] - rec['started']:.0f} s")
        timeline: list[tuple[float, int]] = []
        off = time.time() - time.monotonic()
        stop_file = OUT / f"{a.name}.stop"  # create this file to end the schedule early
        rp = Replayer(prod, a.topic, a.partitions, plan, pacer=StoppablePacer(sched, stop_file, container),
                      final_tick=False, log=log, state_path=str(OUT / f"{a.name}_replayer.json"),
                      on_progress=lambda t, n: timeline.append((round(t + off, 3), n)))
        if Path(rp.state_path).exists():
            Path(rp.state_path).unlink()
        t_start = time.time()
        timeline.append((t_start, 0))
        pos = rp.run(resume=False)
        rec["schedule_start"] = t_start
        rec["schedule_end"] = time.time()
        rec["steps"] = [{**b, "start_t": t_start + b["start_s"], "end_t": t_start + b["end_s"]}
                        for b in sched.boundaries()]
        rec["timeline"] = timeline
        rec["sent_scheduled"] = rp.stats.get("messages")
        rec["sim_reached"] = pos.last_ts
        if rp.pacer.stopped:
            status = f"stopped early ({rp.pacer.stopped})"
        elif a.tail_to:
            log(f"tail: the rest of the events before {a.tail_to}, as fast as possible")
            tail = Replayer(prod, a.topic, a.partitions, plan, final_tick=False, log=log, state_path=rp.state_path)
            tpos = tail.run(resume=True)
            rec["tail_sent"] = tail.stats.get("messages")
            rec["tail_done"] = time.time()
            total = base + tpos.sent
            rec["topic_events"] = tpos.sent
            ok = wait_batch(a.schema, lambda bb: bb and bb[-1]["progress"] is not None and
                            (_end(bb[-1]) or 0) >= total, a.catchup_timeout_s, "catch-up", container)
            if ok:
                end_tick = to_epoch(a.tail_to) + 1
                for p in range(a.partitions):
                    prod.produce(a.topic, value=encode_tick(end_tick), partition=p)
                prod.flush()
                rec["end_tick_sent"] = time.time()
                ok = wait_batch(a.schema, lambda bb: any(_wm(b) is not None and _wm(b) >= end_tick for b in bb),
                                a.catchup_timeout_s, "end tick", container)
                rec["end_tick_committed"] = time.time() if ok else None
            if not ok:
                status = "tail incomplete"
        time.sleep(a.settle_s)
    except Exception as e:  # noqa: BLE001
        log(f"run error: {e!r}")
        if status == "ok":
            status = f"error: {e!r}"
    finally:
        stop_container(container)
        console.close()
        try:
            watch.wait(timeout=120)
        except subprocess.TimeoutExpired:
            watch.kill()
    rec["host_avail_mib"] = host.stop()
    rec["status"] = status
    rec["finished"] = time.time()
    rec["clock_after"] = clock_offset_ms()
    rec["disk_after"] = disk_state()
    rec["scratch"] = scratch_sizes(a.name)
    rec["schema_bytes"] = schema_bytes(a.schema)
    bb = batches(a.schema)
    (OUT / f"{a.name}_batches.json").write_text(json.dumps(bb, default=str), encoding="utf-8")
    (OUT / f"{a.name}_run.json").write_text(json.dumps(rec, indent=1, default=str), encoding="utf-8")
    log(f"run {a.name}: {status}; {len(bb)} batches; scratch {rec['scratch']}; disk {rec['disk_after']}")
    return 0 if status == "ok" else 1


def _end(b: dict) -> int | None:
    from ctm.stream.exp5 import end_offset_total

    return end_offset_total(b.get("progress"))


def _wm(b: dict) -> int | None:
    """Watermark of a committed batch (epoch seconds)."""
    if not b.get("watermark") or not b.get("commit_t"):
        return None
    return int(datetime.fromisoformat(b["watermark"]).timestamp())


class StoppablePacer:
    """A RateSchedule that ends early when a stop file appears or the stream container is gone."""

    def __init__(self, sched, stop_file: Path, container: str):
        self.sched, self.stop_file, self.container = sched, stop_file, container
        self.stopped = None
        self._next_check = 0

    def due(self, n: int):
        if self.stopped:
            return None
        if time.monotonic() >= self._next_check:
            self._next_check = time.monotonic() + 5
            if self.stop_file.exists():
                self.stopped = "stop file"
            elif not running(self.container):
                self.stopped = "stream container gone"
            if self.stopped:
                log(f"schedule ended early: {self.stopped}")
                return None
        return self.sched.due(n)


def cmd_clean(a) -> int:
    check_names(a.name, a.schema, a.topic)
    if a.name:
        r = subprocess.run(["docker", "run", "--rm", "-v", "ctm_spark-scratch:/scratch", "alpine", "sh", "-c",
                            f"rm -rf /scratch/ctm_stream/{a.name} && echo removed"], capture_output=True, text=True)
        log(f"checkpoint folder {a.name}: {r.stdout.strip() or r.stderr.strip()}")
    if a.topic:
        from confluent_kafka.admin import AdminClient

        admin = AdminClient({"bootstrap.servers": kafka_bootstrap()})
        if a.topic in admin.list_topics(timeout=10).topics:
            for _, f in admin.delete_topics([a.topic], operation_timeout=30).items():
                f.result()
            log(f"topic {a.topic} deleted")
    if a.schema:
        import psycopg

        with psycopg.connect(pg_dsn()) as c:
            c.execute(f'DROP SCHEMA IF EXISTS "{a.schema}" CASCADE')
        log(f"schema {a.schema} dropped")
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    i = sub.add_parser("init")
    i.add_argument("--name", required=True)
    i.add_argument("--schema", required=True)
    i.add_argument("--sample", type=int, default=0)
    i.add_argument("--events", default=EVENTS_DIR)
    i.add_argument("--patients", default="data/processed/patients")
    i.add_argument("--patients-file", default=None)
    i.add_argument("--no-initial-rows", action="store_true")
    r = sub.add_parser("run")
    r.add_argument("--name", required=True)
    r.add_argument("--schema", required=True)
    r.add_argument("--topic", required=True)
    r.add_argument("--partitions", type=int, default=1)
    r.add_argument("--schedule", required=True, help="rate:seconds,rate:seconds,... (messages per second)")
    r.add_argument("--events", default=EVENTS_DIR)
    r.add_argument("--patients-file", default=None)
    r.add_argument("--init-from", default=None, help="use the initial state of this run name")
    r.add_argument("--reset-schema", action="store_true", help="drop and recreate the schema first (exp5 only)")
    r.add_argument("--t-from", default=None, help="first event time (default: window start)")
    r.add_argument("--tail-to", default=None, help="after the schedule: send the rest before this time, end tick")
    r.add_argument("--max-offsets", type=int, default=200_000)
    r.add_argument("--linger-ms", type=int, default=20)
    r.add_argument("--mem-interval", type=float, default=15)
    r.add_argument("--warm-timeout-s", type=float, default=1200)
    r.add_argument("--catchup-timeout-s", type=float, default=1800)
    r.add_argument("--settle-s", type=float, default=5)
    c = sub.add_parser("clean")
    c.add_argument("--name", default=None)
    c.add_argument("--schema", default=None)
    c.add_argument("--topic", default=None)
    a = ap.parse_args(argv)
    return {"init": cmd_init, "run": cmd_run, "clean": cmd_clean}[a.cmd](a)


if __name__ == "__main__":
    raise SystemExit(main())
