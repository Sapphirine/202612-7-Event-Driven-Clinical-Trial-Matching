"""Live demo: the whole pipeline running on 1,000 patients, with records sent from the web page.

    .venv\\Scripts\\python.exe scripts\\demo_live.py start            # -> http://127.0.0.1:8893/
    .venv\\Scripts\\python.exe scripts\\demo_live.py start --port 8896 --minutes 30
    .venv\\Scripts\\python.exe scripts\\demo_live.py status
    .venv\\Scripts\\python.exe scripts\\demo_live.py stop
    .venv\\Scripts\\python.exe scripts\\demo_live.py reset           # after stop: drop what start created

``start`` (re-runnable; each step is skipped when already done):

1. checks: Docker containers ``ctm-kafka`` / ``ctm-postgres`` up, no other Spark job running, the port free,
   at least 90 GiB free on the data drive;
2. topic ``patient-events-live`` (one partition, like ``patient-events``);
3. first start only: the starting state of the 1,000-patient sample on the ``full_a_conv3`` rules in schema
   ``stream_live`` (``jobs/08_stream_match.py init-state``, async judging, no fact views, latest requests only);
4. the stream (container ``ctm-stream-live``, one Spark job, ``SPARK_DRIVER_MEMORY=4g``, ``local[8]``, 48
   state partitions, at most 50,000 messages per batch, a new batch as soon as the last one is done);
5. first start only: once batch 0 is committed, a tick one second before the replay window;
6. the paced producer (``produce``, below): the replay of the sample at ``--rate`` events per second
   (default 200) for ``--minutes`` (default 60; the whole ten years take about 66 minutes);
7. the stub judge (``scripts/demo_live_judge.py --mode stub``; ``--judge off`` leaves it out);
8. the web service on schema ``stream_live`` with the demo controls on, waits until the scenarios are
   computed, and prints the address.

Names are fixed (schema ``stream_live``, topic ``patient-events-live``, run and checkpoint ``live``); other
values are refused. ``stop`` ends every process the script started (stop files first, then the process
trees it recorded) and stops the stream after its running batch; it then checks that nothing is left.
``reset`` (only after ``stop``) drops schema ``stream_live``, deletes topic ``patient-events-live``, removes the
run folder ``live`` (initial state and checkpoint) and the runtime files; measurement records under
``data/processed/demo_live/measurements/`` stay.

``check`` (rehearsal measurement, with everything started): sends every scenario through the API, follows each
record's trace, samples memory, batch time and lag, and writes the numbers to
``data/processed/demo_live/measurements/``.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

SCHEMA = "stream_live"
TOPIC = "patient-events-live"
RUN = "live"
CONTAINER = "ctm-stream-live"
RULES = "full_a_conv3"
DEMO_DIR = REPO / "data" / "processed" / "demo_live"
STATE = DEMO_DIR / "state.json"
LOGS = DEMO_DIR / "logs"
MEASURE = DEMO_DIR / "measurements"
POSITION = DEMO_DIR / "producer_position.json"
MIN_FREE_GIB = 90
PY = str(REPO / ".venv" / "Scripts" / "python.exe") if os.name == "nt" else sys.executable
CAPPED = [PY, str(REPO / "scripts" / "run_capped.py")]
# Windows: a detached process (no console, own process group, outside the caller's job object)
DETACHED = 0x00000200 | 0x08000000 | 0x01000000 if os.name == "nt" else 0


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def log(msg: str) -> None:
    print(f"[demo_live] {msg}", flush=True)


# ------------------------------------------------------------------ state file


def load_state() -> dict:
    try:
        return json.loads(STATE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


def save_state(st: dict) -> None:
    DEMO_DIR.mkdir(parents=True, exist_ok=True)
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(st, indent=1), encoding="utf-8")
    os.replace(tmp, STATE)


# ------------------------------------------------------------------ helpers


def run(cmd: list[str], timeout: float | None = None, check: bool = False) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=check, cwd=REPO)


def disk_free_gib() -> float:
    return shutil.disk_usage(REPO).free / 2 ** 30


def container_running(name: str) -> bool:
    r = run(["docker", "ps", "--filter", f"name=^/{name}$", "--format", "{{.Names}}"], timeout=30)
    return name in r.stdout.split()


def spark_containers() -> list[str]:
    """Running containers of the compose service ``spark`` (any Spark job)."""
    r = run(["docker", "ps", "--filter", "label=com.docker.compose.service=spark", "--format", "{{.Names}}"],
            timeout=30)
    return [x for x in r.stdout.split() if x]


def port_free(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) != 0


def pid_cmdline(pid: int) -> str | None:
    """The command line of a running process, or None if it is not running."""
    if os.name != "nt":
        try:
            return Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode()
        except OSError:
            return None
    r = run(["powershell", "-NoProfile", "-Command",
             f"(Get-CimInstance Win32_Process -Filter 'ProcessId={int(pid)}').CommandLine"], timeout=30)
    out = r.stdout.strip()
    return out or None


def ours(pid: int | None, marker: str) -> bool:
    if not pid:
        return False
    cl = pid_cmdline(pid)
    return bool(cl) and marker in cl


def kill_tree(pid: int) -> None:
    if os.name == "nt":
        run(["taskkill", "/PID", str(int(pid)), "/T", "/F"], timeout=30)
    else:  # pragma: no cover
        try:
            os.killpg(os.getpgid(pid), 9)
        except OSError:
            pass


def spawn(name: str, cmd: list[str]) -> int:
    LOGS.mkdir(parents=True, exist_ok=True)
    out = open(LOGS / f"{name}.log", "ab")
    out.write(f"\n==== {now_iso()} {' '.join(cmd)}\n".encode())
    out.flush()
    kw = {"stdout": out, "stderr": subprocess.STDOUT, "stdin": subprocess.DEVNULL, "cwd": REPO}
    try:
        p = subprocess.Popen(cmd, creationflags=DETACHED, **kw)
    except OSError:  # no permission to leave the caller's job object: start without that flag
        p = subprocess.Popen(cmd, creationflags=DETACHED & ~0x01000000, **kw)
    return p.pid


def pg():
    import psycopg

    from ctm.api.settings import load_env
    from ctm.stream.config import pg_dsn

    load_env()
    return psycopg.connect(pg_dsn(), autocommit=True)


def schema_exists() -> bool:
    with pg() as c:
        return c.execute("SELECT to_regnamespace(%s) IS NOT NULL", (SCHEMA,)).fetchone()[0]


def last_batch() -> tuple | None:
    with pg() as c:
        if c.execute("SELECT to_regclass(%s)", (f"{SCHEMA}.batch_metrics",)).fetchone()[0] is None:
            return None
        # batch -1 holds the starting state's rows (init-state); the stream's own batches start at 0
        return c.execute(f"SELECT batch_id, committed_at FROM {SCHEMA}.batch_metrics WHERE committed_at IS NOT NULL "
                         f"AND batch_id >= 0 ORDER BY batch_id DESC LIMIT 1").fetchone()


def http_json(url: str, method: str = "GET", body: dict | None = None, timeout: float = 30.0):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode() or "null")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read().decode() or "null")
        except json.JSONDecodeError:
            return e.code, None
    except (urllib.error.URLError, TimeoutError, ConnectionError):
        return None, None


def compose_spark(args: list[str], name: str | None = None) -> list[str]:
    cmd = ["docker", "compose", "run", "--rm", "--no-deps", "-T"]
    if name:
        cmd += ["--name", name]
    return cmd + ["-e", "SPARK_DRIVER_MEMORY=4g", "spark", "python3", "jobs/08_stream_match.py"] + args


COMMON = ["--name", RUN, "--schema", SCHEMA, "--master", "local[8]", "--shuffle-partitions", "48", "--rules", RULES,
          "--judge-rows", "latest"]


def check_names(a) -> None:
    for opt, want in (("schema", SCHEMA), ("topic", TOPIC), ("name", RUN)):
        got = getattr(a, opt, None)
        if got is not None and got != want:
            raise SystemExit(f"[demo_live] refused: --{opt} must be {want!r} (got {got!r}); the names are fixed")


# ------------------------------------------------------------------ start


def cmd_start(a) -> int:
    check_names(a)
    st = load_state()
    free = disk_free_gib()
    if free < MIN_FREE_GIB:
        log(f"refused: {free:.1f} GiB free on the data drive (needs {MIN_FREE_GIB})")
        return 2
    for c in ("ctm-kafka", "ctm-postgres"):
        if not container_running(c):
            log(f"refused: container {c} is not running (docker compose up -d kafka postgres)")
            return 2
    others = [c for c in spark_containers() if c != CONTAINER]
    if others:
        log(f"refused: another Spark job is running ({', '.join(others)}); one at a time")
        return 2
    api_up = ours(st.get("pids", {}).get("api"), "12_serve.py")
    if not api_up and not port_free(a.port):
        log(f"refused: port {a.port} is in use by another program; use --port")
        return 2
    st.setdefault("pids", {})
    st.update(port=a.port if not api_up else st.get("port", a.port), schema=SCHEMA, topic=TOPIC, run=RUN,
              container=CONTAINER)
    st.setdefault("created", {})
    st.setdefault("disk_free_gib_at_first_start", round(free, 1))
    save_state(st)

    # 2. topic
    from ctm.stream.config import kafka_bootstrap
    from ctm.stream.topics import ensure_topics

    parts = ensure_topics(kafka_bootstrap(), names=[TOPIC], log=lambda m: log(m))
    st["created"]["topic"] = TOPIC
    log(f"topic {TOPIC}: {parts.get(TOPIC)} partition(s)")
    save_state(st)

    # 3. starting state (first start only)
    if not st.get("init_done"):
        if schema_exists() and not a.adopt_schema:
            log(f"refused: schema {SCHEMA} exists but was not made by this script's last start; "
                f"run 'reset' first (or --adopt-schema if it was)")
            return 2
        st["created"]["schema"] = SCHEMA
        st["created"]["run_folder"] = RUN
        save_state(st)
        log("building the starting state of 1,000 patients (init-state, about 40 s plus Spark start-up)")
        t0 = time.time()
        r = subprocess.run(compose_spark(["init-state"] + COMMON + ["--async-judge", "--no-facts-view",
                                                                     "--sample", "1000"]), cwd=REPO)
        if r.returncode != 0:
            log(f"init-state failed (exit {r.returncode})")
            return 1
        st["init_done"] = True
        st["init_s"] = round(time.time() - t0, 1)
        save_state(st)
        log(f"starting state built in {st['init_s']} s")

    # 4. the stream
    if not container_running(CONTAINER):
        cmd = compose_spark(["run"] + COMMON + ["--topic", TOPIC, "--max-offsets", "50000", "--trigger", "0 seconds"],
                            name=CONTAINER)
        st["pids"]["stream_cli"] = spawn("stream", cmd)
        st["stream_started_at"] = now_iso()
        save_state(st)
        log(f"stream starting (container {CONTAINER})")
    else:
        log(f"stream already running ({CONTAINER})")

    # 5. batch 0, then the tick (first start only)
    if not st.get("ticked"):
        t0 = time.time()
        while last_batch() is None:
            if time.time() - t0 > 900:
                log("batch 0 was not committed within 15 minutes; see data/processed/demo_live/logs/stream.log")
                return 1
            if not container_running(CONTAINER) and time.time() - t0 > 120:
                log("the stream container is not running; see data/processed/demo_live/logs/stream.log")
                return 1
            time.sleep(3)
        log(f"batch 0 committed after {time.time() - t0:.0f} s")
        from confluent_kafka import Producer

        from ctm.state import to_epoch
        from ctm.stream.messages import encode_tick

        p = Producer({"bootstrap.servers": kafka_bootstrap()})
        p.produce(TOPIC, value=encode_tick(to_epoch("2016-10-31T23:59:59Z")), partition=0)
        p.flush(10)
        st["ticked"] = True
        save_state(st)

    # 6. producer
    from ctm.stream.demo_inject import SpoolPaths, producer_alive

    paths = SpoolPaths(DEMO_DIR)
    if ours(st["pids"].get("producer"), "demo_live.py") and producer_alive(paths, 15):
        log("producer already running")
    else:
        paths.stop_file.unlink(missing_ok=True)
        st["pids"]["producer"] = spawn("producer", CAPPED + ["--max-gb", "2", "--", PY, str(REPO / "scripts" / "demo_live.py"),
                                                             "produce", "--rate", str(a.rate), "--minutes", str(a.minutes)])
        save_state(st)
        t0 = time.time()
        while not producer_alive(paths, 15) and time.time() - t0 < 120:
            time.sleep(1)
        log(f"producer {'running' if producer_alive(paths, 15) else 'NOT running (see logs/producer.log)'} "
            f"({a.rate} events/s for up to {a.minutes} min)")

    # 7. stub judge
    if a.judge == "stub":
        if ours(st["pids"].get("judge"), "demo_live_judge.py"):
            log("stub judge already running")
        else:
            (DEMO_DIR / "judge.stop").unlink(missing_ok=True)
            st["pids"]["judge"] = spawn("judge", CAPPED + ["--max-gb", "2", "--", PY,
                                                           str(REPO / "scripts" / "demo_live_judge.py"), "--mode", "stub",
                                                           # stub calls cost nothing: keep answering for the whole run
                                                           "--max-requests", "100000"])
            save_state(st)
            log("stub judge started (no model calls)")

    # 8. web service
    port = st["port"]
    if api_up:
        log("web service already running")
    else:
        st["pids"]["api"] = spawn("api", CAPPED + ["--max-gb", "6", "--", PY, str(REPO / "jobs" / "12_serve.py"),
                                                   "--schema", SCHEMA, "--events-schema", "web_dev", "--rules", RULES,
                                                   "--topic", TOPIC, "--demo-controls", "--port", str(port)])
        save_state(st)
    base = f"http://127.0.0.1:{port}"
    t0 = time.time()
    while http_json(base + "/api/health", timeout=5)[0] != 200:
        if time.time() - t0 > 180:
            log("the web service did not answer within 3 minutes; see data/processed/demo_live/logs/api.log")
            return 1
        time.sleep(2)
    log("web service up; computing the scenarios")
    t0 = time.time()
    while True:
        code, body = http_json(base + "/api/demo/scenarios", timeout=30)
        if code == 200:
            log(f"{len(body)} scenarios ready after {time.time() - t0:.0f} s")
            for s in body:
                log(f"  {s['id']}: {s['title']}")
            break
        if body and body.get("status") == "failed":
            log(f"scenario search failed: {body.get('error')}")
            break
        if time.time() - t0 > 600:
            log("scenarios not ready within 10 minutes")
            break
        time.sleep(3)
    st["started_at"] = now_iso()
    save_state(st)
    log(f"ready: {base}/   (pipeline: {base}/api/pipeline)")
    return 0


# ------------------------------------------------------------------ produce (the paced producer process)


def cmd_produce(a) -> int:
    from confluent_kafka import Producer

    from ctm.replay.source import load_patients, sample_patients
    from ctm.stream.config import EVENTS_DIR, PATIENTS_DIR, kafka_bootstrap, repo_path
    from ctm.stream.demo_inject import Injector, SpoolPaths
    from ctm.stream.replayer import RateSchedule, Replayer, ReplayPlan

    paths = SpoolPaths(DEMO_DIR)
    ids = [p["patient_id"] for p in sample_patients(load_patients(repo_path(PATIENTS_DIR)), 1000, 6893)]
    bs = kafka_bootstrap()
    prod = Producer({"bootstrap.servers": bs, "enable.idempotence": True, "acks": "all", "linger.ms": 20,
                     "compression.type": "lz4", "partitioner": "murmur2_random"})
    inj = Injector(prod, TOPIC, paths, log=lambda m: print(m, flush=True))
    rp = Replayer(prod, TOPIC, 1, ReplayPlan(repo_path(EVENTS_DIR), "replay", ids),
                  pacer=RateSchedule([(float(a.rate), float(a.minutes) * 60)]), state_path=str(POSITION),
                  flush_every=2000, on_second=inj.on_second, should_stop=inj.should_stop,
                  log=lambda m: print(m, flush=True))
    pos = rp.load_position()
    inj.last_ts = pos.last_ts
    inj.heartbeat()
    print(f"[produce] {a.rate} events/s for {a.minutes} min, from position {pos.to_dict()}", flush=True)
    try:
        pos = rp.run(resume=True)
    finally:
        inj.heartbeat(stopped=True, sent=pos.sent if pos else None)
    print(f"[produce] stopped: {rp.stats}; simulated time {inj.last_ts}", flush=True)
    return 0


# ------------------------------------------------------------------ status / stop / reset


def cmd_status(a) -> int:
    st = load_state()
    if not st:
        log("nothing started")
        return 0
    from ctm.stream.demo_inject import SpoolPaths, read_heartbeat

    procs = {k: ours(v, {"api": "12_serve.py", "judge": "demo_live_judge.py", "producer": "demo_live.py",
                         "stream_cli": "08_stream_match.py"}.get(k, "")) for k, v in st.get("pids", {}).items()}
    out = {"processes": procs, "stream_container": container_running(CONTAINER), "port": st.get("port"),
           "init_done": st.get("init_done"), "producer": read_heartbeat(SpoolPaths(DEMO_DIR)),
           "disk_free_gib": round(disk_free_gib(), 1)}
    code, pipe = http_json(f"http://127.0.0.1:{st.get('port')}/api/pipeline", timeout=5)
    out["pipeline"] = pipe if code == 200 else None
    print(json.dumps(out, indent=1, default=str))
    return 0


def cmd_stop(a) -> int:
    st = load_state()
    pids = st.get("pids", {})
    from ctm.stream.demo_inject import SpoolPaths

    paths = SpoolPaths(DEMO_DIR)
    DEMO_DIR.mkdir(parents=True, exist_ok=True)
    paths.stop_file.write_text(now_iso(), encoding="utf-8")
    (DEMO_DIR / "judge.stop").write_text(now_iso(), encoding="utf-8")
    markers = {"producer": "demo_live.py", "judge": "demo_live_judge.py", "api": "12_serve.py",
               "stream_cli": "08_stream_match.py"}
    t0 = time.time()
    while time.time() - t0 < 20 and any(ours(pids.get(k), markers[k]) for k in ("producer", "judge")):
        time.sleep(1)
    for k in ("producer", "judge", "api"):
        if ours(pids.get(k), markers[k]):
            kill_tree(pids[k])
            log(f"stopped {k} (pid {pids[k]})")
    if container_running(CONTAINER):
        log(f"stopping the stream after its running batch ({CONTAINER})")
        run(["docker", "kill", "--signal", "TERM", CONTAINER], timeout=60)
        t0 = time.time()
        while container_running(CONTAINER) and time.time() - t0 < 180:
            time.sleep(2)
        if container_running(CONTAINER):
            log("the stream did not stop within 3 minutes; docker stop")
            run(["docker", "stop", "-t", "30", CONTAINER], timeout=120)
    if ours(pids.get("stream_cli"), markers["stream_cli"]):
        kill_tree(pids["stream_cli"])
    left = [k for k in markers if ours(pids.get(k), markers[k])]
    if container_running(CONTAINER):
        left.append(CONTAINER)
    st["stopped_at"] = now_iso()
    st["pids"] = {}
    save_state(st)
    if left:
        log(f"still running: {left}")
        return 1
    log(f"nothing left running (port {st.get('port')} {'free' if port_free(int(st.get('port') or 0)) else 'IN USE'})")
    return 0


def cmd_reset(a) -> int:
    st = load_state()
    if any(ours(v, m) for v, m in ((st.get("pids", {}).get("api"), "12_serve.py"),
                                    (st.get("pids", {}).get("producer"), "demo_live.py"))) \
            or container_running(CONTAINER):
        log("refused: still running; 'stop' first")
        return 2
    created = st.get("created", {})
    if created.get("schema") == SCHEMA:
        with pg() as c:
            size = c.execute("SELECT coalesce(sum(pg_total_relation_size(c.oid)), 0) FROM pg_class c JOIN "
                             "pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s", (SCHEMA,)).fetchone()[0]
            c.execute("DROP SCHEMA IF EXISTS stream_live CASCADE")
        log(f"dropped schema {SCHEMA} ({size / 2 ** 20:.0f} MiB)")
    if created.get("topic") == TOPIC:
        from confluent_kafka.admin import AdminClient

        from ctm.stream.config import kafka_bootstrap

        admin = AdminClient({"bootstrap.servers": kafka_bootstrap()})
        if TOPIC in admin.list_topics(timeout=10).topics:
            for f in admin.delete_topics([TOPIC], operation_timeout=30).values():
                f.result()
            log(f"deleted topic {TOPIC}")
    if created.get("run_folder") == RUN:
        r = subprocess.run(["docker", "compose", "run", "--rm", "--no-deps", "spark", "python3",
                            "jobs/08_stream_match.py", "clean", "--name", RUN], cwd=REPO)
        log(f"removed the run folder {RUN} (initial state, checkpoint): exit {r.returncode}")
    for p in [STATE, POSITION, DEMO_DIR / "producer_heartbeat.json", DEMO_DIR / "producer.stop", DEMO_DIR / "judge.stop",
              DEMO_DIR / "judge_status.json", DEMO_DIR / "injections.jsonl", DEMO_DIR / "scenarios.json",
              DEMO_DIR / "asked_stub.jsonl", DEMO_DIR / "asked_live.jsonl"]:
        p.unlink(missing_ok=True)
    shutil.rmtree(DEMO_DIR / "inject", ignore_errors=True)
    shutil.rmtree(LOGS, ignore_errors=True)
    log("runtime files removed; measurements kept")
    return 0


# ------------------------------------------------------------------ check (rehearsal measurement)


def _docker_mem() -> dict:
    out = {}
    r = run(["docker", "stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}}", CONTAINER, "ctm-postgres",
             "ctm-kafka"], timeout=60)
    for ln in r.stdout.splitlines():
        f = ln.split()
        if len(f) >= 2:
            out[f[0]] = f[1]
    r = run(["docker", "exec", CONTAINER, "sh", "-c", "free -m | awk '/^Mem:/{print $2, $3, $7}'"], timeout=60)
    f = r.stdout.split()
    if len(f) == 3:
        out["vm_total_mib"], out["vm_used_mib"], out["vm_available_mib"] = map(int, f)
    return out


def _mib(s: str | None) -> float | None:
    if not s:
        return None
    units = {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "kB": 1 / 1024, "MB": 1, "GB": 1024, "B": 1 / 2 ** 20}
    for u, k in units.items():
        if s.endswith(u):
            try:
                return round(float(s[: -len(u)]) * k, 1)
            except ValueError:
                return None
    return None


def cmd_check(a) -> int:
    st = load_state()
    base = f"http://127.0.0.1:{st.get('port', a.port)}"
    MEASURE.mkdir(parents=True, exist_ok=True)
    tag = datetime.now().strftime("%Y%m%d_%H%M%S")
    series_path = MEASURE / f"series_{tag}.jsonl"
    code, scs = http_json(base + "/api/demo/scenarios", timeout=30)
    if code != 200:
        log(f"no scenarios ({code}): {scs}")
        return 1
    log(f"{len(scs)} scenarios; measuring for {a.minutes} min")
    t_start = time.time()
    sent: list[dict] = []
    queue = list(scs)
    next_send = time.time() + 20
    series = []
    last_sample = 0.0
    while time.time() - t_start < a.minutes * 60:
        now = time.time()
        if now - last_sample >= a.sample_s:
            last_sample = now
            c, pipe = http_json(base + "/api/pipeline", timeout=10)
            mem = _docker_mem()
            row = {"t": round(now - t_start, 1), "at": now_iso(), "pipeline": pipe if c == 200 else None,
                   "spark_mib": _mib(mem.get(CONTAINER)), "postgres_mib": _mib(mem.get("ctm-postgres")),
                   "kafka_mib": _mib(mem.get("ctm-kafka")), "vm_available_mib": mem.get("vm_available_mib"),
                   "disk_free_gib": round(disk_free_gib(), 1)}
            series.append(row)
            with series_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(row, default=str) + "\n")
            if row["disk_free_gib"] < MIN_FREE_GIB:
                log("D: free under 90 GiB: stopping the measurement")
                break
        if queue and now >= next_send:
            sc = queue.pop(0)
            t0 = time.time()
            c, res = http_json(base + "/api/demo/events", "POST", {"scenario_id": sc["id"]}, timeout=30)
            ent = {"scenario": sc, "post_status": c, "post": res, "post_ms": round((time.time() - t0) * 1000)}
            sent.append(ent)
            log(f"sent {sc['id']}: {c} {res}")
            next_send = now + a.gap_s
        for ent in sent:
            if ent.get("done") or ent["post_status"] != 200:
                continue
            c, tr = http_json(base + f"/api/trace/{ent['post']['event_id']}", timeout=10)
            if c == 200:
                ent["trace"] = tr
                qs = tr.get("model_questions") or []
                committed = tr["timings"].get("produced_to_committed_ms") is not None
                qdone = all(q.get("applied_at") for q in qs)
                if committed and (qdone or time.time() - _ts(ent["post"]["produced_at"]) > a.question_wait_s):
                    ent["done"] = True
                    ent["trace_final_at"] = now_iso()
                    log(f"trace {ent['post']['event_id']}: committed after {tr['timings']['produced_to_committed_ms']} "
                        f"ms; consequence {tr['consequence'].get('happened')}; questions {len(qs)} "
                        f"(applied {sum(1 for q in qs if q.get('applied_at'))})")
        time.sleep(1)
    summary = summarize(sent, series, t_start)
    out = MEASURE / f"check_{tag}.json"
    out.write_text(json.dumps({"summary": summary, "events": sent}, indent=1, default=str), encoding="utf-8")
    log(f"written {out}")
    print(json.dumps(summary, indent=1, default=str))
    return 0


def _ts(iso: str) -> float:
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


def _pct(xs: list[float], q: float):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    return xs[min(len(xs) - 1, int(round(q * (len(xs) - 1))))]


def summarize(sent: list[dict], series: list[dict], t_start: float) -> dict:
    per = []
    for e in sent:
        tr = e.get("trace") or {}
        qs = tr.get("model_questions") or []
        per.append({"scenario": e["scenario"]["id"], "kind": e["scenario"].get("kind"),
                    "patient_id": e["scenario"]["patient_id"], "nct_id": e["scenario"]["nct_id"],
                    "post_status": e["post_status"], "post_ms": e["post_ms"],
                    "event_id": (e.get("post") or {}).get("event_id"), "offset": (e.get("post") or {}).get("offset"),
                    "produced_to_committed_ms": (tr.get("timings") or {}).get("produced_to_committed_ms"),
                    "consequence_happened": (tr.get("consequence") or {}).get("happened"),
                    "rules_total": tr.get("rules_total"), "rules_selected_by_index": tr.get("rules_selected_by_index"),
                    "rules_checked": tr.get("rules_checked"), "evaluations": tr.get("evaluations"),
                    "questions": len(qs), "questions_applied": sum(1 for q in qs if q.get("applied_at")),
                    "question_asked_to_applied_ms": (tr.get("timings") or {}).get("question_asked_to_answer_applied_ms"),
                    "question_raised_to_applied_ms": (tr.get("timings") or {}).get("question_raised_to_answer_applied_ms"),
                    "stages": [(s["name"], s["at"]) for s in tr.get("stages") or []]})
    pipes = [s["pipeline"] for s in series if s.get("pipeline")]
    batch_ms = [((p.get("stream") or {}).get("batch_ms")) for p in pipes]
    lag = [((p.get("kafka") or {}).get("lag")) for p in pipes]
    eps = [((p.get("stream") or {}).get("events_per_s")) for p in pipes]
    spark = [s.get("spark_mib") for s in series]
    vm = [s.get("vm_available_mib") for s in series]
    return {"wall_min": round((time.time() - t_start) / 60, 1), "samples": len(series), "events": per,
            "batch_ms": {"p50": _pct(batch_ms, .5), "p95": _pct(batch_ms, .95), "max": _pct(batch_ms, 1)},
            "kafka_lag": {"p50": _pct(lag, .5), "p95": _pct(lag, .95), "max": _pct(lag, 1)},
            "events_per_s": {"p50": _pct(eps, .5), "min": _pct(eps, 0)},
            "spark_container_mib": {"p50": _pct(spark, .5), "max": _pct(spark, 1)},
            "vm_available_mib": {"min": _pct(vm, 0), "p50": _pct(vm, .5)},
            "mode_live_share": round(sum(1 for p in pipes if p.get("mode") == "live") / max(1, len(pipes)), 3),
            "judge_last": (pipes[-1].get("judge") if pipes else None)}


# ------------------------------------------------------------------ main


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("start")
    p.add_argument("--port", type=int, default=8893)
    p.add_argument("--rate", type=int, default=200, help="events per second")
    p.add_argument("--minutes", type=float, default=60, help="wall minutes of replay (at least 20)")
    p.add_argument("--judge", choices=("stub", "off"), default="stub",
                   help="stub: start the stub judge (no model calls); live judging is started by hand "
                        "(scripts/demo_live_judge.py --mode live)")
    p.add_argument("--adopt-schema", action="store_true", help=argparse.SUPPRESS)
    for q in (p,):
        q.add_argument("--schema", default=None, help=f"fixed: {SCHEMA}")
        q.add_argument("--topic", default=None, help=f"fixed: {TOPIC}")
        q.add_argument("--name", default=None, help=f"fixed: {RUN}")
    sub.add_parser("status")
    sub.add_parser("stop")
    sub.add_parser("reset")
    p = sub.add_parser("produce", help="(started by 'start') the paced producer")
    p.add_argument("--rate", type=int, default=200)
    p.add_argument("--minutes", type=float, default=60)
    p = sub.add_parser("check", help="rehearsal measurement (everything started)")
    p.add_argument("--port", type=int, default=8893)
    p.add_argument("--minutes", type=float, default=16)
    p.add_argument("--gap-s", type=float, default=60, help="seconds between two scenarios")
    p.add_argument("--sample-s", type=float, default=10)
    p.add_argument("--question-wait-s", type=float, default=180)
    a = ap.parse_args(argv)
    if a.cmd == "start" and a.minutes < 20:
        ap.error("--minutes must be at least 20")
    return {"start": cmd_start, "status": cmd_status, "stop": cmd_stop, "reset": cmd_reset, "produce": cmd_produce,
            "check": cmd_check}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
