"""Live demo: the whole pipeline running on 1,000 patients, with records sent from the web page.

    .venv\\Scripts\\python.exe scripts\\demo_live.py preflight        # checks only; exit 1 if anything fails
    .venv\\Scripts\\python.exe scripts\\demo_live.py start            # -> http://127.0.0.1:8893/
    .venv\\Scripts\\python.exe scripts\\demo_live.py start --port 8896 --minutes 30
    .venv\\Scripts\\python.exe scripts\\demo_live.py judge --mode live --max-usd 0.50   # switch the worker
    .venv\\Scripts\\python.exe scripts\\demo_live.py start --profile full   # the settings of the rate tests
    .venv\\Scripts\\python.exe scripts\\demo_live.py status
    .venv\\Scripts\\python.exe scripts\\demo_live.py memory          # read-only: where the memory is (--json)
    .venv\\Scripts\\python.exe scripts\\demo_live.py stop
    .venv\\Scripts\\python.exe scripts\\demo_live.py reset           # after stop: drop what start created

``python scripts/demo_live.py ...`` with any other Python runs the same command with ``.venv``'s Python
(``scripts/bootstrap.py`` creates it); ``--no-venv`` or ``CTM_DEMO_NO_VENV=1`` uses the running Python as it is.

``start`` (re-runnable; each step is skipped when already done):

1. checks (``preflight``, also on its own): Docker reachable, ``ctm-kafka`` / ``ctm-postgres`` healthy, the
   Spark image, the rule set and processed data, ``web_dev.events``, no other Spark job running, memory in the
   Docker VM and on the host (the profile's need; Windows and Linux, skipped elsewhere), an existing checkpoint
   made with the profile's number of state partitions, the port free, at least 90 GiB free on the data drive;
2. topic ``patient-events-live`` (one partition, like ``patient-events``);
3. first start only: the starting state of the 1,000-patient sample on the ``full_a_conv3`` rules in schema
   ``stream_live`` (``jobs/08_stream_match.py init-state``, async judging, no fact views, latest requests only;
   always ``local[8]``, 4 GB driver);
4. the stream (container ``ctm-stream-live``, one Spark job, at most 50,000 messages per batch, a new batch as
   soon as the last one is done) with the settings of ``--profile``: ``light`` (default: ``local[4]``, 16 state
   partitions, 2 GB driver heap, RocksDB bound 512 MB) or ``full`` (``local[8]``, 48, 4 GB, 1024 MB: the rate
   tests); ``--cores``, ``--shuffle-partitions``, ``--driver-memory``, ``--rocksdb-mb`` change single values.
   The state partitions are fixed by the checkpoint: a different number needs ``reset`` first;
5. first start only: once batch 0 is committed, a tick one second before the replay window;
6. the paced producer (``produce``, below): the replay of the sample at ``--rate`` events per second
   (default 200) for ``--minutes`` (default 60; the whole ten years take about 66 minutes); while it runs it
   also appends one ``memory`` sample per minute to ``measurements/memory_<time>.jsonl``;
7. the judge worker (``scripts/demo_live_judge.py``): ``--judge stub`` (default, no model call), ``--judge live``
   (the real model; ``--max-usd`` required, at most 1.00, ``--max-requests`` default 240, ``--max-minutes``
   optional, ``--demo-reserve`` / ``--background-per-min`` default to the worker's 40 calls and 6 per minute;
   refused before anything starts if a cap is not allowed) or ``--judge off``;
8. the web service on schema ``stream_live`` with the demo controls on, waits until the scenarios are
   computed, and prints the address.

Names are fixed (schema ``stream_live``, topic ``patient-events-live``, run and checkpoint ``live``); other
values are refused. ``stop`` ends every process the script started (stop files first, then the process
trees it recorded) and stops the stream after its running batch; it then checks that nothing is left.
``reset`` (only after ``stop``) drops schema ``stream_live``, deletes topic ``patient-events-live``, removes the
run folder ``live`` (initial state and checkpoint) and the runtime files; measurement records under
``data/processed/demo_live/measurements/`` stay.

``memory`` (or ``status --memory``; read-only, starts nothing): the stream container's memory by process (the
JVM with its heap, RocksDB from Spark's state metric, the Python workers and their number), the totals of
``ctm-kafka`` and ``ctm-postgres``, the Docker VM's MemTotal / MemAvailable / Cached and the host's available
memory; ``--json`` for the raw numbers.

``check`` (rehearsal measurement, with everything started): sends every scenario through the API, follows each
record's trace, samples memory, batch time and lag, and writes the numbers to
``data/processed/demo_live/measurements/``.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import NamedTuple

# --- run under the repository's .venv -------------------------------------------------------------------------
# ``python scripts/demo_live.py ...`` with any Python (a bare system Python included) behaves as if it had been
# run with ``.venv``'s Python: the same command line is run again with that interpreter. ``--no-venv`` or
# CTM_DEMO_NO_VENV=1 skips this (for an environment managed by hand); the re-run sets the variable, so it cannot
# loop. Only the standard library and syntax that older Pythons parse are used down to the end of this block.
NO_VENV_ENV = "CTM_DEMO_NO_VENV"
NO_VENV_FLAG = "--no-venv"


def venv_python(repo, platform=None):
    """The interpreter of ``<repo>/.venv``: ``Scripts/python.exe`` on Windows, ``bin/python`` elsewhere."""
    platform = sys.platform if platform is None else platform
    venv = Path(repo) / ".venv"
    return venv / "Scripts" / "python.exe" if platform.startswith("win") else venv / "bin" / "python"


def guard_action(argv, env, prefix, repo, platform=None, is_file=None):
    """What to do before anything else: ``("here", argv)``, ``("rerun", cmd, env)`` or ``("missing", message)``.

    ``argv`` is the command line after the script name; ``--no-venv`` is taken out of it in every case."""
    is_file = (lambda p: p.is_file()) if is_file is None else is_file
    skip = NO_VENV_FLAG in argv or env.get(NO_VENV_ENV) == "1"
    argv = [x for x in argv if x != NO_VENV_FLAG]
    venv = Path(repo) / ".venv"
    try:
        inside = Path(prefix).resolve() == venv.resolve()
    except OSError:
        inside = False
    if skip or inside:
        return ("here", argv)
    py = venv_python(repo, platform)
    if not is_file(py):
        return ("missing", "demo_live.py runs with the project environment, and .venv is missing: run "
                           "python scripts/bootstrap.py first (or pass --no-venv to use this Python as it is)")
    child_env = dict(env)
    child_env[NO_VENV_ENV] = "1"
    return ("rerun", [str(py), str(Path(repo) / "scripts" / "demo_live.py")] + argv, child_env)


def rerun(cmd, env, platform=None, popen=None, execve=None):
    """Run ``cmd`` in place of this process and return its exit status.

    POSIX: ``exec`` replaces the process (same pid, signals and terminal), so this does not return. Windows has
    no real exec: a child with the inherited console and standard streams, whose exit status is passed through.
    Ctrl+C reaches the child from the console as well; the parent keeps waiting until the child has ended."""
    platform = sys.platform if platform is None else platform
    if not platform.startswith("win"):
        (execve or os.execve)(cmd[0], cmd, env)
    p = (popen or subprocess.Popen)(cmd, env=env)
    while True:
        try:
            return p.wait()
        except KeyboardInterrupt:
            continue


def venv_guard():
    act = guard_action(sys.argv[1:], os.environ, sys.prefix, Path(__file__).resolve().parents[1])
    if act[0] == "missing":
        print(act[1], file=sys.stderr)
        sys.exit(1)
    if act[0] == "rerun":
        sys.stdout.flush()
        sys.exit(rerun(act[1], act[2]))
    sys.argv[1:] = act[1]


if __name__ == "__main__":
    venv_guard()
# --- end of the .venv block -----------------------------------------------------------------------------------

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
# child processes (producer, judge worker, web service) run under .venv on every platform when it exists
PY = str(venv_python(REPO)) if venv_python(REPO).is_file() else sys.executable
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


def compose_spark(args: list[str], name: str | None = None, driver_memory: str = "4g",
                  rocksdb_mb: int | None = None) -> list[str]:
    cmd = ["docker", "compose", "run", "--rm", "--no-deps", "-T"]
    if name:
        cmd += ["--name", name]
    cmd += ["-e", f"SPARK_DRIVER_MEMORY={driver_memory}"]
    if rocksdb_mb is not None:
        cmd += ["-e", f"CTM_ROCKSDB_MAX_MB={int(rocksdb_mb)}"]
    return cmd + ["spark", "python3", "jobs/08_stream_match.py"] + args


BASE = ["--name", RUN, "--schema", SCHEMA, "--rules", RULES, "--judge-rows", "latest"]
# init-state keeps the settings it was always built with: it runs once, before the stream, and the starting
# state does not depend on them (one Parquet row per patient; the stream regroups it by patient)
INIT_SPARK = ["--master", "local[8]", "--shuffle-partitions", "48"]
COMMON = BASE + INIT_SPARK
JVM_MEMORY = DEMO_DIR / "jvm_memory.json"


# ------------------------------------------------------------------ stream profiles
#
# What the stream container needs available in the Docker VM and on the host when it starts, per profile (the
# same number for both lines: the VM takes the stream's memory from the host as it grows, and memory the VM
# already holds is no credit because its file cache grows alongside the stream).
# full: measured on the 1,000-patient sample: container peak 10 GB at 200 records/s, and the host gave 9 to 10
# GiB within five minutes of the start; 1 GB kept for the rest of the VM.
FULL_MIN_AVAILABLE_GIB = 11.0
# light: not measured yet. Kept at the full profile's value until a run of the light profile at the demo rate
# has been measured ('demo_live.py memory' and the per-minute samples under measurements/).
LIGHT_MIN_AVAILABLE_GIB = 11.0


class Profile(NamedTuple):
    """Settings of the stream container. ``cores`` is Spark's ``local[N]``: the tasks that run at once, and so
    the Python workers, each with its own copy of the rule set. ``shuffle_partitions`` is the number of state
    partitions: fixed by the checkpoint once the stream has run."""

    name: str
    cores: int
    shuffle_partitions: int
    driver_memory: str
    rocksdb_mb: int
    min_available_gib: float

    def settings(self) -> dict:
        return {"cores": self.cores, "shuffle_partitions": self.shuffle_partitions,
                "driver_memory": self.driver_memory, "rocksdb_mb": self.rocksdb_mb}


PROFILES = {
    # the demo rate (100 records/s) needs far less than the rate tests did: a batch holds 300 to 500 records
    "light": Profile("light", 4, 16, "2g", 512, LIGHT_MIN_AVAILABLE_GIB),
    # the settings of the rate tests (50 to 200 records/s) and of the measurements in docs/validation.md
    "full": Profile("full", 8, 48, "4g", 1024, FULL_MIN_AVAILABLE_GIB),
}
DEFAULT_PROFILE = "light"
# every checkpoint made before the profiles existed was made with this many state partitions
LEGACY_PARTITIONS = 48


def resolve_profile(a) -> Profile:
    """The profile of ``--profile`` with the single overrides (``--cores`` ...) applied; refuses bad values."""
    base = PROFILES[getattr(a, "profile", None) or DEFAULT_PROFILE]
    over = {}
    for k in ("cores", "shuffle_partitions", "driver_memory", "rocksdb_mb"):
        v = getattr(a, k, None)
        if v is not None and v != getattr(base, k):
            over[k] = v
    if "cores" in over and not 1 <= over["cores"] <= 32:
        raise SystemExit("[demo_live] refused: --cores must be between 1 and 32")
    if "shuffle_partitions" in over and not 1 <= over["shuffle_partitions"] <= 400:
        raise SystemExit("[demo_live] refused: --shuffle-partitions must be between 1 and 400")
    if "driver_memory" in over and not re.fullmatch(r"[1-9][0-9]*[mg]", over["driver_memory"]):
        raise SystemExit("[demo_live] refused: --driver-memory must look like 2g or 1536m")
    if "rocksdb_mb" in over and not 64 <= over["rocksdb_mb"] <= 8192:
        raise SystemExit("[demo_live] refused: --rocksdb-mb must be between 64 and 8192")
    if not over:
        return base
    return base._replace(name=f"{base.name} (changed: {', '.join(sorted(over))})", **over)


def run_args(p: Profile) -> list[str]:
    return (BASE + ["--master", f"local[{p.cores}]", "--shuffle-partitions", str(p.shuffle_partitions),
                    "--topic", TOPIC, "--max-offsets", "50000", "--trigger", "0 seconds",
                    "--jvm-memory-file", "data/processed/demo_live/jvm_memory.json"])


def checkpoint_partitions(st: dict) -> int | None:
    """State partitions of the existing ``live`` checkpoint, None if the stream never ran on this state."""
    if st.get("checkpoint_partitions"):
        return int(st["checkpoint_partitions"])
    if st.get("init_done") and st.get("stream_started_at"):
        return LEGACY_PARTITIONS
    return None


def checkpoint_line(st: dict, prof: Profile, stream_up: bool) -> tuple[bool, str, str]:
    if stream_up:
        run_p = (st.get("profile") or {}).get("name", "unknown")
        return True, "checkpoint", f"stream running (profile {run_p}); a new profile applies after stop and start"
    have = checkpoint_partitions(st)
    if have is None:
        return True, "checkpoint", f"new, with {prof.shuffle_partitions} state partitions"
    if have == prof.shuffle_partitions:
        return True, "checkpoint", f"{RUN}: {have} state partitions, as the profile"
    return False, "checkpoint", (f"the checkpoint of run {RUN} has {have} state partitions and profile "
                                 f"{prof.name} uses {prof.shuffle_partitions}; Spark keeps the checkpoint's "
                                 f"number. Run 'demo_live.py stop' and 'demo_live.py reset' first (a new starting "
                                 f"state, about 2 minutes), or keep the checkpoint with --shuffle-partitions {have}")


def check_names(a) -> None:
    for opt, want in (("schema", SCHEMA), ("topic", TOPIC), ("name", RUN)):
        got = getattr(a, opt, None)
        if got is not None and got != want:
            raise SystemExit(f"[demo_live] refused: --{opt} must be {want!r} (got {got!r}); the names are fixed")


# ------------------------------------------------------------------ preflight

SPARK_IMAGE = "ctm-spark:4.2.1"
DATA_FILES = ("data/processed/rules/full_a/criteria_rules.jsonl", "data/processed/rules/full_a/trials.json")
DATA_DIRS = ("data/processed/events", "data/processed/patients")


def _docker_state(name: str) -> str | None:
    """``running healthy`` / ``running`` / ``exited`` ... of a container, None if there is none."""
    r = run(["docker", "inspect", "-f", "{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}}",
             name], timeout=30)
    return r.stdout.strip() if r.returncode == 0 else None


def vm_available_gib() -> float | None:
    """Memory available in the Docker VM (read from inside the running database container)."""
    r = run(["docker", "exec", "ctm-postgres", "cat", "/proc/meminfo"], timeout=30)
    for ln in r.stdout.splitlines():
        if ln.startswith("MemAvailable:"):
            return int(ln.split()[1]) / 2 ** 20
    return None


# The Docker VM (WSL 2 on Windows, a virtual machine on macOS) takes host memory as its processes use it: the
# VM's own free memory is not set aside on the host. What the stream will claim in the VM (the profile's
# ``min_available_gib``, which the VM line also asks for) must therefore also be available on the host when the
# stream starts. Memory the VM already holds is no credit: in our runs the VM's file cache (Kafka log,
# PostgreSQL) grew alongside the stream, and the host gave 9 to 10 GiB within five minutes even when the VM held
# several GiB at the start.


def host_available_gib() -> float | None:
    """Memory the host can still give out (Windows: available physical memory; Linux: MemAvailable), in GiB.
    None where it is not measured (macOS and anything else)."""
    if os.name == "nt":
        import ctypes

        class MemStatus(ctypes.Structure):
            _fields_ = [("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong),
                        ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                        ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                        ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
                        ("ullAvailExtendedVirtual", ctypes.c_ulonglong)]

        ms = MemStatus()
        ms.dwLength = ctypes.sizeof(MemStatus)
        if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(ms)):
            return None
        return ms.ullAvailPhys / 2 ** 30
    if sys.platform.startswith("linux"):
        return meminfo_available_gib(Path("/proc/meminfo"))
    return None


def meminfo_available_gib(path: Path) -> float | None:
    try:
        for ln in path.read_text(encoding="ascii", errors="replace").splitlines():
            if ln.startswith("MemAvailable:"):
                return int(ln.split()[1]) / 2 ** 20
    except (OSError, ValueError, IndexError):
        return None
    return None


def host_memory_line(stream_up: bool, need: float = FULL_MIN_AVAILABLE_GIB) -> tuple[bool, str, str]:
    if stream_up:
        return True, "host memory", f"stream {CONTAINER} already running"
    gib = host_available_gib()
    if gib is None:
        return True, "host memory", f"skipped: not measured on this system ({sys.platform}); keep at least " \
                                    f"{need:.0f} GiB free for the stream"
    if gib >= need:
        return True, "host memory", f"{gib:.1f} GiB available (needs {need:.0f})"
    return False, "host memory", (f"close other programs; {gib:.1f} GiB available, needs {need:.0f} "
                                  f"(the stream takes it from the host through the Docker VM)")


def preflight(port: int, st: dict | None = None, adopt_schema: bool = False,
              profile: Profile | None = None) -> list[tuple[bool, str, str]]:
    """Every precondition of ``start``, without starting anything: ``[(ok, item, detail or fix)]``.

    Checks that ``start`` itself makes good (an existing topic, a stream or web service it started before) are
    reported as OK. ``profile``: the stream profile to check for (default: the default profile)."""
    st = load_state() if st is None else st
    prof = profile or PROFILES[DEFAULT_PROFILE]
    need = prof.min_available_gib
    out: list[tuple[bool, str, str]] = []

    def add(ok: bool, item: str, detail: str) -> None:
        out.append((ok, item, detail))

    try:
        r = run(["docker", "info", "--format", "{{.ServerVersion}}"], timeout=30)
        docker_ok = r.returncode == 0 and bool(r.stdout.strip())
    except (OSError, subprocess.TimeoutExpired):
        docker_ok = False
    add(docker_ok, "docker", "reachable" if docker_ok else "Docker is not reachable: start Docker Desktop and wait "
                                                            "until 'docker info' answers")
    stream_up = False
    if docker_ok:
        for c, svc in (("ctm-kafka", "kafka"), ("ctm-postgres", "postgres")):
            s = _docker_state(c)
            ok = s is not None and s.startswith("running") and "unhealthy" not in s and "starting" not in s
            add(ok, c, s if ok else f"{s or 'no such container'}: docker compose up -d {svc} (and wait for 'healthy')")
        img = run(["docker", "image", "inspect", "-f", "{{.Id}}", SPARK_IMAGE], timeout=30)
        add(img.returncode == 0, "spark image", f"{SPARK_IMAGE} present" if img.returncode == 0
            else f"{SPARK_IMAGE} missing: docker compose build spark")
        others = [c for c in spark_containers() if c != CONTAINER]
        add(not others, "spark jobs", "none running" if not others else
            f"another Spark job is running ({', '.join(others)}): wait for it or stop it; one at a time")
        stream_up = container_running(CONTAINER)
        if stream_up:
            add(True, "docker vm memory", f"stream {CONTAINER} already running")
        else:
            gib = vm_available_gib()
            ok = gib is not None and gib >= need
            add(ok, "docker vm memory", (f"{gib:.1f} GiB available (needs {need:.0f})" if ok else
                                         f"{'unknown' if gib is None else f'{gib:.1f} GiB'} available, the stream "
                                         f"needs {need:.0f}: stop other containers or give the "
                                         f"Docker VM more memory"))
    out.append(host_memory_line(stream_up, need))
    missing =[p for p in DATA_FILES if not (REPO / p).is_file()] + \
              [p for p in DATA_DIRS if not (REPO / p).is_dir() or not any((REPO / p).iterdir())]
    add(not missing, "data files", f"rule set {RULES}, events and patients present" if not missing else
        f"missing {', '.join(missing)}: restore the processed data (docs/setup/01_data.md)")
    try:
        with pg() as c:
            ev = c.execute("SELECT to_regclass('web_dev.events') IS NOT NULL").fetchone()[0]
            own = c.execute("SELECT to_regnamespace(%s) IS NOT NULL", (SCHEMA,)).fetchone()[0]
        add(bool(ev), "patient records", "web_dev.events present" if ev else
            "web_dev.events missing (the patient page reads it): restore it (docs/setup/05_restore_demo.md)")
        clash = own and not st.get("init_done") and not adopt_schema
        add(not clash, "schema", (f"{SCHEMA} " + ("in use by this demo" if own else "will be created")) if not clash
            else f"{SCHEMA} exists but this script did not make it: demo_live.py reset")
    except Exception as e:  # noqa: BLE001 - any connection problem is the finding
        add(False, "postgresql", f"cannot connect ({type(e).__name__}): check ctm-postgres and .env")
    out.append(checkpoint_line(st, prof, stream_up))
    api_up = ours(st.get("pids", {}).get("api"), "12_serve.py")
    if api_up:
        add(True, "port", f"{st.get('port', port)} used by the demo's own web service")
    else:
        free_port = port_free(port)
        add(free_port, "port", f"{port} free" if free_port else
            f"{port} is in use by another program: use --port, e.g. --port {port + 3}")
    free = disk_free_gib()
    add(free >= MIN_FREE_GIB, "disk", f"{free:.1f} GiB free on the data drive (needs {MIN_FREE_GIB})"
        if free >= MIN_FREE_GIB else f"{free:.1f} GiB free, needs {MIN_FREE_GIB}: free space on the data drive")
    return out


def print_preflight(rows: list[tuple[bool, str, str]]) -> bool:
    for ok, item, detail in rows:
        print(f"{'OK  ' if ok else 'FAIL'} {item:<17} {detail}", flush=True)
    return all(ok for ok, _, _ in rows)


def cmd_preflight(a) -> int:
    prof = resolve_profile(a)
    print(f"profile {prof.name}: {profile_text(prof)}", flush=True)
    return 0 if print_preflight(preflight(a.port, profile=prof)) else 1


def profile_text(p: Profile) -> str:
    return (f"local[{p.cores}], {p.shuffle_partitions} state partitions, driver {p.driver_memory}, "
            f"RocksDB {p.rocksdb_mb} MB, needs {p.min_available_gib:.0f} GiB available")


# ------------------------------------------------------------------ start


def cmd_start(a) -> int:
    check_names(a)
    a.mode = a.judge
    why = check_judge_args(a) if a.judge != "off" else None
    if why:
        log(f"refused: {why}")
        return 2
    prof = resolve_profile(a)
    st = load_state()
    rows = preflight(a.port, st, adopt_schema=a.adopt_schema, profile=prof)
    if not all(ok for ok, _, _ in rows):
        print_preflight(rows)
        log("refused: fix the FAIL lines above (demo_live.py preflight checks them again)")
        return 2
    free = disk_free_gib()
    api_up = ours(st.get("pids", {}).get("api"), "12_serve.py")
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
                                                                     "--sample", "1000"], driver_memory="4g"),
                           cwd=REPO)
        if r.returncode != 0:
            log(f"init-state failed (exit {r.returncode})")
            return 1
        st["init_done"] = True
        st["init_s"] = round(time.time() - t0, 1)
        save_state(st)
        log(f"starting state built in {st['init_s']} s")

    # 4. the stream
    if not container_running(CONTAINER):
        cmd = compose_spark(["run"] + run_args(prof), name=CONTAINER, driver_memory=prof.driver_memory,
                            rocksdb_mb=prof.rocksdb_mb)
        JVM_MEMORY.unlink(missing_ok=True)
        st.setdefault("checkpoint_partitions", checkpoint_partitions(st) or prof.shuffle_partitions)
        st["pids"]["stream_cli"] = spawn("stream", cmd)
        st["stream_started_at"] = now_iso()
        st["profile"] = {"name": prof.name, **prof.settings(), "min_available_gib": prof.min_available_gib}
        save_state(st)
        log(f"stream starting (container {CONTAINER}, profile {prof.name}: {profile_text(prof)})")
    else:
        log(f"stream already running ({CONTAINER}, profile {(st.get('profile') or {}).get('name', 'unknown')})")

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

    # 7. judge worker (stub, or the real model with its caps)
    if a.judge != "off":
        ensure_judge(st, a)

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
        if isinstance(body, dict) and body.get("status") == "failed":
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
    sampler = None
    if a.memory_every_s > 0:
        mpath = MEASURE / f"memory_{datetime.now().strftime('%Y%m%d_%H%M%S')}.jsonl"
        sampler = MemorySampler(mpath, a.memory_every_s, log=lambda m: print(m, flush=True)).start()
        print(f"[produce] memory sample every {a.memory_every_s:g} s to {mpath.relative_to(REPO)}", flush=True)
    try:
        pos = rp.run(resume=True)
    finally:
        if sampler:
            sampler.stop()
        inj.heartbeat(stopped=True, sent=pos.sent if pos else None)
    print(f"[produce] stopped: {rp.stats}; simulated time {inj.last_ts}", flush=True)
    return 0


# ------------------------------------------------------------------ judge worker

JUDGE_STATUS = DEMO_DIR / "judge_status.json"
JUDGE_STOP = DEMO_DIR / "judge.stop"
LIVE_DEFAULT_REQUESTS = 240


def judge_args(a) -> list[str]:
    """The worker's arguments for ``--judge`` / ``judge --mode``; stub calls cost nothing, so a stub worker keeps
    answering for the whole run."""
    if a.mode == "stub":
        return ["--mode", "stub", "--max-requests", "100000"]
    out = ["--mode", "live", "--max-usd", f"{a.max_usd:.2f}", "--max-requests", str(a.max_requests)]
    if a.max_minutes:
        out += ["--max-minutes", f"{a.max_minutes:g}"]
    # the worker's live defaults (40 calls / US$0.05 kept for sent records, 6 background calls per minute)
    # apply unless set here
    if getattr(a, "demo_reserve", None) is not None:
        out += ["--demo-reserve", str(a.demo_reserve)]
    if getattr(a, "background_per_min", None) is not None:
        out += ["--background-per-min", f"{a.background_per_min:g}"]
    return out


def check_judge_args(a) -> str | None:
    """Why the judge options are refused (None: fine). Live needs ``--max-usd``, within the worker's own caps."""
    from ctm.judge.live import check_caps

    from ctm.judge.live import LIVE_BACKGROUND_PER_MIN, LIVE_DEMO_RESERVE_REQUESTS, LIVE_DEMO_RESERVE_USD

    if a.mode != "live":
        for opt in ("max_usd", "demo_reserve", "background_per_min"):
            if getattr(a, opt, None) is not None:
                return f"--{opt.replace('_', '-')} is for --judge live / --mode live only"
        return None
    if a.max_usd is None:
        return "--max-usd is required with the real model (at most 1.00)"
    if a.max_requests is None:
        a.max_requests = LIVE_DEFAULT_REQUESTS
    reserve = getattr(a, "demo_reserve", None)
    pace = getattr(a, "background_per_min", None)
    try:
        # the same check as the worker's, with its defaults where an option is not given
        check_caps("live", a.max_usd, a.max_requests, 1.0,
                   reserve if reserve is not None else min(LIVE_DEMO_RESERVE_REQUESTS, max(0, a.max_requests)),
                   min(LIVE_DEMO_RESERVE_USD, max(0.0, a.max_usd)),
                   pace if pace is not None else LIVE_BACKGROUND_PER_MIN)
    except ValueError as e:
        return str(e)
    if a.max_minutes is not None and a.max_minutes <= 0:
        return "--max-minutes must be positive"
    return None


def running_judge_mode(st: dict) -> str | None:
    if not ours(st.get("pids", {}).get("judge"), "demo_live_judge.py"):
        return None
    try:
        return json.loads(JUDGE_STATUS.read_text(encoding="utf-8")).get("mode")
    except (OSError, json.JSONDecodeError):
        return "unknown"


def stop_judge(st: dict, wait_s: float = 30.0) -> None:
    """Ask the worker to stop (stop file), wait until it has, then make sure its process tree is gone."""
    pid = st.get("pids", {}).get("judge")
    if not ours(pid, "demo_live_judge.py"):
        return
    DEMO_DIR.mkdir(parents=True, exist_ok=True)
    JUDGE_STOP.write_text(now_iso(), encoding="utf-8")
    t0 = time.time()
    while time.time() - t0 < wait_s and ours(pid, "demo_live_judge.py"):
        time.sleep(1)
    if ours(pid, "demo_live_judge.py"):
        kill_tree(pid)
    JUDGE_STOP.unlink(missing_ok=True)
    log(f"judge worker stopped (pid {pid})")


def ensure_judge(st: dict, a) -> None:
    """Start the worker in ``a.mode``; a worker in the other mode is stopped first."""
    now = running_judge_mode(st)
    if now == a.mode and a.mode == "stub":
        log("stub judge already running")
        return
    if now is not None:
        stop_judge(st)
    JUDGE_STOP.unlink(missing_ok=True)
    st.setdefault("pids", {})["judge"] = spawn(
        "judge", CAPPED + ["--max-gb", "2", "--", PY, str(REPO / "scripts" / "demo_live_judge.py")] + judge_args(a))
    st["judge_mode"] = a.mode
    save_state(st)
    if a.mode == "stub":
        log("stub judge started (no model calls)")
    else:
        log(f"live judge started: cap US${a.max_usd:.2f}, at most {a.max_requests} calls"
            + (f", {a.max_minutes:g} min" if a.max_minutes else "")
            + "; part of the cap is kept for sent records; see logs/judge.log for the reserve and the ledger total")


def cmd_judge(a) -> int:
    """Switch the judge worker of a running stack (``--mode stub|live|off``)."""
    st = load_state()
    if not st.get("init_done") or not container_running(CONTAINER):
        log("refused: the live stack is not running (demo_live.py start first)")
        return 2
    if a.mode == "off":
        stop_judge(st)
        return 0
    why = check_judge_args(a)
    if why:
        log(f"refused: {why}")
        return 2
    ensure_judge(st, a)
    return 0


# ------------------------------------------------------------------ status / stop / reset


def cmd_status(a) -> int:
    if getattr(a, "memory", False):
        return cmd_memory(a)
    st = load_state()
    if not st:
        log("nothing started")
        return 0
    from ctm.stream.demo_inject import SpoolPaths, read_heartbeat

    procs = {k: ours(v, {"api": "12_serve.py", "judge": "demo_live_judge.py", "producer": "demo_live.py",
                         "stream_cli": "08_stream_match.py"}.get(k, "")) for k, v in st.get("pids", {}).items()}
    out = {"processes": procs, "stream_container": container_running(CONTAINER), "port": st.get("port"),
           "profile": recorded_profile(st), "checkpoint_partitions": checkpoint_partitions(st),
           "init_done": st.get("init_done"), "producer": read_heartbeat(SpoolPaths(DEMO_DIR)),
           "disk_free_gib": round(disk_free_gib(), 1)}
    code, pipe = http_json(f"http://127.0.0.1:{st.get('port')}/api/pipeline", timeout=5)
    out["pipeline"] = pipe if code == 200 else None
    print(json.dumps(out, indent=1, default=str))
    return 0


def recorded_profile(st: dict) -> dict | None:
    """The profile the stream was last started with (state file); a stream started before the profiles existed
    ran the full profile's settings."""
    if st.get("profile"):
        return st["profile"]
    if st.get("stream_started_at"):
        p = PROFILES["full"]
        return {"name": "full (started before the profiles)", **p.settings(), "min_available_gib": p.min_available_gib}
    return None


# ------------------------------------------------------------------ memory breakdown (read-only)

# Runs inside the stream container (``python3 -c``): one JSON list of its processes with their resident memory
# from /proc (kB). Sent base64-encoded so that no shell or Windows quoting touches it.
PROC_DUMP = r'''
import json, os, sys
root = sys.argv[1] if len(sys.argv) > 1 else "/proc"
me = os.getpid()
out = []
for d in os.listdir(root):
    if not d.isdigit() or int(d) == me:
        continue
    try:
        with open(os.path.join(root, d, "cmdline"), "rb") as f:
            cmd = f.read().replace(b"\0", b" ").decode("utf-8", "replace").strip()[:400]
        st = {}
        with open(os.path.join(root, d, "status")) as f:
            for ln in f:
                k, _, v = ln.partition(":")
                if k in ("PPid", "VmRSS", "RssAnon", "RssFile", "RssShmem"):
                    st[k] = int(v.split()[0])
    except (OSError, ValueError, IndexError):
        continue
    if "VmRSS" not in st:
        continue
    out.append({"pid": int(d), "ppid": st.get("PPid"), "rss_kib": st["VmRSS"], "anon_kib": st.get("RssAnon", 0),
                "file_kib": st.get("RssFile", 0), "shmem_kib": st.get("RssShmem", 0), "cmd": cmd})
print(json.dumps(out))
'''


def proc_dump_cmd(container: str) -> list[str]:
    import base64

    code = base64.b64encode(PROC_DUMP.encode()).decode()
    return ["docker", "exec", container, "python3", "-c", f"import base64;exec(base64.b64decode('{code}'))"]


def classify_procs(procs: list[dict]) -> dict:
    """Group the stream container's processes: the driver JVM (local mode: driver and executor in one JVM),
    the Python workers (children of the PySpark daemon, one per running task, reused), the daemon, the driver's
    own Python process (``08_stream_match.py``) and the rest. Sizes in MiB."""
    def prog(c: str) -> str:  # the program, not its arguments (tini's command line names the job too)
        return Path(c.split(" ", 1)[0]).name if c else ""

    daemons = {p["pid"] for p in procs if prog(p["cmd"]).startswith("python") and "pyspark.daemon" in p["cmd"]}
    g: dict[str, list[dict]] = {"jvm": [], "workers": [], "daemon": [], "driver_python": [], "other": []}
    for p in procs:
        c = p["cmd"]
        first = prog(c)
        if first == "java":
            g["jvm"].append(p)
        elif p["pid"] in daemons:
            g["workers" if p.get("ppid") in daemons else "daemon"].append(p)
        elif first.startswith("python") and "08_stream_match.py" in c:
            g["driver_python"].append(p)
        else:
            g["other"].append(p)

    def mib(ps, k="rss_kib"):
        return round(sum(p.get(k) or 0 for p in ps) / 1024)

    w = sorted(g["workers"], key=lambda p: -p["rss_kib"])
    return {"jvm_rss_mib": mib(g["jvm"]), "jvm_anon_mib": mib(g["jvm"], "anon_kib"),
            "jvm_pids": [p["pid"] for p in g["jvm"]],
            "python_workers": len(w), "python_workers_rss_mib": mib(w),
            "python_workers_anon_mib": mib(w, "anon_kib"),
            "python_worker_each_mib": [round(p["rss_kib"] / 1024) for p in w],
            "pyspark_daemon_mib": mib(g["daemon"]), "driver_python_mib": mib(g["driver_python"]),
            "other_mib": mib(g["other"]), "processes_rss_mib": mib(procs)}


def parse_meminfo(text: str) -> dict:
    """MemTotal / MemAvailable / Cached of /proc/meminfo, in GiB."""
    want = {"MemTotal": "total_gib", "MemAvailable": "available_gib", "Cached": "cached_gib"}
    out = {}
    for ln in text.splitlines():
        k, _, v = ln.partition(":")
        if k in want:
            try:
                out[want[k]] = round(int(v.split()[0]) / 2 ** 20, 2)
            except (ValueError, IndexError):
                pass
    return out


def docker_mem_mib(names: list[str]) -> dict:
    """``docker stats`` memory of the running containers among ``names`` (MiB); absent ones are left out."""
    up = [n for n in names if container_running(n)]
    if not up:
        return {}
    r = run(["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}", *up], timeout=60)
    out = {}
    for ln in r.stdout.splitlines():
        name, _, use = ln.partition("\t")
        out[name.strip()] = _mib(use.split("/")[0].strip())
    return out


def rocksdb_from_progress() -> dict:
    """RocksDB memory of the newest batch (Spark's state metric ``memoryUsedBytes``, every state store instance
    together) and the state partitions the query runs with; read from ``batch_metrics``."""
    try:
        with pg() as c:
            if c.execute("SELECT to_regclass(%s)", (f"{SCHEMA}.batch_metrics",)).fetchone()[0] is None:
                return {}
            r = c.execute(f"SELECT batch_id, progress::jsonb->'stateOperators'->0->>'memoryUsedBytes', "
                          f"progress::jsonb->'stateOperators'->0->>'numShufflePartitions' FROM {SCHEMA}.batch_metrics "
                          f"WHERE batch_id >= 0 AND progress IS NOT NULL ORDER BY batch_id DESC LIMIT 1").fetchone()
    except Exception:  # noqa: BLE001 - optional detail
        return {}
    if not r:
        return {}
    return {"rocksdb_batch": r[0], "rocksdb_mib": round(int(r[1]) / 2 ** 20) if r[1] else None,
            "state_partitions": int(r[2]) if r[2] else None}


def windows_vm_process_gib() -> float | None:
    """Working set of the WSL 2 VM's process on Windows (what the VM holds of the host), None elsewhere."""
    if os.name != "nt":
        return None
    try:
        r = run(["powershell", "-NoProfile", "-Command",
                 "try { (Get-Process -Name vmmemWSL -ErrorAction Stop | Measure-Object WorkingSet64 -Sum).Sum } "
                 "catch { '' }"], timeout=30)
        return round(int(r.stdout.strip()) / 2 ** 30, 2) if r.stdout.strip() else None
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return None


def read_jvm_memory(max_age_s: float = 60.0) -> dict | None:
    try:
        d = json.loads(JVM_MEMORY.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return d if time.time() - float(d.get("wall", 0)) <= max_age_s else None


def memory_sample(st: dict | None = None) -> dict:
    """One read-only memory sample: the stream container by process, the other two containers, the Docker VM
    and the host. Starts nothing; what cannot be read is None (or left out)."""
    st = load_state() if st is None else st
    out: dict = {"at": now_iso(), "profile": recorded_profile(st)}
    try:
        stream_up = container_running(CONTAINER)
    except (OSError, subprocess.TimeoutExpired):
        out["error"] = "Docker is not reachable"
        out["host"] = {"available_gib": _round(host_available_gib())}
        return out
    mem = docker_mem_mib([CONTAINER, "ctm-kafka", "ctm-postgres"])
    s: dict = {"running": stream_up, "container_mib": mem.get(CONTAINER)}
    if stream_up:
        r = run(proc_dump_cmd(CONTAINER), timeout=60)
        try:
            s.update(classify_procs(json.loads(r.stdout)))
        except json.JSONDecodeError:
            s["procs_error"] = (r.stderr or r.stdout).strip()[:200] or "no output"
        jm = read_jvm_memory()
        if jm:
            s["jvm_heap"] = {k: v for k, v in jm.items() if k.endswith("_mib")}
        s.update(rocksdb_from_progress())
    out["stream"] = s
    out["kafka_mib"] = mem.get("ctm-kafka")
    out["postgres_mib"] = mem.get("ctm-postgres")
    vm = {}
    if container_running("ctm-postgres"):  # /proc/meminfo inside any container is the VM's
        vm = parse_meminfo(run(["docker", "exec", "ctm-postgres", "cat", "/proc/meminfo"], timeout=30).stdout)
    out["vm"] = vm
    out["host"] = {"available_gib": _round(host_available_gib()), "vm_process_gib": windows_vm_process_gib()}
    return out


def _round(x, n: int = 2):
    return None if x is None else round(x, n)


def format_memory(d: dict) -> list[str]:
    """The sample of :func:`memory_sample` as a compact table (GiB)."""
    def row(label: str, mib=None, note: str = "") -> str:
        val = "      -" if mib is None else f"{mib / 1024:7.2f}"
        return f"{label:<30}{val}   {note}".rstrip()

    p = d.get("profile") or {}
    lines = [f"memory at {d.get('at')}, GiB",
             f"profile: {p.get('name', 'none recorded')}" + (f" (local[{p['cores']}], {p['shuffle_partitions']} "
                                                             f"partitions, driver {p['driver_memory']}, RocksDB "
                                                             f"{p['rocksdb_mb']} MB)" if "cores" in p else "")]
    if d.get("error"):
        return lines + [d["error"], f"host: available {d['host']['available_gib']}"]
    s = d.get("stream") or {}
    if not s.get("running"):
        lines.append(f"stream {CONTAINER}: not running (no per-process breakdown; 'demo_live.py start' runs it)")
    else:
        lines.append(row(f"{CONTAINER} (docker stats)", s.get("container_mib")))
        if "procs_error" in s:
            lines.append(f"  processes not read: {s['procs_error']}")
        else:
            h = s.get("jvm_heap") or {}
            heap = (f"heap used {h['heap_used_mib'] / 1024:.2f}, committed {h['heap_committed_mib'] / 1024:.2f}, "
                    f"max {h['heap_max_mib'] / 1024:.2f}; non-heap {h['nonheap_committed_mib'] / 1024:.2f}"
                    if h else "heap: no fresh note from the stream")
            lines.append(row("  JVM (RSS)", s.get("jvm_rss_mib"), heap))
            if s.get("rocksdb_mib") is not None:
                lines.append(row("    of it RocksDB", s["rocksdb_mib"], f"Spark state metric, batch "
                                 f"{s.get('rocksdb_batch')}, {s.get('state_partitions')} state partitions"))
            each = s.get("python_worker_each_mib") or []
            lines.append(row(f"  Python workers x{s.get('python_workers', 0)} (RSS)", s.get("python_workers_rss_mib"),
                             f"each {min(each) / 1024:.2f} to {max(each) / 1024:.2f}" if each else ""))
            lines.append(row("  PySpark daemon", s.get("pyspark_daemon_mib")))
            lines.append(row("  driver Python", s.get("driver_python_mib")))
            lines.append(row("  other processes", s.get("other_mib")))
    lines.append(row("ctm-kafka (docker stats)", d.get("kafka_mib")))
    lines.append(row("ctm-postgres (docker stats)", d.get("postgres_mib")))
    vm = d.get("vm") or {}
    lines.append(f"{'Docker VM':<30}" + (f"total {vm.get('total_gib')}, available {vm.get('available_gib')}, "
                                         f"cached {vm.get('cached_gib')}" if vm else "not read"))
    h = d.get("host") or {}
    lines.append(f"{'host':<30}available {h.get('available_gib')}"
                 + (f", WSL VM process {h['vm_process_gib']}" if h.get("vm_process_gib") is not None else ""))
    if s.get("running") and "procs_error" not in s:
        lines.append("RSS counts the pages a worker shares with the daemon in each process; --json also has the "
                     "anonymous part")
    return lines


def cmd_memory(a) -> int:
    d = memory_sample()
    if getattr(a, "json", False):
        print(json.dumps(d, indent=1, default=str))
    else:
        print("\n".join(format_memory(d)), flush=True)
    return 0


class MemorySampler:
    """One :func:`memory_sample` per ``every_s`` seconds appended to a JSON-lines file, in a daemon thread of the
    paced producer (the one process that lives as long as the replay). Never raises into the producer."""

    def __init__(self, path: Path, every_s: float = 60.0, sample=None, log=print):
        self.path, self.every_s, self.log = path, every_s, log
        self.sample = sample or memory_sample
        self._stop = threading.Event()
        self.thread = threading.Thread(target=self._loop, name="memory-sampler", daemon=True)

    def start(self) -> "MemorySampler":
        self.thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()

    def once(self) -> None:
        try:
            row = self.sample()
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(row, default=str) + "\n")
        except Exception as e:  # noqa: BLE001 - a missed sample must not stop the replay
            self.log(f"[memory] sample not written: {type(e).__name__}: {e}")

    def _loop(self) -> None:
        while not self._stop.is_set():
            self.once()
            self._stop.wait(self.every_s)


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
              DEMO_DIR / "asked_stub.jsonl", DEMO_DIR / "asked_live.jsonl", JVM_MEMORY]:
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


def judge_opts(p) -> None:
    p.add_argument("--max-usd", type=float, default=None, help="live only, required: spending cap of this run (at most 1.00)")
    p.add_argument("--max-requests", type=int, default=None, help=f"live only: call cap (default {LIVE_DEFAULT_REQUESTS})")
    p.add_argument("--max-minutes", type=float, default=None,
                   help="live only: stop the worker after this many minutes (sent records are then not answered)")
    p.add_argument("--demo-reserve", type=int, default=None,
                   help="live only: calls kept for sent records; background questions stop before them (default 40)")
    p.add_argument("--background-per-min", type=float, default=None,
                   help="live only: background model calls per minute (default 6)")


def profile_opts(p) -> None:
    p.add_argument("--profile", choices=tuple(PROFILES), default=DEFAULT_PROFILE,
                   help="stream settings: light (default; " + profile_text(PROFILES["light"]) + ") or full ("
                        + profile_text(PROFILES["full"]) + ")")
    p.add_argument("--cores", type=int, default=None, help="override the profile: Spark local[N] (Python workers)")
    p.add_argument("--shuffle-partitions", type=int, default=None,
                   help="override the profile: state partitions (must match an existing checkpoint)")
    p.add_argument("--driver-memory", default=None, help="override the profile: driver JVM heap, e.g. 2g")
    p.add_argument("--rocksdb-mb", type=int, default=None, help="override the profile: RocksDB memory bound (MB)")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("start")
    p.add_argument("--port", type=int, default=8893)
    profile_opts(p)
    p.add_argument("--rate", type=int, default=200, help="events per second")
    p.add_argument("--minutes", type=float, default=60, help="wall minutes of replay (at least 20)")
    p.add_argument("--judge", choices=("stub", "live", "off"), default="stub",
                   help="stub: no model calls; live: the real model, within --max-usd")
    p.add_argument("--adopt-schema", action="store_true", help=argparse.SUPPRESS)
    judge_opts(p)
    for q in (p,):
        q.add_argument("--schema", default=None, help=f"fixed: {SCHEMA}")
        q.add_argument("--topic", default=None, help=f"fixed: {TOPIC}")
        q.add_argument("--name", default=None, help=f"fixed: {RUN}")
    p = sub.add_parser("preflight", help="check every precondition of 'start' without starting anything")
    p.add_argument("--port", type=int, default=8893)
    profile_opts(p)
    p = sub.add_parser("judge", help="switch the judge worker of the running stack")
    p.add_argument("--mode", choices=("stub", "live", "off"), required=True)
    judge_opts(p)
    p = sub.add_parser("status")
    p.add_argument("--memory", action="store_true", help="the memory breakdown instead (same as 'memory')")
    p.add_argument("--json", action="store_true", help="with --memory: JSON instead of the table")
    p = sub.add_parser("memory", help="read-only memory breakdown: stream processes, containers, Docker VM, host")
    p.add_argument("--json", action="store_true")
    sub.add_parser("stop")
    sub.add_parser("reset")
    p = sub.add_parser("produce", help="(started by 'start') the paced producer")
    p.add_argument("--rate", type=int, default=200)
    p.add_argument("--minutes", type=float, default=60)
    p.add_argument("--memory-every-s", type=float, default=60,
                   help="append a memory sample to measurements/memory_<time>.jsonl this often (0 = never)")
    p = sub.add_parser("check", help="rehearsal measurement (everything started)")
    p.add_argument("--port", type=int, default=8893)
    p.add_argument("--minutes", type=float, default=16)
    p.add_argument("--gap-s", type=float, default=60, help="seconds between two scenarios")
    p.add_argument("--sample-s", type=float, default=10)
    p.add_argument("--question-wait-s", type=float, default=180)
    a = ap.parse_args(argv)
    if a.cmd == "start" and a.minutes < 20:
        ap.error("--minutes must be at least 20")
    return {"start": cmd_start, "preflight": cmd_preflight, "status": cmd_status, "stop": cmd_stop, "reset": cmd_reset, "produce": cmd_produce,
            "check": cmd_check, "judge": cmd_judge, "memory": cmd_memory}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
