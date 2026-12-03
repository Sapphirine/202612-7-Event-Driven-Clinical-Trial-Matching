"""Memory watchdog for a stream run: PSS per process group, VM memory and swap, progress; optional stop rules.

    .venv\\Scripts\\python scripts\\stream_mem_watch.py --container ctm-stream-full --schema stream_fpop \\
        --out data/processed/stream/full_rules/fpop_mem.jsonl --interval 30 --stop

Every sample (one JSON line):
- PSS (proportional set size, /proc/<pid>/smaps_rollup: shared pages split between the processes that share
  them, so the groups add up) of the JVM, the PySpark daemon, the sink workers (Python workers that ran
  ``ctm.store.staging.partition_writer``; they mark themselves in ``CTM_SINK_PID_DIR``), the other Python
  workers (the transformWithState workers), and all PostgreSQL processes; swap per group;
- the Docker VM's memory (``free``: used, available, swap used) and the containers' memory (docker stats);
- the run's progress from ``batch_metrics`` and the free space of the data volume (``--disk-path``).

``--stop``: send SIGTERM to the container (jobs/08 then stops the query after the running batch) when
available VM memory stays under ``--min-avail-gib`` for ``--min-avail-s`` seconds, disk free drops under
``--min-disk-gb``, the projected total wall time passes ``--max-hours`` (or the projected remaining time
``--max-remaining-hours``), or Docker's virtual disk file (``--vhdx``) grew by more than
``--max-vhdx-growth-gb`` since the watch started.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

PSS_SH = r"""
sinkdir=${CTM_SINK_PID_DIR:-/tmp/ctm_sink_pids}
jp=$(ps -eo pid,comm | awk '$2=="java"{print $1; exit}')
out=""
for p in $(ps -eo pid | tail -n +2); do
  [ -r /proc/$p/smaps_rollup ] || continue
  args=$(tr '\0' ' ' < /proc/$p/cmdline 2>/dev/null)
  pp=$(awk '{print $4}' /proc/$p/stat 2>/dev/null)
  g=other
  if [ "$p" = "$jp" ]; then g=jvm
  elif echo "$args" | grep -q pyspark.daemon; then
    if [ "$pp" = "$jp" ]; then g=daemon
    elif [ -e "$sinkdir/$p" ]; then g=sink
    else g=state; fi
  fi
  set -- $(awk '/^Pss:/{a=$2} /^Swap:/{b=$2} END{print a+0, b+0}' /proc/$p/smaps_rollup)
  out="$out$g $1 $2
"
done
printf "%s" "$out" | awk '{n[$1]++; p[$1]+=$2; s[$1]+=$3} END {for (k in n) printf "G %s %d %d %d\n", k, n[k], p[k]/1024, s[k]/1024}'
free -m | awk '/^Mem:/{print "M", $2, $3, $7} /^Swap:/{print "S", $2, $3}'
"""

# PostgreSQL's processes cannot be read through /proc from docker exec (no ptrace capability); use the
# container's cgroup instead: anonymous memory + shared memory (shared_buffers), i.e. what is not page cache
PG_SH = r"""
n=$(ls -d /proc/[0-9]* | wc -l)
awk -v n=$n '$1=="anon"{a=$2} $1=="shmem"{s=$2} $1=="file"{f=$2} END{printf "G postgres %d %d 0\nG postgres_file_cache 0 %d 0\n", n, (a+s)/1048576, (f-s)/1048576}' /sys/fs/cgroup/memory.stat
"""


def sample_container(name: str, script: str) -> dict:
    r = subprocess.run(["docker", "exec", "-u", "root", name, "sh", "-c", script], capture_output=True, text=True,
                       timeout=60)
    out: dict = {"groups": {}}
    for ln in r.stdout.splitlines():
        f = ln.split()
        if not f:
            continue
        if f[0] == "G":
            out["groups"][f[1]] = {"n": int(f[2]), "pss_mib": int(f[3]), "swap_mib": int(f[4])}
        elif f[0] == "M":
            out["vm"] = {"total_mib": int(f[1]), "used_mib": int(f[2]), "available_mib": int(f[3])}
        elif f[0] == "S":
            out["swap"] = {"total_mib": int(f[1]), "used_mib": int(f[2])}
    return out


def docker_stats() -> dict:
    r = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.MemUsage}}|{{.CPUPerc}}"],
                       capture_output=True, text=True, timeout=60)
    out = {}
    for ln in r.stdout.splitlines():
        n, mem, cpu = ln.split("|")
        out[n] = {"mem": mem.split(" / ")[0], "cpu": cpu}
    return out


def progress(schema: str, total_events: int | None) -> dict:
    import psycopg

    from ctm.stream.config import pg_dsn

    try:
        with psycopg.connect(pg_dsn(), connect_timeout=5) as c:
            r = c.execute("SELECT max(batch_id), coalesce(sum(events_applied), 0), "
                          "extract(epoch from max(committed_at) - min(started_at)), "
                          "(array_agg(collect_ms ORDER BY batch_id DESC))[1], "
                          "(array_agg(sink_ms ORDER BY batch_id DESC))[1], max(sim_ts_max)::text "
                          f"FROM {schema}.batch_metrics WHERE batch_id >= 0").fetchone()
    except Exception as e:  # noqa: BLE001
        return {"error": type(e).__name__}
    return {"batch": r[0], "events": int(r[1]), "wall_s": float(r[2] or 0), "last_stage_ms": r[3],
            "last_merge_ms": r[4], "sim": r[5]}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--container", default="ctm-stream-full")
    ap.add_argument("--schema", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--interval", type=float, default=30)
    ap.add_argument("--total-events", type=int, default=None, help="events of the whole run (projection)")
    ap.add_argument("--events-done-before", type=int, default=0,
                    help="events already in batch_metrics when this watch starts (not counted in the rate)")
    ap.add_argument("--elapsed-before-s", type=float, default=0, help="wall time spent before this watch")
    ap.add_argument("--stop", action="store_true")
    ap.add_argument("--min-avail-gib", type=float, default=0.5)
    ap.add_argument("--min-avail-s", type=float, default=60)
    ap.add_argument("--min-disk-gb", type=float, default=60)
    ap.add_argument("--max-hours", type=float, default=3.5, help="projected total wall time (incl. --elapsed-before-s)")
    ap.add_argument("--max-remaining-hours", type=float, default=None, help="projected remaining time")
    ap.add_argument("--disk-path", default=os.getenv("CTM_DISK_PATH") or str(REPO),
                    help="free space of the volume holding this path is logged and checked "
                         "(default: $CTM_DISK_PATH, else the repository)")
    ap.add_argument("--vhdx", default=None, help="Docker's virtual disk file: size logged with every sample")
    ap.add_argument("--max-vhdx-growth-gb", type=float, default=None,
                    help="stop when the virtual disk file grew more than this since the watch started")
    ap.add_argument("--wait-start-s", type=float, default=900, help="give up if the container never appears")
    a = ap.parse_args(argv)
    disk_label = Path(a.disk_path).resolve().drive or a.disk_path  # "D:" on Windows
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    seen = False
    vhdx0 = None
    low_since = None
    stopped = None
    while True:
        running = subprocess.run(["docker", "ps", "-q", "-f", f"name=^{a.container}$"], capture_output=True,
                                 text=True).stdout.strip()
        if not running:
            if seen or time.time() - t0 > a.wait_start_s:
                with out.open("a", encoding="utf-8") as f:
                    f.write(json.dumps({"t": round(time.time(), 1), "event": "container gone"}) + "\n")
                return 0
            time.sleep(2)
            continue
        seen = True
        rec: dict = {"t": round(time.time(), 1), "elapsed_s": round(time.time() - t0, 1)}
        try:
            rec.update(sample_container(a.container, PSS_SH))
            rec["groups"].update(sample_container("ctm-postgres", PG_SH)["groups"])
            rec["containers"] = docker_stats()
        except Exception as e:  # noqa: BLE001
            rec["sample_error"] = repr(e)
        rec["d_free_gb"] = round(shutil.disk_usage(a.disk_path).free / 1e9, 1)  # key name kept for old logs
        if a.vhdx:
            try:
                rec["vhdx_gb"] = round(Path(a.vhdx).stat().st_size / 1e9, 2)
                vhdx0 = vhdx0 if vhdx0 is not None else rec["vhdx_gb"]
                rec["vhdx_growth_gb"] = round(rec["vhdx_gb"] - vhdx0, 2)
            except OSError as e:
                rec["vhdx_error"] = repr(e)
        rec["progress"] = progress(a.schema, a.total_events)
        pr = rec["progress"]
        reason = None
        if a.total_events and pr.get("events", 0) > a.events_done_before:
            done = pr["events"] - a.events_done_before
            rate = done / max(rec["elapsed_s"], 1)
            remaining = (a.total_events - pr["events"]) / rate
            proj = a.elapsed_before_s + rec["elapsed_s"] + remaining
            rec["projected_total_h"] = round(proj / 3600, 2)
            rec["projected_remaining_h"] = round(remaining / 3600, 2)
            if rec["elapsed_s"] > 1200 and proj > a.max_hours * 3600:
                reason = f"projected {proj / 3600:.2f} h > {a.max_hours} h"
            if a.max_remaining_hours and rec["elapsed_s"] > 600 and remaining > a.max_remaining_hours * 3600:
                reason = f"projected remaining {remaining / 3600:.2f} h > {a.max_remaining_hours} h"
        if a.max_vhdx_growth_gb and rec.get("vhdx_growth_gb", 0) > a.max_vhdx_growth_gb:
            reason = f"virtual disk grew {rec['vhdx_growth_gb']} GB > {a.max_vhdx_growth_gb} GB"
        avail = rec.get("vm", {}).get("available_mib")
        if avail is not None and avail < a.min_avail_gib * 1024:
            low_since = low_since or time.time()
            if time.time() - low_since > a.min_avail_s:
                reason = f"available VM memory {avail} MiB < {a.min_avail_gib} GiB for > {a.min_avail_s} s"
        else:
            low_since = None
        if rec["d_free_gb"] < a.min_disk_gb:
            reason = f"{disk_label} free {rec['d_free_gb']} GB < {a.min_disk_gb}"
        if reason:
            rec["stop_reason"] = reason
        with out.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, separators=(",", ":")) + "\n")
        g = rec.get("groups", {})
        print(f"[{rec['elapsed_s'] / 60:.1f} min] avail {avail} MiB swap {rec.get('swap', {}).get('used_mib')} "
              f"| " + " ".join(f"{k}:{v['n']}x{v['pss_mib']}" for k, v in sorted(g.items()))
              + f" | batch {pr.get('batch')} events {pr.get('events')} proj {rec.get('projected_total_h')} h"
              + f" rem {rec.get('projected_remaining_h')} h | D {rec['d_free_gb']} GB vhdx {rec.get('vhdx_gb')} GB"
              + (f" | STOP: {reason}" if reason else ""), flush=True)
        if reason and a.stop and not stopped:
            subprocess.run(["docker", "kill", "--signal", "TERM", a.container], capture_output=True)
            stopped = reason
        time.sleep(a.interval)


if __name__ == "__main__":
    raise SystemExit(main())
