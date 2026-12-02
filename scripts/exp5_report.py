"""Experiment 5 (throughput): per-step tables, memory and disk peaks, figures, from the files of exp5_ladder.py.

    .venv\\Scripts\\python scripts\\exp5_report.py --runs exp5_l1 exp5_p1 exp5_p4 --warmup-s 90 ^
        --out data\\processed\\stream\\exp5\\summary.json --figures

For every run: ``<name>_run.json`` (steps, producer timeline, clock offsets), ``<name>_batches.json`` (batch
metrics), ``<name>_stream_console.log`` (stateful step / staging split) and ``<name>_mem.jsonl`` (memory watch).
Definitions of the per-step numbers: ``ctm.stream.exp5``. Figures go to ``docs/figures/exp5_*.png``.
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.stream import exp5  # noqa: E402

OUT = REPO / "data/processed/stream/exp5"
FIG = REPO / "docs/figures"


def gib(s: str | None) -> float | None:
    """docker stats memory string -> GiB."""
    if not s:
        return None
    m = re.match(r"([\d.]+)\s*([KMG]?i?B)", s)
    if not m:
        return None
    unit = {"B": 1, "KiB": 2 ** 10, "MiB": 2 ** 20, "GiB": 2 ** 30, "KB": 1e3, "MB": 1e6, "GB": 1e9}.get(m.group(2))
    return round(float(m.group(1)) * unit / 2 ** 30, 2) if unit else None


def mem_peaks(path: Path, container: str) -> dict:
    if not path.exists():
        return {}
    cont, avail, swap, jvm, py, pg = [], [], [], [], [], []
    for ln in path.read_text(encoding="utf-8").splitlines():
        try:
            r = json.loads(ln)
        except json.JSONDecodeError:
            continue
        if "vm" in r:
            avail.append(r["vm"]["available_mib"])
        if "swap" in r:
            swap.append(r["swap"]["used_mib"])
        g = r.get("groups") or {}
        if "jvm" in g:
            jvm.append(g["jvm"]["pss_mib"])
        py.append(sum(g[k]["pss_mib"] for k in ("state", "sink", "daemon") if k in g))
        if "postgres" in g:
            pg.append(g["postgres"]["pss_mib"])
        c = (r.get("containers") or {}).get(container, {}).get("mem")
        if c:
            cont.append(gib(c))
    return {"samples": len(avail), "container_peak_gib": max(cont, default=None),
            "vm_available_min_mib": min(avail, default=None), "swap_max_mib": max(swap, default=None),
            "jvm_pss_max_mib": max(jvm, default=None), "python_pss_max_mib": max(py, default=None),
            "postgres_max_mib": max(pg, default=None)}


def load_run(name: str) -> tuple[dict, list[dict]]:
    rec = json.loads((OUT / f"{name}_run.json").read_text(encoding="utf-8"))
    raw = json.loads((OUT / f"{name}_batches.json").read_text(encoding="utf-8"))
    log = OUT / f"{name}_stream_console.log"
    stages = exp5.parse_stage_log(log.read_text(encoding="utf-8", errors="replace").splitlines()) if log.exists() else {}
    bb = []
    for b in raw:
        if b.get("commit_t") is None:
            continue
        prog = b.get("progress")
        prog = json.loads(prog) if isinstance(prog, str) else prog
        so = ((prog or {}).get("stateOperators") or [{}])[0]
        st = stages.get(int(b["batch_id"]), {})
        bb.append({"batch_id": int(b["batch_id"]), "commit_t": float(b["commit_t"]),
                   "end_offset": exp5.end_offset_total(prog), "events": b.get("events_applied"),
                   "input_rows": b.get("input_rows"), "batch_ms": b.get("batch_ms"),
                   "stateful_ms": st.get("stateful_ms"), "staging_ms": st.get("staging_ms"),
                   "merge_ms": b.get("sink_ms"), "latency_hist": b.get("latency_hist"),
                   "dropped": b.get("rows_dropped_by_watermark"), "keys": b.get("keys"),
                   "state_rows": so.get("numRowsTotal"), "state_mem_bytes": so.get("memoryUsedBytes"),
                   "sst_bytes": (so.get("customMetrics") or {}).get("rocksdbSstFileSize"),
                   "late_bursts": b.get("late_bursts"), "sim": b.get("sim_ts_max")})
    bb.sort(key=lambda x: x["commit_t"])
    return rec, bb


def clock_offset(rec: dict) -> float:
    vals = [c.get("offset_ms") for c in (rec.get("clock_before") or {}, rec.get("clock_after") or {})
            if c.get("offset_ms") is not None]
    return statistics.fmean(vals) if vals else 0.0


def analyse(name: str, warmup_s: float) -> dict:
    rec, bb = load_run(name)
    tl = exp5.Timeline([tuple(x) for x in rec.get("timeline") or []], base=rec.get("base_offsets", 0))
    off = clock_offset(rec)
    steps = [exp5.step_metrics(s, bb, tl, warmup_s if s["rate"] < 50_000 else 0, off)
             for s in rec.get("steps") or [] if s["rate"] > 0]
    for s, src in zip(steps, [x for x in rec.get("steps") or [] if x["rate"] > 0]):
        s["sim_at_end"] = next((b["sim"] for b in reversed(bb) if b["commit_t"] <= src["end_t"]), None)
        s["state_rows_end"] = next((b["state_rows"] for b in reversed(bb) if b["commit_t"] <= src["end_t"]
                                    and b["state_rows"] is not None), None)
        s["keys_median"] = statistics.median([b["keys"] for b in bb if src["start_t"] + warmup_s < b["commit_t"]
                                              <= src["end_t"] and b["keys"]] or [0])
    host = [v for _, v in rec.get("host_avail_mib") or [] if v is not None]
    last = next((b for b in reversed(bb) if b["sst_bytes"] is not None), {})
    first = bb[0] if bb else {}
    out = {"name": name, "status": rec.get("status"), "partitions": rec.get("partitions"),
           "max_offsets": rec.get("max_offsets"), "schedule": rec.get("schedule"), "clock_offset_ms": round(off, 1),
           "clock_uncertainty_ms": max((c or {}).get("uncertainty_ms") or 0 for c in
                                       (rec.get("clock_before"), rec.get("clock_after"))),
           "batches": len(bb), "first_batch_s": round((first.get("batch_ms") or 0) / 1000, 1),
           "warm_s": round(rec["warm_committed"] - rec["started"], 1) if rec.get("warm_committed") else None,
           "steps": steps, "summary": exp5.ladder_summary(steps),
           "dropped_by_watermark_total": sum(b["dropped"] or 0 for b in bb),
           "late_bursts_total": sum(b["late_bursts"] or 0 for b in bb),
           "events_applied_total": sum(b["events"] or 0 for b in bb),
           "state_rows": last.get("state_rows"), "rocksdb_sst_bytes_end": last.get("sst_bytes"),
           "state_mem_bytes_end": last.get("state_mem_bytes"),
           "memory": mem_peaks(OUT / f"{name}_mem.jsonl", f"ctm-{name.replace('_', '-')}"),
           "host_avail_min_mib": min(host, default=None), "scratch_bytes": rec.get("scratch"),
           "schema_bytes": rec.get("schema_bytes"), "disk_before": rec.get("disk_before"),
           "disk_after": rec.get("disk_after"), "tail_to": rec.get("tail_to"),
           "end_tick_committed": bool(rec.get("end_tick_committed"))}
    return out


def figures(res: dict, ladder: str | None, scale: list[str], labels: dict) -> list[str]:
    from ctm.analysis.figstyle import GREY, MARKERS, OKABE_ITO, apply_style, save

    apply_style()
    import matplotlib.pyplot as plt

    written = []
    if ladder and ladder in res:
        st = [s for s in res[ladder]["steps"] if s["rate"] < 50_000]
        x = [s["rate"] for s in st]
        fig, ax = plt.subplots(1, 2, figsize=(6.5, 2.6))
        ax[0].plot(x, [s["input_rate"] for s in st], marker=MARKERS[0], color=OKABE_ITO[0], label="input")
        ax[0].plot(x, [s["processed_rate"] for s in st], marker=MARKERS[1], color=OKABE_ITO[1], ls="--",
                   label="processed")
        ax[0].plot(x, x, color=GREY, lw=0.8, ls=":")
        for s in st:
            if s["verdict"] != "sustained":
                ax[0].annotate("x", (s["rate"], s["processed_rate"]), ha="center", va="top", color=OKABE_ITO[1])
        ax[0].set_xlabel("target arrival rate (events/s)")
        ax[0].set_ylabel("events/s (measured window)")
        ax[0].legend()
        ax[1].plot(x, [s["latency_s"]["p50"] for s in st], marker=MARKERS[0], color=OKABE_ITO[0], label="p50")
        ax[1].plot(x, [s["latency_s"]["p95"] for s in st], marker=MARKERS[1], color=OKABE_ITO[1], ls="--",
                   label="p95")
        ax[1].plot(x, [s["latency_s"]["max"] for s in st], marker=MARKERS[2], color=OKABE_ITO[2], ls="-.",
                   label="max")
        ax[1].set_xlabel("target arrival rate (events/s)")
        ax[1].set_ylabel("event to commit latency (s)")
        ax[1].set_yscale("log")
        ax[1].legend()
        fig.tight_layout()
        written += [str(p) for p in save(fig, FIG, "exp5_rate_ladder")]
        plt.close(fig)
    if scale:
        # every batch with events (after the initial-state batch): time against size; the curve that decides
        # where a fixed arrival rate settles (batch time = f(rate x batch time))
        fig, ax = plt.subplots(figsize=(6.5, 2.8))
        for i, n in enumerate(scale):
            if n not in res:
                continue
            _, bb = load_run(n)
            pts = [(b["events"] / 1000, b["batch_ms"] / 1000) for b in bb if b["events"] and b["batch_ms"]]
            ax.scatter([p[0] for p in pts], [p[1] for p in pts], s=12, marker=MARKERS[i], color=OKABE_ITO[i],
                       alpha=0.8, label=labels.get(n, n))
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xlabel("events applied in the micro-batch (thousands)")
        ax.set_ylabel("micro-batch time (s)")
        ax.legend()
        fig.tight_layout()
        written += [str(p) for p in save(fig, FIG, "exp5_batch_cost")]
        plt.close(fig)
    return written


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--runs", nargs="+", required=True)
    ap.add_argument("--warmup-s", type=float, default=90)
    ap.add_argument("--out", default=str(OUT / "summary.json"))
    ap.add_argument("--figures", action="store_true")
    ap.add_argument("--ladder", default=None, help="run drawn in exp5_rate_ladder.png")
    ap.add_argument("--scale", nargs="*", default=[], help="runs drawn in exp5_population_scale.png")
    ap.add_argument("--label", nargs="*", default=[], help="name=label for the figure legends")
    a = ap.parse_args(argv)
    res = {}
    for n in a.runs:
        if (OUT / f"{n}_run.json").exists():
            res[n] = analyse(n, a.warmup_s)
    for n in a.runs:
        f = OUT / f"{n}_init.json"
        if f.exists() and n in res:
            res[n]["init"] = json.loads(f.read_text(encoding="utf-8"))
            res[n]["init"]["memory"] = mem_peaks(OUT / f"{n}_init_mem.jsonl", "ctm-exp5-init")
    if a.figures:
        res["_figures"] = figures(res, a.ladder, a.scale, dict(x.split("=", 1) for x in a.label))
    Path(a.out).write_text(json.dumps(res, indent=1, default=str), encoding="utf-8")
    for n, r in res.items():
        if n.startswith("_"):
            continue
        print(f"== {n} ({r['status']}, partitions {r['partitions']}, clock offset {r['clock_offset_ms']} ms)")
        for s in r["steps"]:
            print(f"  rate {s['rate']:>7}: in {s['input_rate']:>8} proc {s['processed_rate']} batches {s['batches']}"
                  f" batch med {s['batch_s_median']} s lat p50/p95/max {s['latency_s'].get('p50')}/"
                  f"{s['latency_s'].get('p95')}/{s['latency_s'].get('max')} s backlog {s['backlog_start']}->"
                  f"{s['backlog_end']} slope {s['backlog_slope_per_s']} -> {s['verdict']}")
        print(f"  summary {r['summary']} dropped {r['dropped_by_watermark_total']} memory {r['memory']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
